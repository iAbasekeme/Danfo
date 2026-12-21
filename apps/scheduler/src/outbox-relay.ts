import amqp, { type ChannelModel, type ConfirmChannel } from 'amqplib';
import { asc, inArray, isNull } from 'drizzle-orm';
import {
  DEFAULT_QUEUE,
  extractTraceparent,
  getTracer,
  injectTraceparent,
  outboxEvents,
  PRIORITY_BANDS,
  rabbitQueueName,
  SpanKind,
  withSpan,
  type DanfoDb,
} from '@danfo/shared';

export interface OutboxRelayOptions {
  db: DanfoDb;
  rabbitUrl: string;
  pollIntervalMs?: number;
  batchSize?: number;
}

export class OutboxRelay {
  private readonly db: DanfoDb;
  private readonly rabbitUrl: string;
  private readonly pollIntervalMs: number;
  private readonly batchSize: number;

  private connection: ChannelModel | null = null;
  private channel: ConfirmChannel | null = null;
  private readonly assertedQueues = new Set<string>();
  private running = false;
  private timer: NodeJS.Timeout | null = null;
  private inFlight: Promise<void> | null = null;

  constructor(options: OutboxRelayOptions) {
    this.db = options.db;
    this.rabbitUrl = options.rabbitUrl;
    this.pollIntervalMs = options.pollIntervalMs ?? 250;
    this.batchSize = options.batchSize ?? 50;
  }

  async start(): Promise<void> {
    this.connection = await amqp.connect(this.rabbitUrl);
    this.channel = await this.connection.createConfirmChannel();
    for (const band of PRIORITY_BANDS) {
      await this.ensureQueue(rabbitQueueName(DEFAULT_QUEUE, band));
    }

    this.running = true;
    console.log(
      `[danfo:scheduler] Outbox relay started (poll=${this.pollIntervalMs}ms, batch=${this.batchSize})`,
    );
    this.scheduleNext(0);
  }

  async stop(): Promise<void> {
    this.running = false;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    if (this.inFlight) {
      await this.inFlight;
    }
    await this.channel?.close();
    await this.connection?.close();
    this.channel = null;
    this.connection = null;
    this.assertedQueues.clear();
    console.log('[danfo:scheduler] Outbox relay stopped.');
  }

  private async ensureQueue(queueName: string): Promise<void> {
    if (!this.channel) {
      throw new Error('RabbitMQ channel not initialized');
    }
    if (this.assertedQueues.has(queueName)) {
      return;
    }
    await this.channel.assertQueue(queueName, { durable: true });
    this.assertedQueues.add(queueName);
  }

  private scheduleNext(delayMs: number): void {
    if (!this.running) return;
    this.timer = setTimeout(() => {
      this.inFlight = this.tick()
        .then((processed) => {
          const nextDelay = processed >= this.batchSize ? 0 : this.pollIntervalMs;
          this.scheduleNext(nextDelay);
        })
        .catch((err) => {
          console.error('[danfo:scheduler] Outbox relay tick failed:', err);
          this.scheduleNext(Math.max(this.pollIntervalMs, 1000));
        })
        .finally(() => {
          this.inFlight = null;
        });
    }, delayMs);
  }

  async tick(): Promise<number> {
    const channel = this.channel;
    if (!channel) {
      throw new Error('RabbitMQ channel not initialized');
    }

    return this.db.transaction(async (tx) => {
      const pending = await tx
        .select()
        .from(outboxEvents)
        .where(isNull(outboxEvents.publishedAt))
        .orderBy(asc(outboxEvents.id))
        .limit(this.batchSize)
        .for('update', { skipLocked: true });

      if (pending.length === 0) {
        return 0;
      }

      const tracer = getTracer('danfo-scheduler');
      for (const event of pending) {
        await this.ensureQueue(event.routingKey);
        await withSpan(
          tracer,
          'danfo.scheduler.relay_outbox',
          {
            kind: SpanKind.PRODUCER,
            parentContext: extractTraceparent(event.payload.traceparent),
            attributes: {
              'danfo.job.id': event.jobId,
              'danfo.job.queue': event.queue,
              'danfo.job.priority': event.payload.priority,
              'messaging.destination.name': event.routingKey,
            },
          },
          async (span) => {
            const propagatedTraceparent = injectTraceparent(span);
            const body = Buffer.from(
              JSON.stringify({
                ...event.payload,
                traceparent: propagatedTraceparent ?? event.payload.traceparent ?? null,
              }),
            );
            channel.sendToQueue(event.routingKey, body, {
              persistent: true,
              contentType: 'application/json',
              messageId: String(event.id),
              headers: propagatedTraceparent
                ? { traceparent: propagatedTraceparent }
                : undefined,
            });
          },
        );
      }

      await channel.waitForConfirms();

      const ids = pending.map((e) => e.id);
      await tx
        .update(outboxEvents)
        .set({ publishedAt: new Date() })
        .where(inArray(outboxEvents.id, ids));

      console.log(`[danfo:scheduler] Relayed ${pending.length} outbox event(s) to RabbitMQ`);
      return pending.length;
    });
  }
}
