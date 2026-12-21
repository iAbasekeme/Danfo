import os from 'node:os';
import { randomUUID } from 'node:crypto';
import amqp, { type Channel, type ChannelModel, type ConsumeMessage } from 'amqplib';
import { and, eq, sql } from 'drizzle-orm';
import {
  createDb,
  DEFAULT_QUEUE,
  jobAttempts,
  jobs,
  rabbitQueueName,
  type DbHandle,
  type OutboxJobEnvelope,
} from '@danfo/shared';

export interface WorkerJobContext {
  id: string;
  queue: string;
  name: string;
  payload: Record<string, unknown>;
  attempt: number;
}

export type JobHandler = (
  job: WorkerJobContext,
) => Promise<Record<string, unknown> | void>;

export interface DanfoWorkerOptions {
  queue?: string;
  rabbitUrl: string;
  databaseUrl: string;
  prefetch?: number;
  workerId?: string;
  handler: JobHandler;
}

export class DanfoWorker {
  private readonly queue: string;
  private readonly rabbitUrl: string;
  private readonly databaseUrl: string;
  private readonly prefetch: number;
  private readonly workerId: string;
  private readonly handler: JobHandler;

  private dbHandle: DbHandle | null = null;
  private connection: ChannelModel | null = null;
  private channel: Channel | null = null;
  private consumerTag: string | null = null;

  constructor(options: DanfoWorkerOptions) {
    this.queue = options.queue ?? DEFAULT_QUEUE;
    this.rabbitUrl = options.rabbitUrl;
    this.databaseUrl = options.databaseUrl;
    this.prefetch = options.prefetch ?? 5;
    this.workerId =
      options.workerId ?? `${os.hostname()}-${process.pid}-${randomUUID().slice(0, 8)}`;
    this.handler = options.handler;
  }

  async start(): Promise<void> {
    this.dbHandle = createDb(this.databaseUrl);
    this.connection = await amqp.connect(this.rabbitUrl);
    this.channel = await this.connection.createChannel();

    const amqpQueue = rabbitQueueName(this.queue);
    await this.channel.assertQueue(amqpQueue, { durable: true });
    await this.channel.prefetch(this.prefetch);

    const { consumerTag } = await this.channel.consume(
      amqpQueue,
      (msg) => {
        if (!msg) return;
        void this.handleMessage(msg);
      },
      { noAck: false },
    );

    this.consumerTag = consumerTag;
    console.log(
      `[danfo:worker:${this.workerId}] Listening on ${amqpQueue} (prefetch=${this.prefetch})`,
    );
  }

  async stop(): Promise<void> {
    if (this.channel && this.consumerTag) {
      await this.channel.cancel(this.consumerTag);
      this.consumerTag = null;
    }
    await this.channel?.close();
    await this.connection?.close();
    await this.dbHandle?.close();
    this.channel = null;
    this.connection = null;
    this.dbHandle = null;
    console.log(`[danfo:worker:${this.workerId}] Stopped.`);
  }

  private async handleMessage(msg: ConsumeMessage): Promise<void> {
    const channel = this.channel;
    const db = this.dbHandle?.db;
    if (!channel || !db) return;

    let envelope: OutboxJobEnvelope;
    try {
      envelope = JSON.parse(msg.content.toString('utf8')) as OutboxJobEnvelope;
    } catch (err) {
      console.error(`[danfo:worker:${this.workerId}] Malformed message, dropping:`, err);
      channel.ack(msg);
      return;
    }

    // Atomically claim the job in Postgres (queued -> active, attempt += 1)
    const claimed = await db.transaction(async (tx) => {
      const [row] = await tx
        .update(jobs)
        .set({
          state: 'active',
          attempt: sql`${jobs.attempt} + 1`,
          updatedAt: new Date(),
        })
        .where(and(eq(jobs.id, envelope.jobId), eq(jobs.state, 'queued')))
        .returning();

      if (!row) {
        return null;
      }

      await tx.insert(jobAttempts).values({
        jobId: row.id,
        attemptNumber: row.attempt,
        workerId: this.workerId,
        status: 'running',
      });

      return row;
    });

    if (!claimed) {
      console.log(
        `[danfo:worker:${this.workerId}] Skipping job ${envelope.jobId} (already claimed or finished)`,
      );
      channel.ack(msg);
      return;
    }

    try {
      const result = await this.handler({
        id: claimed.id,
        queue: claimed.queue,
        name: claimed.name,
        payload: claimed.payload,
        attempt: claimed.attempt,
      });

      // Fenced write by attempt # so stale workers can never overwrite newer state
      await db.transaction(async (tx) => {
        await tx
          .update(jobs)
          .set({
            state: 'completed',
            result: result ?? null,
            completedAt: new Date(),
            updatedAt: new Date(),
          })
          .where(
            and(
              eq(jobs.id, claimed.id),
              eq(jobs.attempt, claimed.attempt),
              eq(jobs.state, 'active'),
            ),
          );

        await tx
          .update(jobAttempts)
          .set({
            status: 'completed',
            finishedAt: new Date(),
          })
          .where(
            and(
              eq(jobAttempts.jobId, claimed.id),
              eq(jobAttempts.attemptNumber, claimed.attempt),
            ),
          );
      });

      channel.ack(msg);
      console.log(
        `[danfo:worker:${this.workerId}] Completed job ${claimed.id} (${claimed.name}, attempt #${claimed.attempt})`,
      );
    } catch (err) {
      const errorMessage = err instanceof Error ? err.message : String(err);

      // Phase 1: no retries yet -> mark job dead and record attempt error
      await db.transaction(async (tx) => {
        await tx
          .update(jobs)
          .set({
            state: 'dead',
            lastError: errorMessage,
            updatedAt: new Date(),
          })
          .where(
            and(
              eq(jobs.id, claimed.id),
              eq(jobs.attempt, claimed.attempt),
              eq(jobs.state, 'active'),
            ),
          );

        await tx
          .update(jobAttempts)
          .set({
            status: 'failed',
            error: errorMessage,
            finishedAt: new Date(),
          })
          .where(
            and(
              eq(jobAttempts.jobId, claimed.id),
              eq(jobAttempts.attemptNumber, claimed.attempt),
            ),
          );
      });

      channel.ack(msg);
      console.error(
        `[danfo:worker:${this.workerId}] Job ${claimed.id} failed (attempt #${claimed.attempt}): ${errorMessage}`,
      );
    }
  }
}
