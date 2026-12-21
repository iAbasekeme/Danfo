import os from 'node:os';
import { randomUUID } from 'node:crypto';
import amqp, { type Channel, type ChannelModel, type ConsumeMessage } from 'amqplib';
import { and, eq, sql } from 'drizzle-orm';
import {
  computeBackoffMs,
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
  maxAttempts: number;
  signal: AbortSignal;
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
  /** Renew job lease automatically while handler runs (default: true). */
  autoRenewLease?: boolean;
  handler: JobHandler;
}

export class DanfoWorker {
  private readonly queue: string;
  private readonly rabbitUrl: string;
  private readonly databaseUrl: string;
  private readonly prefetch: number;
  private readonly workerId: string;
  private readonly autoRenewLease: boolean;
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
    this.autoRenewLease = options.autoRenewLease ?? true;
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

    // 1. Atomically claim the job and acquire a lease in Postgres
    const claimed = await db.transaction(async (tx) => {
      const [row] = await tx
        .update(jobs)
        .set({
          state: 'active',
          attempt: sql`${jobs.attempt} + 1`,
          leasedBy: this.workerId,
          leaseExpiresAt: sql`NOW() + (${jobs.leaseDurationMs} * interval '1 millisecond')`,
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

    // 2. Start automatic lease renewal while handler executes
    const abortController = new AbortController();
    let renewTimer: NodeJS.Timeout | null = null;
    if (this.autoRenewLease) {
      const renewIntervalMs = Math.max(200, Math.floor(claimed.leaseDurationMs / 3));
      renewTimer = setInterval(() => {
        void db
          .update(jobs)
          .set({
            leaseExpiresAt: sql`NOW() + (${jobs.leaseDurationMs} * interval '1 millisecond')`,
            updatedAt: new Date(),
          })
          .where(
            and(
              eq(jobs.id, claimed.id),
              eq(jobs.attempt, claimed.attempt),
              eq(jobs.state, 'active'),
              eq(jobs.leasedBy, this.workerId),
            ),
          )
          .returning({ id: jobs.id })
          .then((rows) => {
            if (rows.length === 0) {
              console.warn(
                `[danfo:worker:${this.workerId}] Lost lease for job ${claimed.id} (attempt #${claimed.attempt}); aborting handler`,
              );
              abortController.abort(new Error('Job lease lost'));
              if (renewTimer) {
                clearInterval(renewTimer);
                renewTimer = null;
              }
            }
          })
          .catch((err) => {
            console.error(
              `[danfo:worker:${this.workerId}] Lease renewal failed for job ${claimed.id}:`,
              err,
            );
          });
      }, renewIntervalMs);
    }

    try {
      const result = await this.handler({
        id: claimed.id,
        queue: claimed.queue,
        name: claimed.name,
        payload: claimed.payload,
        attempt: claimed.attempt,
        maxAttempts: claimed.maxAttempts,
        signal: abortController.signal,
      });

      if (renewTimer) {
        clearInterval(renewTimer);
        renewTimer = null;
      }

      // 3. Fenced completion write: rejected if attempt # or lease owner changed
      const accepted = await db.transaction(async (tx) => {
        const now = new Date();
        const updated = await tx
          .update(jobs)
          .set({
            state: 'completed',
            result: result ?? null,
            leasedBy: null,
            leaseExpiresAt: null,
            completedAt: now,
            updatedAt: now,
          })
          .where(
            and(
              eq(jobs.id, claimed.id),
              eq(jobs.attempt, claimed.attempt),
              eq(jobs.state, 'active'),
              eq(jobs.leasedBy, this.workerId),
            ),
          )
          .returning({ id: jobs.id });

        if (updated.length === 0) {
          return false;
        }

        await tx
          .update(jobAttempts)
          .set({
            status: 'completed',
            finishedAt: now,
          })
          .where(
            and(
              eq(jobAttempts.jobId, claimed.id),
              eq(jobAttempts.attemptNumber, claimed.attempt),
            ),
          );

        return true;
      });

      channel.ack(msg);
      if (accepted) {
        console.log(
          `[danfo:worker:${this.workerId}] Completed job ${claimed.id} (${claimed.name}, attempt #${claimed.attempt})`,
        );
      } else {
        console.warn(
          `[danfo:worker:${this.workerId}] Fenced out: late completion rejected for job ${claimed.id} (attempt #${claimed.attempt})`,
        );
      }
    } catch (err) {
      if (renewTimer) {
        clearInterval(renewTimer);
        renewTimer = null;
      }

      const errorMessage = err instanceof Error ? err.message : String(err);
      const willRetry = claimed.attempt < claimed.maxAttempts;
      const backoffMs = willRetry
        ? computeBackoffMs(claimed.attempt, claimed.backoffBaseMs)
        : 0;

      // 4. Fenced failure write: schedule retry with backoff OR move to dead (DLQ)
      const accepted = await db.transaction(async (tx) => {
        const now = new Date();
        const nextRunAt = willRetry ? new Date(now.getTime() + backoffMs) : undefined;

        const updated = await tx
          .update(jobs)
          .set({
            state: willRetry ? 'scheduled' : 'dead',
            ...(nextRunAt ? { runAt: nextRunAt } : {}),
            leasedBy: null,
            leaseExpiresAt: null,
            lastError: errorMessage,
            updatedAt: now,
          })
          .where(
            and(
              eq(jobs.id, claimed.id),
              eq(jobs.attempt, claimed.attempt),
              eq(jobs.state, 'active'),
              eq(jobs.leasedBy, this.workerId),
            ),
          )
          .returning({ id: jobs.id });

        if (updated.length === 0) {
          return false;
        }

        await tx
          .update(jobAttempts)
          .set({
            status: 'failed',
            error: errorMessage,
            finishedAt: now,
          })
          .where(
            and(
              eq(jobAttempts.jobId, claimed.id),
              eq(jobAttempts.attemptNumber, claimed.attempt),
            ),
          );

        return true;
      });

      channel.ack(msg);
      if (!accepted) {
        console.warn(
          `[danfo:worker:${this.workerId}] Fenced out: late failure rejected for job ${claimed.id} (attempt #${claimed.attempt})`,
        );
      } else if (willRetry) {
        console.warn(
          `[danfo:worker:${this.workerId}] Job ${claimed.id} failed (attempt #${claimed.attempt}/${claimed.maxAttempts}): ${errorMessage} -> retrying in ${backoffMs}ms`,
        );
      } else {
        console.error(
          `[danfo:worker:${this.workerId}] Job ${claimed.id} exhausted attempts (#${claimed.attempt}/${claimed.maxAttempts}): ${errorMessage} -> dead (DLQ)`,
        );
      }
    }
  }
}
