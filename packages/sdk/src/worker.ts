import os from 'node:os';
import { randomUUID } from 'node:crypto';
import amqp, { type Channel, type ChannelModel, type ConsumeMessage } from 'amqplib';
import { and, eq, sql } from 'drizzle-orm';
import { Redis } from 'ioredis';
import {
  computeBackoffMs,
  createDb,
  DEFAULT_PRIORITY_WEIGHTS,
  DEFAULT_QUEUE,
  extractTraceparent,
  getTracer,
  initTracing,
  injectTraceparent,
  jobAttempts,
  jobs,
  parseTraceId,
  PRIORITY_BANDS,
  rabbitQueueName,
  RedisRateLimiter,
  RedisSemaphore,
  SpanKind,
  withSpan,
  WorkerHeartbeatRegistry,
  type DbHandle,
  type OutboxJobEnvelope,
  type PriorityBand,
} from '@danfo/shared';

export interface WorkerJobContext {
  id: string;
  queue: string;
  name: string;
  priority: PriorityBand;
  tenantId: string | null;
  concurrencyKey: string | null;
  payload: Record<string, unknown>;
  attempt: number;
  maxAttempts: number;
  traceId: string | null;
  traceparent: string | null;
  signal: AbortSignal;
}

export type JobHandler = (
  job: WorkerJobContext,
) => Promise<Record<string, unknown> | void>;

export interface TenantRateLimitConfig {
  maxJobs: number;
  windowMs: number;
}

export interface DanfoWorkerOptions {
  queue?: string;
  rabbitUrl: string;
  databaseUrl: string;
  /** Optional Redis URL for concurrency semaphores and per-tenant rate limits. */
  redisUrl?: string;
  /** Max concurrent jobs executed by this worker (default: 5). */
  prefetch?: number;
  /** Weighted round-robin ratios for priority bands (default: critical=6, default=3, low=1). */
  priorityWeights?: Partial<Record<PriorityBand, number>>;
  /** Optional per-tenant sliding-window execution rate limit (requires redisUrl). */
  tenantRateLimit?: TenantRateLimitConfig;
  workerId?: string;
  /** Renew job lease automatically while handler runs (default: true). */
  autoRenewLease?: boolean;
  /** Worker heartbeat interval in ms when redisUrl is provided (default: 5000). */
  heartbeatIntervalMs?: number;
  /** Worker heartbeat TTL in ms (default: 15000). */
  heartbeatTtlMs?: number;
  handler: JobHandler;
}

export class DanfoWorker {
  private readonly queue: string;
  private readonly rabbitUrl: string;
  private readonly databaseUrl: string;
  private readonly redisUrl?: string;
  private readonly concurrency: number;
  private readonly workerId: string;
  private readonly autoRenewLease: boolean;
  private readonly heartbeatIntervalMs: number;
  private readonly heartbeatTtlMs: number;
  private readonly tenantRateLimit?: TenantRateLimitConfig;
  private readonly handler: JobHandler;
  private readonly weightSchedule: PriorityBand[];

  private dbHandle: DbHandle | null = null;
  private redis: Redis | null = null;
  private semaphore: RedisSemaphore | null = null;
  private rateLimiter: RedisRateLimiter | null = null;
  private heartbeats: WorkerHeartbeatRegistry | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private startedAtIso = new Date().toISOString();
  private processedCount = 0;
  private failedCount = 0;
  private connection: ChannelModel | null = null;
  private channel: Channel | null = null;
  private readonly consumerTags: string[] = [];

  private readonly buffers: Record<PriorityBand, ConsumeMessage[]> = {
    critical: [],
    default: [],
    low: [],
  };
  private scheduleCursor = 0;
  private inFlight = 0;
  private stopping = false;

  constructor(options: DanfoWorkerOptions) {
    this.queue = options.queue ?? DEFAULT_QUEUE;
    this.rabbitUrl = options.rabbitUrl;
    this.databaseUrl = options.databaseUrl;
    this.redisUrl = options.redisUrl;
    this.concurrency = Math.max(1, options.prefetch ?? 5);
    this.workerId =
      options.workerId ?? `${os.hostname()}-${process.pid}-${randomUUID().slice(0, 8)}`;
    this.autoRenewLease = options.autoRenewLease ?? true;
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? 5_000;
    this.heartbeatTtlMs = options.heartbeatTtlMs ?? 15_000;
    this.tenantRateLimit = options.tenantRateLimit;
    this.handler = options.handler;

    const weights: Record<PriorityBand, number> = {
      ...DEFAULT_PRIORITY_WEIGHTS,
      ...options.priorityWeights,
    };
    this.weightSchedule = [];
    for (const band of PRIORITY_BANDS) {
      const count = Math.max(1, Math.floor(weights[band]));
      for (let i = 0; i < count; i++) {
        this.weightSchedule.push(band);
      }
    }
  }

  async start(): Promise<void> {
    initTracing({ serviceName: `danfo-worker-${this.queue}` });
    this.stopping = false;
    this.startedAtIso = new Date().toISOString();
    this.dbHandle = createDb(this.databaseUrl);
    if (this.redisUrl) {
      this.redis = new Redis(this.redisUrl, {
        maxRetriesPerRequest: 2,
        enableReadyCheck: true,
      });
      this.semaphore = new RedisSemaphore(this.redis);
      this.rateLimiter = new RedisRateLimiter(this.redis);
      this.heartbeats = new WorkerHeartbeatRegistry(this.redis);
      await this.publishHeartbeat();
      this.heartbeatTimer = setInterval(() => {
        void this.publishHeartbeat().catch((err) => {
          console.error(`[danfo:worker:${this.workerId}] Heartbeat failed:`, err);
        });
      }, this.heartbeatIntervalMs);
    }

    this.connection = await amqp.connect(this.rabbitUrl);
    this.channel = await this.connection.createChannel();

    // Allow enough prefetched messages across the 3 priority bands for weighted selection
    await this.channel.prefetch(this.concurrency * PRIORITY_BANDS.length);

    for (const band of PRIORITY_BANDS) {
      const amqpQueue = rabbitQueueName(this.queue, band);
      await this.channel.assertQueue(amqpQueue, { durable: true });
      const { consumerTag } = await this.channel.consume(
        amqpQueue,
        (msg) => {
          if (!msg) return;
          this.buffers[band].push(msg);
          this.drain();
        },
        { noAck: false },
      );
      this.consumerTags.push(consumerTag);
    }

    console.log(
      `[danfo:worker:${this.workerId}] Listening on queue "${this.queue}" bands=[${PRIORITY_BANDS.join(',')}] (concurrency=${this.concurrency})`,
    );
  }

  async stop(): Promise<void> {
    this.stopping = true;
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.heartbeats) {
      await this.heartbeats.remove(this.workerId).catch(() => {});
    }
    if (this.channel) {
      for (const tag of this.consumerTags) {
        try {
          await this.channel.cancel(tag);
        } catch {
          // ignore if channel is already closing
        }
      }
      this.consumerTags.length = 0;
    }

    // Requeue any buffered messages that were never started
    if (this.channel) {
      for (const band of PRIORITY_BANDS) {
        while (this.buffers[band].length > 0) {
          const msg = this.buffers[band].shift();
          if (msg) {
            try {
              this.channel.nack(msg, false, true);
            } catch {
              // ignore
            }
          }
        }
      }
    }

    await this.channel?.close();
    await this.connection?.close();
    await this.redis?.quit();
    await this.dbHandle?.close();
    this.channel = null;
    this.connection = null;
    this.redis = null;
    this.semaphore = null;
    this.rateLimiter = null;
    this.heartbeats = null;
    this.dbHandle = null;
    console.log(`[danfo:worker:${this.workerId}] Stopped.`);
  }

  private async publishHeartbeat(): Promise<void> {
    if (!this.heartbeats) return;
    await this.heartbeats.publish(
      {
        workerId: this.workerId,
        queue: this.queue,
        hostname: os.hostname(),
        pid: process.pid,
        concurrency: this.concurrency,
        inFlight: this.inFlight,
        processedCount: this.processedCount,
        failedCount: this.failedCount,
        startedAt: this.startedAtIso,
        lastHeartbeatAt: new Date().toISOString(),
      },
      this.heartbeatTtlMs,
    );
  }

  private pickNextMessage(): ConsumeMessage | null {
    const len = this.weightSchedule.length;
    for (let i = 0; i < len; i++) {
      const idx = (this.scheduleCursor + i) % len;
      const band = this.weightSchedule[idx];
      if (this.buffers[band].length > 0) {
        this.scheduleCursor = (idx + 1) % len;
        return this.buffers[band].shift() ?? null;
      }
    }
    return null;
  }

  private drain(): void {
    if (this.stopping) return;
    while (this.inFlight < this.concurrency) {
      const next = this.pickNextMessage();
      if (!next) break;
      this.inFlight++;
      void this.handleMessage(next).finally(() => {
        this.inFlight--;
        this.drain();
      });
    }
  }

  private async deferJob(jobId: string, delayMs: number): Promise<void> {
    const db = this.dbHandle?.db;
    if (!db) return;
    const now = new Date();
    const nextRunAt = new Date(now.getTime() + Math.max(50, delayMs));
    await db
      .update(jobs)
      .set({
        state: 'scheduled',
        runAt: nextRunAt,
        updatedAt: now,
      })
      .where(and(eq(jobs.id, jobId), eq(jobs.state, 'queued')));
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

    // 1. Peek queued job metadata for control checks (rate limit & semaphore)
    const [candidate] = await db
      .select()
      .from(jobs)
      .where(and(eq(jobs.id, envelope.jobId), eq(jobs.state, 'queued')))
      .limit(1);

    if (!candidate) {
      console.log(
        `[danfo:worker:${this.workerId}] Skipping job ${envelope.jobId} (already claimed or finished)`,
      );
      channel.ack(msg);
      return;
    }

    // 2. Per-tenant sliding-window rate limit check (Redis)
    if (this.rateLimiter && this.tenantRateLimit && candidate.tenantId) {
      const rl = await this.rateLimiter.consume(
        `tenant:${candidate.tenantId}`,
        `${candidate.id}:${Date.now()}:${randomUUID().slice(0, 6)}`,
        this.tenantRateLimit.maxJobs,
        this.tenantRateLimit.windowMs,
      );
      if (!rl.allowed) {
        await this.deferJob(candidate.id, rl.retryAfterMs);
        channel.ack(msg);
        console.log(
          `[danfo:worker:${this.workerId}] Rate-limited tenant="${candidate.tenantId}" job=${candidate.id} -> deferred ${rl.retryAfterMs}ms`,
        );
        return;
      }
    }

    // 3. Distributed concurrency semaphore check (Redis)
    let heldSemaphore: { key: string; token: string } | null = null;
    if (
      this.semaphore &&
      candidate.concurrencyKey &&
      candidate.concurrencyLimit &&
      candidate.concurrencyLimit > 0
    ) {
      const token = `${this.workerId}:${candidate.id}:${randomUUID().slice(0, 8)}`;
      const sem = await this.semaphore.acquire(
        candidate.concurrencyKey,
        token,
        candidate.concurrencyLimit,
        candidate.leaseDurationMs,
      );
      if (!sem.acquired) {
        const jitterDelay = 150 + Math.floor(Math.random() * 150);
        await this.deferJob(candidate.id, jitterDelay);
        channel.ack(msg);
        console.log(
          `[danfo:worker:${this.workerId}] Concurrency limit reached for key="${candidate.concurrencyKey}" (${sem.activeCount}/${candidate.concurrencyLimit}) job=${candidate.id} -> deferred ${jitterDelay}ms`,
        );
        return;
      }
      heldSemaphore = { key: candidate.concurrencyKey, token };
    }

    try {
      // 4. Atomically claim the job and acquire a lease in Postgres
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
        channel.ack(msg);
        return;
      }

      // 5. Start automatic lease + semaphore renewal while handler executes
      const abortController = new AbortController();
      let renewTimer: NodeJS.Timeout | null = null;
      if (this.autoRenewLease) {
        const renewIntervalMs = Math.max(200, Math.floor(claimed.leaseDurationMs / 3));
        renewTimer = setInterval(() => {
          if (heldSemaphore && this.semaphore) {
            void this.semaphore
              .renew(heldSemaphore.key, heldSemaphore.token, claimed.leaseDurationMs)
              .catch(() => {});
          }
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
        const headerTraceparent =
          typeof msg.properties.headers?.traceparent === 'string'
            ? msg.properties.headers.traceparent
            : null;
        const parentTraceparent =
          headerTraceparent ?? envelope.traceparent ?? claimed.traceparent ?? null;
        const tracer = getTracer('danfo-worker');

        const result = await withSpan(
          tracer,
          'danfo.worker.execute_job',
          {
            kind: SpanKind.CONSUMER,
            parentContext: extractTraceparent(parentTraceparent),
            attributes: {
              'danfo.job.id': claimed.id,
              'danfo.job.queue': claimed.queue,
              'danfo.job.name': claimed.name,
              'danfo.job.priority': claimed.priority,
              'danfo.job.attempt': claimed.attempt,
              'danfo.worker.id': this.workerId,
            },
          },
          async (span) => {
            const activeTraceparent = injectTraceparent(span) ?? parentTraceparent;
            return this.handler({
              id: claimed.id,
              queue: claimed.queue,
              name: claimed.name,
              priority: claimed.priority,
              tenantId: claimed.tenantId,
              concurrencyKey: claimed.concurrencyKey,
              payload: claimed.payload,
              attempt: claimed.attempt,
              maxAttempts: claimed.maxAttempts,
              traceId: parseTraceId(activeTraceparent),
              traceparent: activeTraceparent,
              signal: abortController.signal,
            });
          },
        );

        if (renewTimer) {
          clearInterval(renewTimer);
          renewTimer = null;
        }

        // 6. Fenced completion write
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
          this.processedCount++;
          console.log(
            `[danfo:worker:${this.workerId}] Completed job ${claimed.id} (${claimed.name}, priority=${claimed.priority}, attempt #${claimed.attempt})`,
          );
        } else {
          console.warn(
            `[danfo:worker:${this.workerId}] Fenced out: late completion rejected for job ${claimed.id} (attempt #${claimed.attempt})`,
          );
        }
      } catch (err) {
        this.failedCount++;
        if (renewTimer) {
          clearInterval(renewTimer);
          renewTimer = null;
        }

        const errorMessage = err instanceof Error ? err.message : String(err);
        const willRetry = claimed.attempt < claimed.maxAttempts;
        const backoffMs = willRetry
          ? computeBackoffMs(claimed.attempt, claimed.backoffBaseMs)
          : 0;

        // 7. Fenced failure write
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
    } finally {
      if (heldSemaphore && this.semaphore) {
        await this.semaphore.release(heldSemaphore.key, heldSemaphore.token).catch(() => {});
      }
    }
  }
}
