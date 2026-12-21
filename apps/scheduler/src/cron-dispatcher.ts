import { and, asc, eq, lte, sql } from 'drizzle-orm';
import {
  computeNextCronRun,
  cronSchedules,
  jobs,
  outboxEvents,
  rabbitQueueName,
  type DanfoDb,
} from '@danfo/shared';

export interface CronDispatcherOptions {
  db: DanfoDb;
  pollIntervalMs?: number;
  batchSize?: number;
}

/**
 * Evaluates due `cron_schedules` (`enabled = true AND next_run_at <= NOW()`),
 * enqueues jobs + outbox events in one Postgres transaction with deterministic
 * per-tick idempotency keys, and advances `next_run_at`.
 */
export class CronDispatcher {
  private readonly db: DanfoDb;
  private readonly pollIntervalMs: number;
  private readonly batchSize: number;

  private running = false;
  private timer: NodeJS.Timeout | null = null;
  private inFlight: Promise<void> | null = null;

  constructor(options: CronDispatcherOptions) {
    this.db = options.db;
    this.pollIntervalMs = options.pollIntervalMs ?? 500;
    this.batchSize = options.batchSize ?? 50;
  }

  start(): void {
    this.running = true;
    console.log(
      `[danfo:scheduler] Cron dispatcher started (poll=${this.pollIntervalMs}ms, batch=${this.batchSize})`,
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
    console.log('[danfo:scheduler] Cron dispatcher stopped.');
  }

  private scheduleNext(delayMs: number): void {
    if (!this.running) return;
    this.timer = setTimeout(() => {
      this.inFlight = this.tick()
        .then((dispatched) => {
          const nextDelay = dispatched >= this.batchSize ? 0 : this.pollIntervalMs;
          this.scheduleNext(nextDelay);
        })
        .catch((err) => {
          console.error('[danfo:scheduler] Cron dispatcher tick failed:', err);
          this.scheduleNext(Math.max(this.pollIntervalMs, 1000));
        })
        .finally(() => {
          this.inFlight = null;
        });
    }, delayMs);
  }

  async tick(): Promise<number> {
    return this.db.transaction(async (tx) => {
      const now = new Date();
      const due = await tx
        .select()
        .from(cronSchedules)
        .where(and(eq(cronSchedules.enabled, true), lte(cronSchedules.nextRunAt, now)))
        .orderBy(asc(cronSchedules.nextRunAt))
        .limit(this.batchSize)
        .for('update', { skipLocked: true });

      if (due.length === 0) {
        return 0;
      }

      for (const schedule of due) {
        const scheduledSlot = schedule.nextRunAt;
        const idempotencyKey = `cron:${schedule.id}:${scheduledSlot.toISOString()}`;

        const [inserted] = await tx
          .insert(jobs)
          .values({
            queue: schedule.queue,
            name: schedule.jobName,
            payload: {
              ...schedule.payload,
              _cron: {
                scheduleId: schedule.id,
                scheduleName: schedule.name,
                scheduledFor: scheduledSlot.toISOString(),
              },
            },
            priority: schedule.priority,
            tenantId: schedule.tenantId,
            concurrencyKey: schedule.concurrencyKey,
            concurrencyLimit: schedule.concurrencyLimit,
            state: 'queued',
            runAt: now,
            idempotencyKey,
            maxAttempts: schedule.maxAttempts,
            backoffBaseMs: schedule.backoffBaseMs,
            leaseDurationMs: schedule.leaseDurationMs,
          })
          .onConflictDoNothing({
            target: jobs.idempotencyKey,
            where: sql`${jobs.idempotencyKey} IS NOT NULL`,
          })
          .returning();

        if (inserted) {
          await tx.insert(outboxEvents).values({
            jobId: inserted.id,
            queue: inserted.queue,
            routingKey: rabbitQueueName(inserted.queue, inserted.priority),
            payload: {
              jobId: inserted.id,
              queue: inserted.queue,
              name: inserted.name,
              priority: inserted.priority,
            },
          });
        }

        const nextRunAt = computeNextCronRun(
          schedule.cronExpr,
          schedule.timezone,
          now,
        );

        await tx
          .update(cronSchedules)
          .set({
            lastRunAt: scheduledSlot,
            nextRunAt,
            updatedAt: now,
          })
          .where(eq(cronSchedules.id, schedule.id));

        console.log(
          `[danfo:scheduler] Cron "${schedule.name}" fired (slot=${scheduledSlot.toISOString()}, next=${nextRunAt.toISOString()})`,
        );
      }

      return due.length;
    });
  }
}
