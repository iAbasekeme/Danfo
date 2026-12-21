import { and, asc, eq, isNotNull, lte } from 'drizzle-orm';
import {
  computeBackoffMs,
  jobAttempts,
  jobs,
  type DanfoDb,
} from '@danfo/shared';

export interface LeaseReaperOptions {
  db: DanfoDb;
  pollIntervalMs?: number;
  batchSize?: number;
}

const LEASE_EXPIRED_ERROR = 'Lease expired (worker presumed dead)';

/**
 * Reaps `active` jobs whose `lease_expires_at <= NOW()`.
 * - Marks the timed-out attempt failed.
 * - Schedules a retry with exponential backoff if `attempt < maxAttempts`.
 * - Moves the job to `dead` (DLQ) if attempts are exhausted.
 */
export class LeaseReaper {
  private readonly db: DanfoDb;
  private readonly pollIntervalMs: number;
  private readonly batchSize: number;

  private running = false;
  private timer: NodeJS.Timeout | null = null;
  private inFlight: Promise<void> | null = null;

  constructor(options: LeaseReaperOptions) {
    this.db = options.db;
    this.pollIntervalMs = options.pollIntervalMs ?? 500;
    this.batchSize = options.batchSize ?? 50;
  }

  start(): void {
    this.running = true;
    console.log(
      `[danfo:scheduler] Lease reaper started (poll=${this.pollIntervalMs}ms, batch=${this.batchSize})`,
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
    console.log('[danfo:scheduler] Lease reaper stopped.');
  }

  private scheduleNext(delayMs: number): void {
    if (!this.running) return;
    this.timer = setTimeout(() => {
      this.inFlight = this.tick()
        .then((reaped) => {
          const nextDelay = reaped >= this.batchSize ? 0 : this.pollIntervalMs;
          this.scheduleNext(nextDelay);
        })
        .catch((err) => {
          console.error('[danfo:scheduler] Lease reaper tick failed:', err);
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
      const expired = await tx
        .select()
        .from(jobs)
        .where(
          and(
            eq(jobs.state, 'active'),
            isNotNull(jobs.leaseExpiresAt),
            lte(jobs.leaseExpiresAt, now),
          ),
        )
        .orderBy(asc(jobs.leaseExpiresAt))
        .limit(this.batchSize)
        .for('update', { skipLocked: true });

      if (expired.length === 0) {
        return 0;
      }

      for (const job of expired) {
        await tx
          .update(jobAttempts)
          .set({
            status: 'failed',
            finishedAt: now,
            error: LEASE_EXPIRED_ERROR,
          })
          .where(
            and(
              eq(jobAttempts.jobId, job.id),
              eq(jobAttempts.attemptNumber, job.attempt),
              eq(jobAttempts.status, 'running'),
            ),
          );

        if (job.attempt < job.maxAttempts) {
          const backoffMs = computeBackoffMs(job.attempt, job.backoffBaseMs);
          const nextRunAt = new Date(now.getTime() + backoffMs);

          await tx
            .update(jobs)
            .set({
              state: 'scheduled',
              runAt: nextRunAt,
              leasedBy: null,
              leaseExpiresAt: null,
              lastError: LEASE_EXPIRED_ERROR,
              updatedAt: now,
            })
            .where(
              and(
                eq(jobs.id, job.id),
                eq(jobs.attempt, job.attempt),
                eq(jobs.state, 'active'),
              ),
            );

          console.log(
            `[danfo:scheduler] Reaped job ${job.id} (attempt #${job.attempt}/${job.maxAttempts}, worker=${job.leasedBy}) -> scheduled retry in ${backoffMs}ms`,
          );
        } else {
          await tx
            .update(jobs)
            .set({
              state: 'dead',
              leasedBy: null,
              leaseExpiresAt: null,
              lastError: LEASE_EXPIRED_ERROR,
              updatedAt: now,
            })
            .where(
              and(
                eq(jobs.id, job.id),
                eq(jobs.attempt, job.attempt),
                eq(jobs.state, 'active'),
              ),
            );

          console.log(
            `[danfo:scheduler] Reaped job ${job.id} (attempt #${job.attempt}/${job.maxAttempts}, worker=${job.leasedBy}) -> dead (DLQ)`,
          );
        }
      }

      return expired.length;
    });
  }
}
