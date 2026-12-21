import { and, asc, eq, inArray, lte } from 'drizzle-orm';
import {
  jobs,
  outboxEvents,
  rabbitQueueName,
  type DanfoDb,
} from '@danfo/shared';

export interface DueJobPromoterOptions {
  db: DanfoDb;
  pollIntervalMs?: number;
  batchSize?: number;
}

/**
 * Promotes due `scheduled` jobs (retries, DLQ replays, delayed/cron jobs)
 * into `queued` + `outbox_events` in a single Postgres transaction.
 */
export class DueJobPromoter {
  private readonly db: DanfoDb;
  private readonly pollIntervalMs: number;
  private readonly batchSize: number;

  private running = false;
  private timer: NodeJS.Timeout | null = null;
  private inFlight: Promise<void> | null = null;

  constructor(options: DueJobPromoterOptions) {
    this.db = options.db;
    this.pollIntervalMs = options.pollIntervalMs ?? 250;
    this.batchSize = options.batchSize ?? 50;
  }

  start(): void {
    this.running = true;
    console.log(
      `[danfo:scheduler] Due-job promoter started (poll=${this.pollIntervalMs}ms, batch=${this.batchSize})`,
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
    console.log('[danfo:scheduler] Due-job promoter stopped.');
  }

  private scheduleNext(delayMs: number): void {
    if (!this.running) return;
    this.timer = setTimeout(() => {
      this.inFlight = this.tick()
        .then((promoted) => {
          const nextDelay = promoted >= this.batchSize ? 0 : this.pollIntervalMs;
          this.scheduleNext(nextDelay);
        })
        .catch((err) => {
          console.error('[danfo:scheduler] Due-job promoter tick failed:', err);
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
        .from(jobs)
        .where(and(eq(jobs.state, 'scheduled'), lte(jobs.runAt, now)))
        .orderBy(asc(jobs.runAt))
        .limit(this.batchSize)
        .for('update', { skipLocked: true });

      if (due.length === 0) {
        return 0;
      }

      const ids = due.map((j) => j.id);
      await tx
        .update(jobs)
        .set({
          state: 'queued',
          updatedAt: now,
        })
        .where(inArray(jobs.id, ids));

      await tx.insert(outboxEvents).values(
        due.map((job) => ({
          jobId: job.id,
          queue: job.queue,
          routingKey: rabbitQueueName(job.queue, job.priority),
          payload: {
            jobId: job.id,
            queue: job.queue,
            name: job.name,
            priority: job.priority,
            traceparent: job.traceparent,
          },
        })),
      );

      console.log(
        `[danfo:scheduler] Promoted ${due.length} due job(s) from scheduled -> queued`,
      );
      return due.length;
    });
  }
}
