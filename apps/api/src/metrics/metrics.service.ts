import { Inject, Injectable } from '@nestjs/common';
import { sql } from 'drizzle-orm';
import type { Redis } from 'ioredis';
import {
  WorkerHeartbeatRegistry,
  type DanfoDb,
  type WorkerHealthRecord,
} from '@danfo/shared';
import { DANFO_DB, DANFO_REDIS } from '../db/db.module.js';

export interface QueueLagMetrics {
  queue: string;
  counts: {
    scheduled: number;
    queued: number;
    active: number;
    completed: number;
    dead: number;
  };
  oldestQueuedAgeMs: number | null;
  oldestDueScheduledLagMs: number | null;
}

export interface OutboxBacklogMetrics {
  unpublishedCount: number;
  oldestUnpublishedAgeMs: number | null;
}

@Injectable()
export class MetricsService {
  private readonly heartbeats: WorkerHeartbeatRegistry;

  constructor(
    @Inject(DANFO_DB) private readonly db: DanfoDb,
    @Inject(DANFO_REDIS) private readonly redis: Redis,
  ) {
    this.heartbeats = new WorkerHeartbeatRegistry(this.redis);
  }

  async getWorkers(): Promise<{ workers: WorkerHealthRecord[]; totalHealthy: number }> {
    const workers = await this.heartbeats.listHealthy();
    return {
      workers,
      totalHealthy: workers.length,
    };
  }

  async getQueues(): Promise<{
    queues: QueueLagMetrics[];
    outbox: OutboxBacklogMetrics;
  }> {
    const queueRows = await this.db.execute<{
      queue: string;
      scheduled: string;
      queued: string;
      active: string;
      completed: string;
      dead: string;
      oldest_queued_age_ms: string | null;
      oldest_due_scheduled_lag_ms: string | null;
    }>(sql`
      SELECT
        queue,
        COUNT(*) FILTER (WHERE state = 'scheduled') AS scheduled,
        COUNT(*) FILTER (WHERE state = 'queued') AS queued,
        COUNT(*) FILTER (WHERE state = 'active') AS active,
        COUNT(*) FILTER (WHERE state = 'completed') AS completed,
        COUNT(*) FILTER (WHERE state = 'dead') AS dead,
        EXTRACT(EPOCH FROM (NOW() - MIN(updated_at) FILTER (WHERE state = 'queued'))) * 1000
          AS oldest_queued_age_ms,
        EXTRACT(EPOCH FROM (NOW() - MIN(run_at) FILTER (WHERE state = 'scheduled' AND run_at <= NOW()))) * 1000
          AS oldest_due_scheduled_lag_ms
      FROM jobs
      GROUP BY queue
      ORDER BY queue ASC
    `);

    const outboxRows = await this.db.execute<{
      unpublished_count: string;
      oldest_unpublished_age_ms: string | null;
    }>(sql`
      SELECT
        COUNT(*) AS unpublished_count,
        EXTRACT(EPOCH FROM (NOW() - MIN(created_at))) * 1000 AS oldest_unpublished_age_ms
      FROM outbox_events
      WHERE published_at IS NULL
    `);

    const queues: QueueLagMetrics[] = queueRows.rows.map((r) => ({
      queue: r.queue,
      counts: {
        scheduled: Number(r.scheduled),
        queued: Number(r.queued),
        active: Number(r.active),
        completed: Number(r.completed),
        dead: Number(r.dead),
      },
      oldestQueuedAgeMs:
        r.oldest_queued_age_ms !== null
          ? Math.max(0, Math.round(Number(r.oldest_queued_age_ms)))
          : null,
      oldestDueScheduledLagMs:
        r.oldest_due_scheduled_lag_ms !== null
          ? Math.max(0, Math.round(Number(r.oldest_due_scheduled_lag_ms)))
          : null,
    }));

    const ob = outboxRows.rows[0];
    const outbox: OutboxBacklogMetrics = {
      unpublishedCount: ob ? Number(ob.unpublished_count) : 0,
      oldestUnpublishedAgeMs:
        ob && ob.oldest_unpublished_age_ms !== null
          ? Math.max(0, Math.round(Number(ob.oldest_unpublished_age_ms)))
          : null,
    };

    return { queues, outbox };
  }

  async getOverview() {
    const [workers, queueData, schedulerLeader] = await Promise.all([
      this.getWorkers(),
      this.getQueues(),
      this.redis.get(process.env.LEADER_LOCK_KEY ?? 'danfo:scheduler:leader'),
    ]);

    return {
      timestamp: new Date().toISOString(),
      schedulerLeader,
      workers,
      queues: queueData.queues,
      outbox: queueData.outbox,
    };
  }
}
