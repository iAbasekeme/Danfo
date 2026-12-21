import type { Redis } from 'ioredis';

export interface WorkerHeartbeatPayload {
  workerId: string;
  queue: string;
  hostname: string;
  pid: number;
  concurrency: number;
  inFlight: number;
  processedCount: number;
  failedCount: number;
  startedAt: string;
  lastHeartbeatAt: string;
}

export interface WorkerHealthRecord extends WorkerHeartbeatPayload {
  status: 'healthy';
  ageMs: number;
}

const ACTIVE_INDEX_KEY = 'danfo:workers:active';
const HEARTBEAT_KEY_PREFIX = 'danfo:workers:heartbeat:';

/**
 * Redis-backed worker heartbeat registry.
 * Workers publish heartbeats with a short TTL; crashed workers vanish automatically.
 */
export class WorkerHeartbeatRegistry {
  constructor(private readonly redis: Redis) {}

  async publish(payload: WorkerHeartbeatPayload, ttlMs = 15_000): Promise<void> {
    const key = `${HEARTBEAT_KEY_PREFIX}${payload.workerId}`;
    const expiresAt = Date.now() + ttlMs;
    const multi = this.redis.multi();
    multi.set(key, JSON.stringify(payload), 'PX', ttlMs);
    multi.zadd(ACTIVE_INDEX_KEY, expiresAt, payload.workerId);
    await multi.exec();
  }

  async remove(workerId: string): Promise<void> {
    const multi = this.redis.multi();
    multi.del(`${HEARTBEAT_KEY_PREFIX}${workerId}`);
    multi.zrem(ACTIVE_INDEX_KEY, workerId);
    await multi.exec();
  }

  async listHealthy(): Promise<WorkerHealthRecord[]> {
    const now = Date.now();
    // Prune expired entries from the active index
    await this.redis.zremrangebyscore(ACTIVE_INDEX_KEY, '-inf', now);

    const workerIds = await this.redis.zrange(ACTIVE_INDEX_KEY, 0, -1);
    if (workerIds.length === 0) {
      return [];
    }

    const keys = workerIds.map((id) => `${HEARTBEAT_KEY_PREFIX}${id}`);
    const values = await this.redis.mget(...keys);

    const workers: WorkerHealthRecord[] = [];
    for (const raw of values) {
      if (!raw) continue;
      try {
        const parsed = JSON.parse(raw) as WorkerHeartbeatPayload;
        const lastMs = Date.parse(parsed.lastHeartbeatAt);
        workers.push({
          ...parsed,
          status: 'healthy',
          ageMs: Number.isFinite(lastMs) ? Math.max(0, now - lastMs) : 0,
        });
      } catch {
        // skip malformed entry
      }
    }

    return workers;
  }
}
