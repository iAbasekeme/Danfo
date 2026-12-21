import os from 'node:os';
import { randomUUID } from 'node:crypto';
import { Redis } from 'ioredis';

const RENEW_SCRIPT = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("PEXPIRE", KEYS[1], ARGV[2])
else
  return 0
end
`;

const RELEASE_SCRIPT = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
else
  return 0
end
`;

export interface RedisLeaderElectionOptions {
  redisUrl: string;
  lockKey?: string;
  ttlMs?: number;
  instanceId?: string;
  onAcquire: () => Promise<void> | void;
  onLose: () => Promise<void> | void;
}

/**
 * Coordinates single-leader execution across Scheduler replicas using a
 * Redis TTL lock with atomic Lua compare-and-renew / compare-and-delete.
 */
export class RedisLeaderElection {
  readonly instanceId: string;
  private readonly redis: Redis;
  private readonly lockKey: string;
  private readonly ttlMs: number;
  private readonly renewIntervalMs: number;
  private readonly onAcquire: () => Promise<void> | void;
  private readonly onLose: () => Promise<void> | void;

  private leader = false;
  private running = false;
  private timer: NodeJS.Timeout | null = null;
  private inFlight: Promise<void> | null = null;

  constructor(options: RedisLeaderElectionOptions) {
    this.redis = new Redis(options.redisUrl, {
      maxRetriesPerRequest: 2,
      enableReadyCheck: true,
    });
    this.lockKey = options.lockKey ?? 'danfo:scheduler:leader';
    this.ttlMs = options.ttlMs ?? 10_000;
    this.renewIntervalMs = Math.max(200, Math.floor(this.ttlMs / 3));
    this.instanceId =
      options.instanceId ??
      `scheduler-${os.hostname()}-${process.pid}-${randomUUID().slice(0, 8)}`;
    this.onAcquire = options.onAcquire;
    this.onLose = options.onLose;
  }

  isLeader(): boolean {
    return this.leader;
  }

  start(): void {
    this.running = true;
    console.log(
      `[danfo:leader:${this.instanceId}] Starting leader election (key=${this.lockKey}, ttl=${this.ttlMs}ms)`,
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
    if (this.leader) {
      this.leader = false;
      try {
        await this.onLose();
      } catch (err) {
        console.error(`[danfo:leader:${this.instanceId}] Error in onLose:`, err);
      }
      try {
        await this.redis.eval(RELEASE_SCRIPT, 1, this.lockKey, this.instanceId);
        console.log(`[danfo:leader:${this.instanceId}] Released leader lock.`);
      } catch (err) {
        console.error(
          `[danfo:leader:${this.instanceId}] Failed to release lock:`,
          err,
        );
      }
    }
    await this.redis.quit();
  }

  private scheduleNext(delayMs: number): void {
    if (!this.running) return;
    this.timer = setTimeout(() => {
      this.inFlight = this.tick()
        .catch((err) => {
          console.error(`[danfo:leader:${this.instanceId}] Election tick error:`, err);
        })
        .finally(() => {
          this.inFlight = null;
          this.scheduleNext(this.renewIntervalMs);
        });
    }, delayMs);
  }

  private async tick(): Promise<void> {
    if (!this.leader) {
      const res = await this.redis.set(
        this.lockKey,
        this.instanceId,
        'PX',
        this.ttlMs,
        'NX',
      );
      if (res === 'OK') {
        this.leader = true;
        console.log(`[danfo:leader:${this.instanceId}] Acquired leadership!`);
        await this.onAcquire();
      }
      return;
    }

    // Currently leader: atomically renew TTL if we still own the lock
    const renewed = await this.redis.eval(
      RENEW_SCRIPT,
      1,
      this.lockKey,
      this.instanceId,
      String(this.ttlMs),
    );

    if (renewed !== 1) {
      this.leader = false;
      console.warn(`[danfo:leader:${this.instanceId}] Lost leadership! Stepping down.`);
      await this.onLose();
    }
  }
}
