import type { Redis } from 'ioredis';

/**
 * Atomic ZSET-backed distributed concurrency semaphore.
 * - Prunes expired holders (score <= nowMs) so crashed workers never leak slots.
 * - If active count < limit (or token already held), adds/refreshes token with expiry = nowMs + ttlMs.
 * - Returns [1, activeCount] if acquired, or [0, activeCount] if saturated.
 */
const SEMAPHORE_ACQUIRE_LUA = `
local key = KEYS[1]
local token = ARGV[1]
local limit = tonumber(ARGV[2])
local nowMs = tonumber(ARGV[3])
local ttlMs = tonumber(ARGV[4])

redis.call("ZREMRANGEBYSCORE", key, "-inf", nowMs)

local existing = redis.call("ZSCORE", key, token)
if existing then
  redis.call("ZADD", key, nowMs + ttlMs, token)
  redis.call("PEXPIRE", key, ttlMs * 2)
  return {1, redis.call("ZCARD", key)}
end

local current = redis.call("ZCARD", key)
if current < limit then
  redis.call("ZADD", key, nowMs + ttlMs, token)
  redis.call("PEXPIRE", key, ttlMs * 2)
  return {1, current + 1}
end

return {0, current}
`;

const SEMAPHORE_RENEW_LUA = `
local key = KEYS[1]
local token = ARGV[1]
local nowMs = tonumber(ARGV[2])
local ttlMs = tonumber(ARGV[3])

if redis.call("ZSCORE", key, token) then
  redis.call("ZADD", key, nowMs + ttlMs, token)
  redis.call("PEXPIRE", key, ttlMs * 2)
  return 1
end
return 0
`;

/**
 * Atomic sliding-window log rate limiter backed by a Redis ZSET.
 * - Prunes entries older than (nowMs - windowMs).
 * - If count < maxRequests, inserts unique member at score nowMs and returns [1, 0, count + 1].
 * - Otherwise computes retryAfterMs = (oldestScore + windowMs) - nowMs and returns [0, retryAfterMs, count].
 */
const RATE_LIMIT_LUA = `
local key = KEYS[1]
local member = ARGV[1]
local maxRequests = tonumber(ARGV[2])
local windowMs = tonumber(ARGV[3])
local nowMs = tonumber(ARGV[4])

local windowStart = nowMs - windowMs
redis.call("ZREMRANGEBYSCORE", key, "-inf", windowStart)

local current = redis.call("ZCARD", key)
if current < maxRequests then
  redis.call("ZADD", key, nowMs, member)
  redis.call("PEXPIRE", key, windowMs + 1000)
  return {1, 0, current + 1}
end

local oldest = redis.call("ZRANGE", key, 0, 0, "WITHSCORES")
local retryAfterMs = windowMs
if oldest and oldest[2] then
  retryAfterMs = math.max(50, (tonumber(oldest[2]) + windowMs) - nowMs)
end
return {0, retryAfterMs, current}
`;

export interface SemaphoreResult {
  acquired: boolean;
  activeCount: number;
}

export class RedisSemaphore {
  constructor(
    private readonly redis: Redis,
    private readonly keyPrefix = 'danfo:sem:',
  ) {}

  private key(name: string): string {
    return `${this.keyPrefix}${name}`;
  }

  async acquire(
    name: string,
    token: string,
    limit: number,
    ttlMs: number,
  ): Promise<SemaphoreResult> {
    const [ok, active] = (await this.redis.eval(
      SEMAPHORE_ACQUIRE_LUA,
      1,
      this.key(name),
      token,
      String(limit),
      String(Date.now()),
      String(ttlMs),
    )) as [number, number];
    return { acquired: ok === 1, activeCount: active };
  }

  async renew(name: string, token: string, ttlMs: number): Promise<boolean> {
    const res = (await this.redis.eval(
      SEMAPHORE_RENEW_LUA,
      1,
      this.key(name),
      token,
      String(Date.now()),
      String(ttlMs),
    )) as number;
    return res === 1;
  }

  async release(name: string, token: string): Promise<void> {
    await this.redis.zrem(this.key(name), token);
  }
}

export interface RateLimitResult {
  allowed: boolean;
  retryAfterMs: number;
  currentCount: number;
}

export class RedisRateLimiter {
  constructor(
    private readonly redis: Redis,
    private readonly keyPrefix = 'danfo:ratelimit:',
  ) {}

  async consume(
    bucketKey: string,
    memberId: string,
    maxRequests: number,
    windowMs: number,
  ): Promise<RateLimitResult> {
    const [ok, retryAfterMs, currentCount] = (await this.redis.eval(
      RATE_LIMIT_LUA,
      1,
      `${this.keyPrefix}${bucketKey}`,
      memberId,
      String(maxRequests),
      String(windowMs),
      String(Date.now()),
    )) as [number, number, number];

    return {
      allowed: ok === 1,
      retryAfterMs,
      currentCount,
    };
  }
}
