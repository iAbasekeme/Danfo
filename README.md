# Danfo

A distributed background job platform in **Node.js + TypeScript** — a simplified BullMQ Cloud / Trigger.dev built around clear separation of concerns:

- **Postgres** is the single source of truth (`jobs`, `job_attempts`, `outbox_events`, `cron_schedules`).
- **RabbitMQ** is transport only (`critical`, `default`, `low` priority queues) — never authoritative state.
- **Redis** holds throwaway coordination only (scheduler leader lock, worker heartbeats, concurrency semaphores, per-tenant sliding-window rate limits).

Delivery is **at-least-once**, made safe by **idempotency keys** plus **leases fenced by monotonic attempt numbers**. Delayed jobs, retries, and DLQ replays all flow through the same scheduler path.

---

## Architecture

```mermaid
flowchart LR
  Client["Client / SDK\nqueue.add()"] -->|POST /jobs| API["API (NestJS)\nvalidate · idempotency key"]
  API -->|job + outbox, 1 txn| PG[("Postgres (Source of Truth)\njobs · attempts · outbox · cron")]
  PG -->|poll due / cron / expired leases| Sched["Scheduler (Leader Only)\npromote · relay · reap · cron"]
  Sched -.->|leader lock| Redis[("Redis (Throwaway Coordination)\nleader · heartbeats · semaphores · rate limits")]
  Sched -->|publish outbox (confirms)| RMQ[("RabbitMQ (Transport Only)\ncritical · default · low")]
  RMQ -->|weighted consume, prefetch N| Workers["Workers (SDK)\ndirect RabbitMQ + PG"]
  Workers -.->|heartbeat · semaphores · rate limits| Redis
  Workers -->|result, fenced by attempt #| PG
```

### Why this architecture holds
- **Transactional Outbox** closes the Postgres ↔ RabbitMQ dual-write gap: a job and its outbox event commit atomically in one Postgres transaction, and the leader Scheduler relays unpublished events using `FOR UPDATE SKIP LOCKED` + RabbitMQ publisher confirms.
- **Attempt-Number Fencing** neutralizes zombie workers: every lease renewal, completion, and failure write is guarded by `WHERE id = $id AND attempt = $attempt AND state = 'active' AND leased_by = $workerId`. If a stalled worker's lease is reaped and attempt `N+1` runs elsewhere, the zombie's late write matches `0` rows and is rejected.
- **Throwaway Redis**: if Redis flushes or restarts, no job state is lost — leaders re-elect, workers re-publish heartbeats, and semaphores/rate-limit windows rebuild automatically.

---

## Job Lifecycle (Delays, Retries & Replays Share One Path)

```mermaid
stateDiagram-v2
  [*] --> scheduled: delayMs / runAt
  [*] --> queued: immediate
  scheduled --> queued: DueJobPromoter (run_at <= NOW)
  queued --> active: Worker claims lease (attempt += 1)
  active --> completed: Fenced ack
  active --> scheduled: Error / lease expired & attempt < maxAttempts (backoff)
  active --> dead: Error / lease expired & attempt >= maxAttempts
  dead --> scheduled: POST /jobs/:id/replay (bumps maxAttempts)
```

---

## Workspace Layout

| Package | Responsibility |
| --- | --- |
| [`apps/api`](apps/api) | NestJS HTTP API: `/jobs`, `/jobs/:id/replay`, `/schedules`, `/metrics/{workers,queues,overview}`, `/health` |
| [`apps/scheduler`](apps/scheduler) | Single-leader daemon (Redis Lua lock): `OutboxRelay`, `DueJobPromoter`, `LeaseReaper`, `CronDispatcher` |
| [`packages/shared`](packages/shared) | Drizzle schema, SQL migrations (`0000`–`0004`), backoff, cron parser, Redis Lua semaphore & rate limiter, heartbeat registry, OpenTelemetry W3C `traceparent` helper |
| [`packages/sdk`](packages/sdk) | `DanfoClient` (`queue().add()`, schedules, DLQ replay, metrics) and `DanfoWorker` (weighted `6:3:1` priority consume, lease renewal, fencing, heartbeats, OTel consumer spans) |
| [`examples/flyrinzo-demo`](examples/flyrinzo-demo) | Phase 1–5 end-to-end verification suites |
| [`benchmarks`](benchmarks) | `SIGKILL` worker chaos test, `k6` HTTP load test, and end-to-end throughput/latency benchmark |

---

## Build Roadmap (All 6 Phases Complete)

1. **Core loop** — `POST /jobs` → Postgres + outbox (single txn) → RabbitMQ → SDK worker → fenced ack + idempotency deduplication
2. **Reliability** — job leases + auto-renewal, `LeaseReaper`, attempt fencing against zombie workers, exponential backoff with jitter, DLQ (`GET /jobs/dead`) + `POST /jobs/:id/replay`
3. **Scheduling** — delayed jobs (`delayMs` / `runAt`), timezone-aware 5/6-field cron schedules (`/schedules`), Redis leader election with Lua compare-and-renew + automatic failover
4. **Control** — priority bands (`critical`, `default`, `low`) with weighted `6:3:1` consumption, Redis ZSET concurrency semaphores, per-tenant sliding-window rate limits (smooth deferral without burning retry attempts)
5. **Observability** — Redis worker heartbeats, `/metrics/workers`, `/metrics/queues` (queue lag & outbox backlog), `/metrics/overview`, W3C `traceparent` OpenTelemetry propagation `API → Postgres → Scheduler → RabbitMQ → Worker`
6. **Proof** — OS-level `SIGKILL` chaos test (`benchmarks/chaos-test.ts`), k6 load test (`benchmarks/k6-load-test.js`), and end-to-end throughput/latency benchmark (`benchmarks/e2e-benchmark.ts`)

---

## Quickstart

```bash
# 1. Install dependencies and build all packages
pnpm install
pnpm build

# 2. Start Postgres (5439), RabbitMQ (5672 / 15672), and Redis (6389)
pnpm infra:up

# 3. Apply SQL migrations
pnpm db:migrate

# 4. Start the API and Scheduler (in separate terminals)
pnpm dev:api
pnpm dev:scheduler

# 5. Run the end-to-end verification suites
pnpm demo          # Phase 1: core loop + idempotency deduplication
pnpm demo:phase2   # Phase 2: retries/backoff, DLQ/replay, lease reaper & zombie fencing
pnpm demo:phase3   # Phase 3: delayed jobs & cron schedules
pnpm demo:phase4   # Phase 4: weighted priority bands (6:3:1), semaphores, tenant rate limits
pnpm demo:phase5   # Phase 5: worker heartbeats, queue lag, OTel API -> Worker traces
```

---

## SDK Usage

### Enqueueing Jobs (`DanfoClient`)

```ts
import { DanfoClient } from '@danfo/sdk';

const danfo = new DanfoClient({ apiUrl: 'http://localhost:3000' });

// Immediate or delayed job with idempotency, priority, concurrency & tenant controls
const { job, deduplicated } = await danfo.queue('default').add(
  'publish_post',
  { postId: 'post_9842', platform: 'x' },
  {
    idempotencyKey: 'flyrinzo-post-9842',
    priority: 'critical',
    tenantId: 'workspace_acme',
    concurrencyKey: 'x-account:acme',
    concurrencyLimit: 2,
    maxAttempts: 3,
    backoffBaseMs: 1_000,
    delayMs: 5_000,
  },
);
```

### Running Workers (`DanfoWorker`)

```ts
import { DanfoWorker } from '@danfo/sdk';

const worker = new DanfoWorker({
  queue: 'default',
  rabbitUrl: 'amqp://danfo:danfo@localhost:5672',
  databaseUrl: 'postgres://danfo:danfo@localhost:5439/danfo',
  redisUrl: 'redis://localhost:6389',
  prefetch: 10,
  priorityWeights: { critical: 6, default: 3, low: 1 },
  tenantRateLimit: { maxJobs: 20, windowMs: 60_000 },
  handler: async (job) => {
    console.log(`Executing ${job.name} attempt=${job.attempt} trace=${job.traceId}`);
    return { published: true };
  },
});

await worker.start();
```

---

## Chaos Testing & Benchmarks

With Postgres, RabbitMQ, Redis, API, and Scheduler running:

```bash
# Kill 3 of 4 OS worker processes mid-job with SIGKILL (-9) and verify 0 lost jobs
pnpm test:chaos

# End-to-end throughput & p50/p95/p99 latency benchmark (500 jobs across 4 workers)
pnpm bench

# HTTP ingress load test with k6 (requires k6 CLI installed)
k6 run benchmarks/k6-load-test.js
```

### Verified Test Matrix

| Suite | What it proves |
| --- | --- |
| `pnpm demo` | Atomic `jobs + outbox_events` insert, idempotency deduplication, outbox relay, worker ack |
| `pnpm demo:phase2` | Exponential backoff retries, DLQ + replay preserving monotonic attempt fencing, lease reaper fencing out zombie workers |
| `pnpm demo:phase3` | Delayed jobs (`scheduled → queued`), 6-field cron firing with per-slot idempotency, Redis leader election failover |
| `pnpm demo:phase4` | Exact `6:3:1` priority band scheduling without starving `low`, Redis concurrency semaphore (`maxObserved <= limit`), per-tenant sliding-window rate limit |
| `pnpm demo:phase5` | Live Redis worker heartbeats & deregistration, `/metrics/queues` lag reporting, W3C `traceparent` OTel chain `API → Scheduler → Worker` |
| `pnpm test:chaos` | 100% job completion (`0` lost, `0` dead) after mid-flight `SIGKILL` of 3 OS worker processes + automatic heartbeat expiry |
| `pnpm bench` / `k6` | Sustained `POST /jobs` req/s + p50/p95/p99 ingress and full pipeline latency |
