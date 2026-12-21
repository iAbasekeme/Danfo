# Danfo

A distributed background job platform in Node.js + TypeScript.

**Postgres** is the source of truth (`jobs`, `job_attempts`, `outbox_events`), **RabbitMQ** moves ready jobs to workers, and **Redis** holds throwaway coordination (leader lock, heartbeats, concurrency semaphores, tenant rate limits). Delivery is at-least-once, made safe by idempotency keys plus leases fenced by attempt number.

## Workspace Layout

- [`apps/api`](apps/api) — NestJS HTTP API (`POST /jobs`, `GET /jobs/:id`, `GET /health`) with transactional outbox + idempotency keys
- [`apps/scheduler`](apps/scheduler) — Outbox relay (`SKIP LOCKED` + RabbitMQ publisher confirms)
- [`packages/shared`](packages/shared) — Drizzle schema, SQL migrations, shared types and constants
- [`packages/sdk`](packages/sdk) — `DanfoClient` (`queue.add()`) and `DanfoWorker` (direct RabbitMQ consumer + fenced Postgres result writes)
- [`examples/flyrinzo-demo`](examples/flyrinzo-demo) — End-to-end demo client & worker

## Build Roadmap

1. **Core loop** *(done)* — `submit -> PG -> outbox -> Rabbit -> worker -> ack`
2. **Reliability** *(done)* — leases, reaper, attempt fencing, retries + backoff, DLQ + replay
3. **Scheduling** *(done)* — delayed + cron jobs, scheduler leader election
4. **Control** *(done)* — priority bands, concurrency semaphores, per-tenant rate limits
5. **Observability** *(current)* — heartbeats, worker health, queue lag, OpenTelemetry traces
6. **Proof** — chaos tests, k6 load test, benchmarked README

## Quickstart (Phase 1)

```bash
# 1. Install dependencies
pnpm install

# 2. Start Postgres, RabbitMQ, and Redis
pnpm infra:up

# 3. Run SQL migrations
pnpm db:migrate

# 4. Start the API and Scheduler (in separate terminals)
pnpm dev:api
pnpm dev:scheduler

# 5. Run the Flyrinzo end-to-end demo
pnpm demo
```
