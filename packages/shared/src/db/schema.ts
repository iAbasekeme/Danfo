import {
  bigserial,
  boolean,
  index,
  integer,
  jsonb,
  pgTable,
  text,
  timestamp,
  uniqueIndex,
  uuid,
} from 'drizzle-orm/pg-core';
import { sql } from 'drizzle-orm';
import type { AttemptStatus, JobState, PriorityBand } from '../constants.js';
import type { OutboxJobEnvelope } from '../types.js';

export const jobs = pgTable(
  'jobs',
  {
    id: uuid('id').defaultRandom().primaryKey(),
    queue: text('queue').notNull().default('default'),
    name: text('name').notNull(),
    payload: jsonb('payload').$type<Record<string, unknown>>().notNull(),
    state: text('state').$type<JobState>().notNull().default('queued'),
    priority: text('priority').$type<PriorityBand>().notNull().default('default'),
    tenantId: text('tenant_id'),
    concurrencyKey: text('concurrency_key'),
    concurrencyLimit: integer('concurrency_limit'),
    idempotencyKey: text('idempotency_key'),
    traceparent: text('traceparent'),
    attempt: integer('attempt').notNull().default(0),
    maxAttempts: integer('max_attempts').notNull().default(3),
    leasedBy: text('leased_by'),
    leaseExpiresAt: timestamp('lease_expires_at', { withTimezone: true }),
    leaseDurationMs: integer('lease_duration_ms').notNull().default(30_000),
    backoffBaseMs: integer('backoff_base_ms').notNull().default(1_000),
    runAt: timestamp('run_at', { withTimezone: true }).notNull().defaultNow(),
    result: jsonb('result').$type<Record<string, unknown> | null>(),
    lastError: text('last_error'),
    createdAt: timestamp('created_at', { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp('updated_at', { withTimezone: true }).notNull().defaultNow(),
    completedAt: timestamp('completed_at', { withTimezone: true }),
  },
  (table) => [
    uniqueIndex('jobs_idempotency_key_uidx')
      .on(table.idempotencyKey)
      .where(sql`${table.idempotencyKey} IS NOT NULL`),
    index('jobs_state_run_at_idx').on(table.state, table.runAt),
    index('jobs_queue_state_idx').on(table.queue, table.state),
    index('jobs_active_lease_expires_idx')
      .on(table.leaseExpiresAt)
      .where(sql`${table.state} = 'active' AND ${table.leaseExpiresAt} IS NOT NULL`),
    index('jobs_scheduled_run_at_idx')
      .on(table.runAt)
      .where(sql`${table.state} = 'scheduled'`),
    index('jobs_tenant_state_idx')
      .on(table.tenantId, table.state)
      .where(sql`${table.tenantId} IS NOT NULL`),
  ],
);

export const jobAttempts = pgTable(
  'job_attempts',
  {
    id: uuid('id').defaultRandom().primaryKey(),
    jobId: uuid('job_id')
      .notNull()
      .references(() => jobs.id, { onDelete: 'cascade' }),
    attemptNumber: integer('attempt_number').notNull(),
    workerId: text('worker_id').notNull(),
    status: text('status').$type<AttemptStatus>().notNull().default('running'),
    startedAt: timestamp('started_at', { withTimezone: true }).notNull().defaultNow(),
    finishedAt: timestamp('finished_at', { withTimezone: true }),
    error: text('error'),
  },
  (table) => [
    uniqueIndex('job_attempts_job_attempt_uidx').on(table.jobId, table.attemptNumber),
  ],
);

export const outboxEvents = pgTable(
  'outbox_events',
  {
    id: bigserial('id', { mode: 'number' }).primaryKey(),
    jobId: uuid('job_id')
      .notNull()
      .references(() => jobs.id, { onDelete: 'cascade' }),
    queue: text('queue').notNull(),
    routingKey: text('routing_key').notNull(),
    payload: jsonb('payload').$type<OutboxJobEnvelope>().notNull(),
    createdAt: timestamp('created_at', { withTimezone: true }).notNull().defaultNow(),
    publishedAt: timestamp('published_at', { withTimezone: true }),
  },
  (table) => [
    index('outbox_events_unpublished_idx')
      .on(table.id)
      .where(sql`${table.publishedAt} IS NULL`),
  ],
);

export const cronSchedules = pgTable(
  'cron_schedules',
  {
    id: uuid('id').defaultRandom().primaryKey(),
    name: text('name').notNull(),
    queue: text('queue').notNull().default('default'),
    jobName: text('job_name').notNull(),
    payload: jsonb('payload').$type<Record<string, unknown>>().notNull(),
    cronExpr: text('cron_expr').notNull(),
    timezone: text('timezone').notNull().default('UTC'),
    priority: text('priority').$type<PriorityBand>().notNull().default('default'),
    tenantId: text('tenant_id'),
    concurrencyKey: text('concurrency_key'),
    concurrencyLimit: integer('concurrency_limit'),
    maxAttempts: integer('max_attempts').notNull().default(3),
    backoffBaseMs: integer('backoff_base_ms').notNull().default(1_000),
    leaseDurationMs: integer('lease_duration_ms').notNull().default(30_000),
    enabled: boolean('enabled').notNull().default(true),
    nextRunAt: timestamp('next_run_at', { withTimezone: true }).notNull(),
    lastRunAt: timestamp('last_run_at', { withTimezone: true }),
    createdAt: timestamp('created_at', { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp('updated_at', { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => [
    uniqueIndex('cron_schedules_name_uidx').on(table.name),
    index('cron_schedules_enabled_next_run_idx')
      .on(table.nextRunAt)
      .where(sql`${table.enabled} = true`),
  ],
);

export type JobRow = typeof jobs.$inferSelect;
export type NewJobRow = typeof jobs.$inferInsert;
export type JobAttemptRow = typeof jobAttempts.$inferSelect;
export type OutboxEventRow = typeof outboxEvents.$inferSelect;
export type CronScheduleRow = typeof cronSchedules.$inferSelect;
export type NewCronScheduleRow = typeof cronSchedules.$inferInsert;
