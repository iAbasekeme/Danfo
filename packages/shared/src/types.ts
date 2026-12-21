import type { JobState, PriorityBand } from './constants.js';

export interface OutboxJobEnvelope {
  jobId: string;
  queue: string;
  name: string;
  priority: PriorityBand;
  traceparent?: string | null;
}

export interface CreateJobRequest {
  queue?: string;
  name: string;
  payload: Record<string, unknown>;
  priority?: PriorityBand;
  tenantId?: string;
  concurrencyKey?: string;
  concurrencyLimit?: number;
  idempotencyKey?: string;
  maxAttempts?: number;
  backoffBaseMs?: number;
  leaseDurationMs?: number;
  /** Delay execution by N milliseconds from now. */
  delayMs?: number;
  /** Schedule execution at a specific ISO-8601 timestamp. */
  runAt?: string;
}

export interface ReplayJobRequest {
  additionalAttempts?: number;
}

export interface CreateScheduleRequest {
  name: string;
  queue?: string;
  jobName: string;
  payload: Record<string, unknown>;
  cronExpr: string;
  timezone?: string;
  priority?: PriorityBand;
  tenantId?: string;
  concurrencyKey?: string;
  concurrencyLimit?: number;
  maxAttempts?: number;
  backoffBaseMs?: number;
  leaseDurationMs?: number;
  enabled?: boolean;
}

export interface UpdateScheduleRequest {
  cronExpr?: string;
  timezone?: string;
  payload?: Record<string, unknown>;
  enabled?: boolean;
}

export interface JobRecord {
  id: string;
  queue: string;
  name: string;
  payload: Record<string, unknown>;
  state: JobState;
  priority: PriorityBand;
  tenantId: string | null;
  concurrencyKey: string | null;
  concurrencyLimit: number | null;
  idempotencyKey: string | null;
  traceparent: string | null;
  attempt: number;
  maxAttempts: number;
  leasedBy: string | null;
  leaseExpiresAt: string | null;
  leaseDurationMs: number;
  backoffBaseMs: number;
  runAt: string;
  result: Record<string, unknown> | null;
  lastError: string | null;
  createdAt: string;
  updatedAt: string;
  completedAt: string | null;
}

export interface ScheduleRecord {
  id: string;
  name: string;
  queue: string;
  jobName: string;
  payload: Record<string, unknown>;
  cronExpr: string;
  timezone: string;
  priority: PriorityBand;
  tenantId: string | null;
  concurrencyKey: string | null;
  concurrencyLimit: number | null;
  maxAttempts: number;
  backoffBaseMs: number;
  leaseDurationMs: number;
  enabled: boolean;
  nextRunAt: string;
  lastRunAt: string | null;
  createdAt: string;
  updatedAt: string;
}
