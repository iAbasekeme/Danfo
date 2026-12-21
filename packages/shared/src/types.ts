import type { JobState, PriorityBand } from './constants.js';

export interface OutboxJobEnvelope {
  jobId: string;
  queue: string;
  name: string;
  priority: PriorityBand;
}

export interface CreateJobRequest {
  queue?: string;
  name: string;
  payload: Record<string, unknown>;
  priority?: PriorityBand;
  idempotencyKey?: string;
  maxAttempts?: number;
  backoffBaseMs?: number;
  leaseDurationMs?: number;
}

export interface ReplayJobRequest {
  additionalAttempts?: number;
}

export interface JobRecord {
  id: string;
  queue: string;
  name: string;
  payload: Record<string, unknown>;
  state: JobState;
  priority: PriorityBand;
  idempotencyKey: string | null;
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
