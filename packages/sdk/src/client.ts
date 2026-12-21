import type {
  CreateJobRequest,
  CreateScheduleRequest,
  JobRecord,
  JobState,
  PriorityBand,
  ReplayJobRequest,
  ScheduleRecord,
  UpdateScheduleRequest,
  WorkerHealthRecord,
} from '@danfo/shared';

export interface DanfoClientOptions {
  apiUrl: string;
}

export interface AddJobOptions {
  priority?: PriorityBand;
  tenantId?: string;
  concurrencyKey?: string;
  concurrencyLimit?: number;
  idempotencyKey?: string;
  maxAttempts?: number;
  backoffBaseMs?: number;
  leaseDurationMs?: number;
  delayMs?: number;
  runAt?: string | Date;
  traceparent?: string;
}

export interface AddJobResponse {
  job: JobRecord;
  deduplicated: boolean;
}

export interface JobAttemptRecord {
  id: string;
  jobId: string;
  attemptNumber: number;
  workerId: string;
  status: string;
  startedAt: string;
  finishedAt: string | null;
  error: string | null;
}

export interface GetJobResponse {
  job: JobRecord;
  attempts: JobAttemptRecord[];
}

export interface ListJobsOptions {
  state?: JobState;
  queue?: string;
  limit?: number;
}

export interface ListJobsResponse {
  items: GetJobResponse[];
}

export interface ReplayJobResponse {
  job: JobRecord;
}

export interface ScheduleResponse {
  schedule: ScheduleRecord;
}

export interface ListSchedulesResponse {
  items: ScheduleRecord[];
}

export interface WorkerHealthResponse {
  workers: WorkerHealthRecord[];
  totalHealthy: number;
}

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

export interface QueueMetricsResponse {
  queues: QueueLagMetrics[];
  outbox: {
    unpublishedCount: number;
    oldestUnpublishedAgeMs: number | null;
  };
}

export interface OverviewMetricsResponse {
  timestamp: string;
  schedulerLeader: string | null;
  workers: WorkerHealthResponse;
  queues: QueueLagMetrics[];
  outbox: {
    unpublishedCount: number;
    oldestUnpublishedAgeMs: number | null;
  };
}

export class DanfoQueue {
  constructor(
    private readonly client: DanfoClient,
    private readonly queueName: string,
  ) {}

  async add(
    name: string,
    payload: Record<string, unknown>,
    options: AddJobOptions = {},
  ): Promise<AddJobResponse> {
    return this.client.createJob(
      {
        queue: this.queueName,
        name,
        payload,
        priority: options.priority,
        tenantId: options.tenantId,
        concurrencyKey: options.concurrencyKey,
        concurrencyLimit: options.concurrencyLimit,
        idempotencyKey: options.idempotencyKey,
        maxAttempts: options.maxAttempts,
        backoffBaseMs: options.backoffBaseMs,
        leaseDurationMs: options.leaseDurationMs,
        delayMs: options.delayMs,
        runAt:
          options.runAt instanceof Date
            ? options.runAt.toISOString()
            : options.runAt,
      },
      options.traceparent,
    );
  }
}

export class DanfoClient {
  private readonly apiUrl: string;

  constructor(options: DanfoClientOptions) {
    this.apiUrl = options.apiUrl.replace(/\/+$/, '');
  }

  queue(name = 'default'): DanfoQueue {
    return new DanfoQueue(this, name);
  }

  async createJob(
    request: CreateJobRequest,
    traceparent?: string,
  ): Promise<AddJobResponse> {
    const headers: Record<string, string> = {
      'content-type': 'application/json',
    };
    if (traceparent) {
      headers.traceparent = traceparent;
    }

    const res = await fetch(`${this.apiUrl}/jobs`, {
      method: 'POST',
      headers,
      body: JSON.stringify(request),
    });

    if (!res.ok) {
      const body = await res.text();
      throw new Error(`Danfo API POST /jobs failed (${res.status}): ${body}`);
    }

    return (await res.json()) as AddJobResponse;
  }

  async getJob(jobId: string): Promise<GetJobResponse> {
    const res = await fetch(`${this.apiUrl}/jobs/${encodeURIComponent(jobId)}`);
    if (!res.ok) {
      const body = await res.text();
      throw new Error(`Danfo API GET /jobs/${jobId} failed (${res.status}): ${body}`);
    }
    return (await res.json()) as GetJobResponse;
  }

  async listJobs(options: ListJobsOptions = {}): Promise<ListJobsResponse> {
    const params = new URLSearchParams();
    if (options.state) params.set('state', options.state);
    if (options.queue) params.set('queue', options.queue);
    if (options.limit !== undefined) params.set('limit', String(options.limit));
    const qs = params.toString();
    const res = await fetch(`${this.apiUrl}/jobs${qs ? `?${qs}` : ''}`);
    if (!res.ok) {
      const body = await res.text();
      throw new Error(`Danfo API GET /jobs failed (${res.status}): ${body}`);
    }
    return (await res.json()) as ListJobsResponse;
  }

  async listDeadJobs(options: Omit<ListJobsOptions, 'state'> = {}): Promise<ListJobsResponse> {
    return this.listJobs({ ...options, state: 'dead' });
  }

  async replayJob(
    jobId: string,
    options: ReplayJobRequest = {},
  ): Promise<ReplayJobResponse> {
    const res = await fetch(
      `${this.apiUrl}/jobs/${encodeURIComponent(jobId)}/replay`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(options),
      },
    );
    if (!res.ok) {
      const body = await res.text();
      throw new Error(
        `Danfo API POST /jobs/${jobId}/replay failed (${res.status}): ${body}`,
      );
    }
    return (await res.json()) as ReplayJobResponse;
  }

  async createSchedule(request: CreateScheduleRequest): Promise<ScheduleResponse> {
    const res = await fetch(`${this.apiUrl}/schedules`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(request),
    });
    if (!res.ok) {
      const body = await res.text();
      throw new Error(`Danfo API POST /schedules failed (${res.status}): ${body}`);
    }
    return (await res.json()) as ScheduleResponse;
  }

  async listSchedules(): Promise<ListSchedulesResponse> {
    const res = await fetch(`${this.apiUrl}/schedules`);
    if (!res.ok) {
      const body = await res.text();
      throw new Error(`Danfo API GET /schedules failed (${res.status}): ${body}`);
    }
    return (await res.json()) as ListSchedulesResponse;
  }

  async getSchedule(scheduleId: string): Promise<ScheduleResponse> {
    const res = await fetch(
      `${this.apiUrl}/schedules/${encodeURIComponent(scheduleId)}`,
    );
    if (!res.ok) {
      const body = await res.text();
      throw new Error(
        `Danfo API GET /schedules/${scheduleId} failed (${res.status}): ${body}`,
      );
    }
    return (await res.json()) as ScheduleResponse;
  }

  async updateSchedule(
    scheduleId: string,
    request: UpdateScheduleRequest,
  ): Promise<ScheduleResponse> {
    const res = await fetch(
      `${this.apiUrl}/schedules/${encodeURIComponent(scheduleId)}`,
      {
        method: 'PATCH',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(request),
      },
    );
    if (!res.ok) {
      const body = await res.text();
      throw new Error(
        `Danfo API PATCH /schedules/${scheduleId} failed (${res.status}): ${body}`,
      );
    }
    return (await res.json()) as ScheduleResponse;
  }

  async deleteSchedule(scheduleId: string): Promise<void> {
    const res = await fetch(
      `${this.apiUrl}/schedules/${encodeURIComponent(scheduleId)}`,
      { method: 'DELETE' },
    );
    if (!res.ok) {
      const body = await res.text();
      throw new Error(
        `Danfo API DELETE /schedules/${scheduleId} failed (${res.status}): ${body}`,
      );
    }
  }

  async getWorkerHealth(): Promise<WorkerHealthResponse> {
    const res = await fetch(`${this.apiUrl}/metrics/workers`);
    if (!res.ok) {
      const body = await res.text();
      throw new Error(`Danfo API GET /metrics/workers failed (${res.status}): ${body}`);
    }
    return (await res.json()) as WorkerHealthResponse;
  }

  async getQueueMetrics(): Promise<QueueMetricsResponse> {
    const res = await fetch(`${this.apiUrl}/metrics/queues`);
    if (!res.ok) {
      const body = await res.text();
      throw new Error(`Danfo API GET /metrics/queues failed (${res.status}): ${body}`);
    }
    return (await res.json()) as QueueMetricsResponse;
  }

  async getOverviewMetrics(): Promise<OverviewMetricsResponse> {
    const res = await fetch(`${this.apiUrl}/metrics/overview`);
    if (!res.ok) {
      const body = await res.text();
      throw new Error(`Danfo API GET /metrics/overview failed (${res.status}): ${body}`);
    }
    return (await res.json()) as OverviewMetricsResponse;
  }
}
