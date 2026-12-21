import type {
  CreateJobRequest,
  JobRecord,
  JobState,
  PriorityBand,
  ReplayJobRequest,
} from '@danfo/shared';

export interface DanfoClientOptions {
  apiUrl: string;
}

export interface AddJobOptions {
  priority?: PriorityBand;
  idempotencyKey?: string;
  maxAttempts?: number;
  backoffBaseMs?: number;
  leaseDurationMs?: number;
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
    return this.client.createJob({
      queue: this.queueName,
      name,
      payload,
      priority: options.priority,
      idempotencyKey: options.idempotencyKey,
      maxAttempts: options.maxAttempts,
      backoffBaseMs: options.backoffBaseMs,
      leaseDurationMs: options.leaseDurationMs,
    });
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

  async createJob(request: CreateJobRequest): Promise<AddJobResponse> {
    const res = await fetch(`${this.apiUrl}/jobs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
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
}
