import type {
  CreateJobRequest,
  JobRecord,
  PriorityBand,
} from '@danfo/shared';

export interface DanfoClientOptions {
  apiUrl: string;
}

export interface AddJobOptions {
  priority?: PriorityBand;
  idempotencyKey?: string;
}

export interface AddJobResponse {
  job: JobRecord;
  deduplicated: boolean;
}

export interface GetJobResponse {
  job: JobRecord;
  attempts: Array<{
    id: string;
    jobId: string;
    attemptNumber: number;
    workerId: string;
    status: string;
    startedAt: string;
    finishedAt: string | null;
    error: string | null;
  }>;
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
}
