import {
  BadRequestException,
  ConflictException,
  Inject,
  Injectable,
  NotFoundException,
} from '@nestjs/common';
import { and, desc, eq, inArray, sql } from 'drizzle-orm';
import {
  DEFAULT_QUEUE,
  extractTraceparent,
  getTracer,
  injectTraceparent,
  jobAttempts,
  jobs,
  outboxEvents,
  rabbitQueueName,
  SpanKind,
  withSpan,
  type DanfoDb,
  type JobAttemptRow,
  type JobRow,
  type JobState,
} from '@danfo/shared';
import { DANFO_DB } from '../db/db.module.js';
import type { CreateJobDto, ReplayJobDto } from './dto/create-job.dto.js';

export interface CreateJobResult {
  job: JobRow;
  deduplicated: boolean;
}

export interface JobWithAttempts {
  job: JobRow;
  attempts: JobAttemptRow[];
}

export interface ListJobsOptions {
  state?: JobState;
  queue?: string;
  limit?: number;
}

@Injectable()
export class JobsService {
  constructor(@Inject(DANFO_DB) private readonly db: DanfoDb) {}

  async createJob(
    dto: CreateJobDto,
    incomingTraceparent?: string,
  ): Promise<CreateJobResult> {
    if (dto.delayMs !== undefined && dto.runAt !== undefined) {
      throw new BadRequestException('Provide either delayMs or runAt, not both');
    }

    const queue = dto.queue ?? DEFAULT_QUEUE;
    const priority = dto.priority ?? 'default';
    const maxAttempts = dto.maxAttempts ?? 3;
    const backoffBaseMs = dto.backoffBaseMs ?? 1_000;
    const leaseDurationMs = dto.leaseDurationMs ?? 30_000;

    const now = new Date();
    let runAt = now;
    if (dto.delayMs !== undefined && dto.delayMs > 0) {
      runAt = new Date(now.getTime() + dto.delayMs);
    } else if (dto.runAt !== undefined) {
      runAt = new Date(dto.runAt);
    }

    const isDelayed = runAt.getTime() > now.getTime();
    const initialState = isDelayed ? 'scheduled' : 'queued';
    const tracer = getTracer('danfo-api');

    return withSpan(
      tracer,
      'danfo.api.create_job',
      {
        kind: SpanKind.SERVER,
        parentContext: extractTraceparent(incomingTraceparent),
        attributes: {
          'danfo.job.queue': queue,
          'danfo.job.name': dto.name,
          'danfo.job.priority': priority,
          'danfo.job.delayed': isDelayed,
        },
      },
      async (span) => {
        const traceparent = injectTraceparent(span);

        const result = await this.db.transaction(async (tx) => {
          if (dto.idempotencyKey) {
            const [inserted] = await tx
              .insert(jobs)
              .values({
                queue,
                name: dto.name,
                payload: dto.payload,
                priority,
                tenantId: dto.tenantId ?? null,
                concurrencyKey: dto.concurrencyKey ?? null,
                concurrencyLimit: dto.concurrencyLimit ?? null,
                state: initialState,
                runAt,
                idempotencyKey: dto.idempotencyKey,
                traceparent,
                maxAttempts,
                backoffBaseMs,
                leaseDurationMs,
              })
              .onConflictDoNothing({
                target: jobs.idempotencyKey,
                where: sql`${jobs.idempotencyKey} IS NOT NULL`,
              })
              .returning();

            if (!inserted) {
              const [existing] = await tx
                .select()
                .from(jobs)
                .where(eq(jobs.idempotencyKey, dto.idempotencyKey))
                .limit(1);

              if (!existing) {
                throw new Error('Failed to load existing job after idempotency conflict');
              }

              return { job: existing, deduplicated: true };
            }

            if (!isDelayed) {
              await tx.insert(outboxEvents).values({
                jobId: inserted.id,
                queue: inserted.queue,
                routingKey: rabbitQueueName(inserted.queue, inserted.priority),
                payload: {
                  jobId: inserted.id,
                  queue: inserted.queue,
                  name: inserted.name,
                  priority: inserted.priority,
                  traceparent,
                },
              });
            }

            return { job: inserted, deduplicated: false };
          }

          const [inserted] = await tx
            .insert(jobs)
            .values({
              queue,
              name: dto.name,
              payload: dto.payload,
              priority,
              tenantId: dto.tenantId ?? null,
              concurrencyKey: dto.concurrencyKey ?? null,
              concurrencyLimit: dto.concurrencyLimit ?? null,
              state: initialState,
              runAt,
              traceparent,
              maxAttempts,
              backoffBaseMs,
              leaseDurationMs,
            })
            .returning();

          if (!isDelayed) {
            await tx.insert(outboxEvents).values({
              jobId: inserted.id,
              queue: inserted.queue,
              routingKey: rabbitQueueName(inserted.queue, inserted.priority),
              payload: {
                jobId: inserted.id,
                queue: inserted.queue,
                name: inserted.name,
                priority: inserted.priority,
                traceparent,
              },
            });
          }

          return { job: inserted, deduplicated: false };
        });

        span.setAttribute('danfo.job.id', result.job.id);
        span.setAttribute('danfo.job.deduplicated', result.deduplicated);
        return result;
      },
    );
  }

  async getJob(id: string): Promise<JobWithAttempts> {
    const [job] = await this.db.select().from(jobs).where(eq(jobs.id, id)).limit(1);

    if (!job) {
      throw new NotFoundException(`Job ${id} not found`);
    }

    const attempts = await this.db
      .select()
      .from(jobAttempts)
      .where(eq(jobAttempts.jobId, id))
      .orderBy(desc(jobAttempts.attemptNumber));

    return { job, attempts };
  }

  async listJobs(options: ListJobsOptions = {}): Promise<JobWithAttempts[]> {
    const limit = Math.min(Math.max(options.limit ?? 50, 1), 200);
    const conditions = [];

    if (options.state) {
      conditions.push(eq(jobs.state, options.state));
    }
    if (options.queue) {
      conditions.push(eq(jobs.queue, options.queue));
    }

    const rows = await this.db
      .select()
      .from(jobs)
      .where(conditions.length > 0 ? and(...conditions) : undefined)
      .orderBy(desc(jobs.updatedAt))
      .limit(limit);

    if (rows.length === 0) {
      return [];
    }

    const jobIds = rows.map((r) => r.id);
    const allAttempts = await this.db
      .select()
      .from(jobAttempts)
      .where(inArray(jobAttempts.jobId, jobIds))
      .orderBy(desc(jobAttempts.attemptNumber));

    const attemptsByJob = new Map<string, JobAttemptRow[]>();
    for (const attempt of allAttempts) {
      const list = attemptsByJob.get(attempt.jobId) ?? [];
      list.push(attempt);
      attemptsByJob.set(attempt.jobId, list);
    }

    return rows.map((job) => ({
      job,
      attempts: attemptsByJob.get(job.id) ?? [],
    }));
  }

  /**
   * Replays a dead (DLQ) job by moving it back to `scheduled` (runAt = NOW())
   * and increasing `maxAttempts` while preserving monotonic `attempt` numbers
   * for fencing and keeping full attempt error history intact.
   */
  async replayJob(id: string, dto: ReplayJobDto = {}): Promise<JobRow> {
    const additionalAttempts = dto.additionalAttempts ?? 1;

    return this.db.transaction(async (tx) => {
      const [existing] = await tx
        .select()
        .from(jobs)
        .where(eq(jobs.id, id))
        .for('update')
        .limit(1);

      if (!existing) {
        throw new NotFoundException(`Job ${id} not found`);
      }

      if (existing.state !== 'dead') {
        throw new ConflictException(
          `Job ${id} cannot be replayed because its state is "${existing.state}" (expected "dead")`,
        );
      }

      const now = new Date();
      const [replayed] = await tx
        .update(jobs)
        .set({
          state: 'scheduled',
          runAt: now,
          maxAttempts: existing.attempt + additionalAttempts,
          leasedBy: null,
          leaseExpiresAt: null,
          updatedAt: now,
        })
        .where(and(eq(jobs.id, id), eq(jobs.state, 'dead')))
        .returning();

      return replayed;
    });
  }
}
