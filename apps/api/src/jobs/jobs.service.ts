import { Inject, Injectable, NotFoundException } from '@nestjs/common';
import { desc, eq, sql } from 'drizzle-orm';
import {
  DEFAULT_QUEUE,
  jobAttempts,
  jobs,
  outboxEvents,
  rabbitQueueName,
  type DanfoDb,
  type JobAttemptRow,
  type JobRow,
} from '@danfo/shared';
import { DANFO_DB } from '../db/db.module.js';
import type { CreateJobDto } from './dto/create-job.dto.js';

export interface CreateJobResult {
  job: JobRow;
  deduplicated: boolean;
}

export interface JobWithAttempts {
  job: JobRow;
  attempts: JobAttemptRow[];
}

@Injectable()
export class JobsService {
  constructor(@Inject(DANFO_DB) private readonly db: DanfoDb) {}

  async createJob(dto: CreateJobDto): Promise<CreateJobResult> {
    const queue = dto.queue ?? DEFAULT_QUEUE;
    const priority = dto.priority ?? 'default';

    return this.db.transaction(async (tx) => {
      if (dto.idempotencyKey) {
        const [inserted] = await tx
          .insert(jobs)
          .values({
            queue,
            name: dto.name,
            payload: dto.payload,
            priority,
            state: 'queued',
            idempotencyKey: dto.idempotencyKey,
            maxAttempts: 1,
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

        await tx.insert(outboxEvents).values({
          jobId: inserted.id,
          queue: inserted.queue,
          routingKey: rabbitQueueName(inserted.queue),
          payload: {
            jobId: inserted.id,
            queue: inserted.queue,
            name: inserted.name,
            priority: inserted.priority,
          },
        });

        return { job: inserted, deduplicated: false };
      }

      const [inserted] = await tx
        .insert(jobs)
        .values({
          queue,
          name: dto.name,
          payload: dto.payload,
          priority,
          state: 'queued',
          maxAttempts: 1,
        })
        .returning();

      await tx.insert(outboxEvents).values({
        jobId: inserted.id,
        queue: inserted.queue,
        routingKey: rabbitQueueName(inserted.queue),
        payload: {
          jobId: inserted.id,
          queue: inserted.queue,
          name: inserted.name,
          priority: inserted.priority,
        },
      });

      return { job: inserted, deduplicated: false };
    });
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
}
