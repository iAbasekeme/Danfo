import {
  BadRequestException,
  ConflictException,
  Inject,
  Injectable,
  NotFoundException,
} from '@nestjs/common';
import { desc, eq } from 'drizzle-orm';
import {
  computeNextCronRun,
  cronSchedules,
  DEFAULT_QUEUE,
  type CronScheduleRow,
  type DanfoDb,
} from '@danfo/shared';
import { DANFO_DB } from '../db/db.module.js';
import type { CreateScheduleDto, UpdateScheduleDto } from './dto/schedule.dto.js';

@Injectable()
export class SchedulesService {
  constructor(@Inject(DANFO_DB) private readonly db: DanfoDb) {}

  async create(dto: CreateScheduleDto): Promise<CronScheduleRow> {
    const timezone = dto.timezone ?? 'UTC';
    let nextRunAt: Date;
    try {
      nextRunAt = computeNextCronRun(dto.cronExpr, timezone);
    } catch (err) {
      throw new BadRequestException(
        `Invalid cron expression "${dto.cronExpr}" (tz=${timezone}): ${err instanceof Error ? err.message : String(err)}`,
      );
    }

    const [inserted] = await this.db
      .insert(cronSchedules)
      .values({
        name: dto.name,
        queue: dto.queue ?? DEFAULT_QUEUE,
        jobName: dto.jobName,
        payload: dto.payload,
        cronExpr: dto.cronExpr,
        timezone,
        priority: dto.priority ?? 'default',
        tenantId: dto.tenantId ?? null,
        concurrencyKey: dto.concurrencyKey ?? null,
        concurrencyLimit: dto.concurrencyLimit ?? null,
        maxAttempts: dto.maxAttempts ?? 3,
        backoffBaseMs: dto.backoffBaseMs ?? 1_000,
        leaseDurationMs: dto.leaseDurationMs ?? 30_000,
        enabled: dto.enabled ?? true,
        nextRunAt,
      })
      .onConflictDoNothing({ target: cronSchedules.name })
      .returning();

    if (!inserted) {
      throw new ConflictException(`Schedule "${dto.name}" already exists`);
    }

    return inserted;
  }

  async list(): Promise<CronScheduleRow[]> {
    return this.db
      .select()
      .from(cronSchedules)
      .orderBy(desc(cronSchedules.createdAt));
  }

  async findOne(id: string): Promise<CronScheduleRow> {
    const [row] = await this.db
      .select()
      .from(cronSchedules)
      .where(eq(cronSchedules.id, id))
      .limit(1);

    if (!row) {
      throw new NotFoundException(`Schedule ${id} not found`);
    }
    return row;
  }

  async update(id: string, dto: UpdateScheduleDto): Promise<CronScheduleRow> {
    const existing = await this.findOne(id);
    const cronExpr = dto.cronExpr ?? existing.cronExpr;
    const timezone = dto.timezone ?? existing.timezone;
    const enabled = dto.enabled ?? existing.enabled;

    let nextRunAt = existing.nextRunAt;
    if (
      dto.cronExpr !== undefined ||
      dto.timezone !== undefined ||
      (dto.enabled === true && !existing.enabled)
    ) {
      try {
        nextRunAt = computeNextCronRun(cronExpr, timezone);
      } catch (err) {
        throw new BadRequestException(
          `Invalid cron expression "${cronExpr}" (tz=${timezone}): ${err instanceof Error ? err.message : String(err)}`,
        );
      }
    }

    const [updated] = await this.db
      .update(cronSchedules)
      .set({
        cronExpr,
        timezone,
        payload: dto.payload ?? existing.payload,
        enabled,
        nextRunAt,
        updatedAt: new Date(),
      })
      .where(eq(cronSchedules.id, id))
      .returning();

    return updated;
  }

  async remove(id: string): Promise<void> {
    const deleted = await this.db
      .delete(cronSchedules)
      .where(eq(cronSchedules.id, id))
      .returning({ id: cronSchedules.id });

    if (deleted.length === 0) {
      throw new NotFoundException(`Schedule ${id} not found`);
    }
  }
}
