import { Controller, Get, Inject, Module } from '@nestjs/common';
import { sql } from 'drizzle-orm';
import type { DanfoDb } from '@danfo/shared';
import { DANFO_DB, DbModule } from './db/db.module.js';
import { JobsModule } from './jobs/jobs.module.js';
import { MetricsModule } from './metrics/metrics.module.js';
import { SchedulesModule } from './schedules/schedules.module.js';

@Controller('health')
class HealthController {
  constructor(@Inject(DANFO_DB) private readonly db: DanfoDb) {}

  @Get()
  async check() {
    await this.db.execute(sql`SELECT 1`);
    return { status: 'ok', service: 'danfo-api' };
  }
}

@Module({
  imports: [DbModule, JobsModule, SchedulesModule, MetricsModule],
  controllers: [HealthController],
})
export class AppModule {}
