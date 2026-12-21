import { Controller, Get, Inject } from '@nestjs/common';
import { MetricsService } from './metrics.service.js';

@Controller('metrics')
export class MetricsController {
  constructor(
    @Inject(MetricsService) private readonly metricsService: MetricsService,
  ) {}

  @Get('workers')
  async workers() {
    return this.metricsService.getWorkers();
  }

  @Get('queues')
  async queues() {
    return this.metricsService.getQueues();
  }

  @Get('overview')
  async overview() {
    return this.metricsService.getOverview();
  }
}
