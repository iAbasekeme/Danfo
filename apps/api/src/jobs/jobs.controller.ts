import {
  BadRequestException,
  Body,
  Controller,
  Get,
  Headers,
  HttpCode,
  HttpStatus,
  Inject,
  Param,
  ParseUUIDPipe,
  Post,
  Query,
} from '@nestjs/common';
import { JOB_STATES, type JobState } from '@danfo/shared';
import { CreateJobDto, ReplayJobDto } from './dto/create-job.dto.js';
import { JobsService } from './jobs.service.js';

@Controller('jobs')
export class JobsController {
  constructor(@Inject(JobsService) private readonly jobsService: JobsService) {}

  @Post()
  @HttpCode(HttpStatus.CREATED)
  async create(
    @Body() dto: CreateJobDto,
    @Headers('traceparent') traceparent?: string,
  ) {
    return this.jobsService.createJob(dto, traceparent);
  }

  @Get()
  async list(
    @Query('state') state?: string,
    @Query('queue') queue?: string,
    @Query('limit') limitRaw?: string,
  ) {
    let parsedState: JobState | undefined;
    if (state !== undefined) {
      if (!(JOB_STATES as readonly string[]).includes(state)) {
        throw new BadRequestException(
          `Invalid state "${state}". Allowed: ${JOB_STATES.join(', ')}`,
        );
      }
      parsedState = state as JobState;
    }

    const limit = limitRaw !== undefined ? Number(limitRaw) : undefined;
    if (limit !== undefined && (!Number.isInteger(limit) || limit < 1)) {
      throw new BadRequestException('limit must be a positive integer');
    }

    const items = await this.jobsService.listJobs({
      state: parsedState,
      queue,
      limit,
    });
    return { items };
  }

  @Get('dead')
  async listDead(@Query('queue') queue?: string, @Query('limit') limitRaw?: string) {
    const limit = limitRaw !== undefined ? Number(limitRaw) : undefined;
    const items = await this.jobsService.listJobs({
      state: 'dead',
      queue,
      limit,
    });
    return { items };
  }

  @Get(':id')
  async findOne(@Param('id', new ParseUUIDPipe()) id: string) {
    return this.jobsService.getJob(id);
  }

  @Post(':id/replay')
  @HttpCode(HttpStatus.OK)
  async replay(
    @Param('id', new ParseUUIDPipe()) id: string,
    @Body() dto: ReplayJobDto,
  ) {
    const job = await this.jobsService.replayJob(id, dto);
    return { job };
  }
}
