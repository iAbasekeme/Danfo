import {
  IsBoolean,
  IsIn,
  IsInt,
  IsNotEmpty,
  IsObject,
  IsOptional,
  IsString,
  Max,
  MaxLength,
  Min,
} from 'class-validator';
import { PRIORITY_BANDS, type PriorityBand } from '@danfo/shared';

export class CreateScheduleDto {
  @IsString()
  @IsNotEmpty()
  @MaxLength(200)
  name!: string;

  @IsOptional()
  @IsString()
  @IsNotEmpty()
  @MaxLength(100)
  queue?: string;

  @IsString()
  @IsNotEmpty()
  @MaxLength(200)
  jobName!: string;

  @IsObject()
  payload!: Record<string, unknown>;

  @IsString()
  @IsNotEmpty()
  @MaxLength(100)
  cronExpr!: string;

  @IsOptional()
  @IsString()
  @IsNotEmpty()
  @MaxLength(100)
  timezone?: string;

  @IsOptional()
  @IsIn(PRIORITY_BANDS)
  priority?: PriorityBand;

  @IsOptional()
  @IsString()
  @IsNotEmpty()
  @MaxLength(120)
  tenantId?: string;

  @IsOptional()
  @IsString()
  @IsNotEmpty()
  @MaxLength(160)
  concurrencyKey?: string;

  @IsOptional()
  @IsInt()
  @Min(1)
  @Max(10_000)
  concurrencyLimit?: number;

  @IsOptional()
  @IsInt()
  @Min(1)
  @Max(20)
  maxAttempts?: number;

  @IsOptional()
  @IsInt()
  @Min(50)
  @Max(300_000)
  backoffBaseMs?: number;

  @IsOptional()
  @IsInt()
  @Min(500)
  @Max(3_600_000)
  leaseDurationMs?: number;

  @IsOptional()
  @IsBoolean()
  enabled?: boolean;
}

export class UpdateScheduleDto {
  @IsOptional()
  @IsString()
  @IsNotEmpty()
  @MaxLength(100)
  cronExpr?: string;

  @IsOptional()
  @IsString()
  @IsNotEmpty()
  @MaxLength(100)
  timezone?: string;

  @IsOptional()
  @IsObject()
  payload?: Record<string, unknown>;

  @IsOptional()
  @IsBoolean()
  enabled?: boolean;
}
