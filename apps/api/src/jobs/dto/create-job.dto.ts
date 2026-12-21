import {
  IsDateString,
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

export class CreateJobDto {
  @IsOptional()
  @IsString()
  @IsNotEmpty()
  @MaxLength(100)
  queue?: string;

  @IsString()
  @IsNotEmpty()
  @MaxLength(200)
  name!: string;

  @IsObject()
  payload!: Record<string, unknown>;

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
  @IsString()
  @IsNotEmpty()
  @MaxLength(255)
  idempotencyKey?: string;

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
  @IsInt()
  @Min(0)
  delayMs?: number;

  @IsOptional()
  @IsDateString()
  runAt?: string;
}

export class ReplayJobDto {
  @IsOptional()
  @IsInt()
  @Min(1)
  @Max(20)
  additionalAttempts?: number;
}
