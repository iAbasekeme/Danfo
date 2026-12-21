import {
  IsIn,
  IsNotEmpty,
  IsObject,
  IsOptional,
  IsString,
  MaxLength,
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
  @MaxLength(255)
  idempotencyKey?: string;
}
