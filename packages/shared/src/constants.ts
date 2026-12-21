export const DANFO_EXCHANGE = 'danfo.jobs';

export const DEFAULT_QUEUE = 'default';

export const PRIORITY_BANDS = ['critical', 'default', 'low'] as const;
export type PriorityBand = (typeof PRIORITY_BANDS)[number];

export const DEFAULT_PRIORITY_WEIGHTS: Record<PriorityBand, number> = {
  critical: 6,
  default: 3,
  low: 1,
};

export const JOB_STATES = [
  'scheduled',
  'queued',
  'active',
  'completed',
  'dead',
] as const;
export type JobState = (typeof JOB_STATES)[number];

export const ATTEMPT_STATUSES = ['running', 'completed', 'failed'] as const;
export type AttemptStatus = (typeof ATTEMPT_STATUSES)[number];

export function rabbitQueueName(
  queue: string = DEFAULT_QUEUE,
  priority: PriorityBand = 'default',
): string {
  return `danfo.queue.${queue}.${priority}`;
}
