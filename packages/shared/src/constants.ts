export const DANFO_EXCHANGE = 'danfo.jobs';

export const DEFAULT_QUEUE = 'default';

export const PRIORITY_BANDS = ['critical', 'default', 'low'] as const;
export type PriorityBand = (typeof PRIORITY_BANDS)[number];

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

export function rabbitQueueName(queue: string = DEFAULT_QUEUE): string {
  return `danfo.queue.${queue}`;
}
