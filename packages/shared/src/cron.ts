import cronParser from 'cron-parser';

/**
 * Validates a 5-field or 6-field (with seconds) cron expression and computes
 * the next execution time after `fromDate` in the given IANA timezone.
 */
export function computeNextCronRun(
  cronExpr: string,
  timezone: string = 'UTC',
  fromDate: Date = new Date(),
): Date {
  const interval = cronParser.parseExpression(cronExpr, {
    currentDate: fromDate,
    tz: timezone,
  });
  return interval.next().toDate();
}

export function isValidCronExpression(
  cronExpr: string,
  timezone: string = 'UTC',
): boolean {
  try {
    computeNextCronRun(cronExpr, timezone);
    return true;
  } catch {
    return false;
  }
}
