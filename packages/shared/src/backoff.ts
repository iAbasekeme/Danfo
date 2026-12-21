export const MAX_BACKOFF_MS = 5 * 60 * 1000; // 5 minutes

/**
 * Computes exponential backoff with full-ish jitter (±20%) for a given attempt number (1-indexed).
 * attempt 1 -> ~baseMs
 * attempt 2 -> ~baseMs * 2
 * attempt 3 -> ~baseMs * 4
 */
export function computeBackoffMs(
  attempt: number,
  baseMs: number = 1000,
  maxMs: number = MAX_BACKOFF_MS,
): number {
  const exp = Math.min(maxMs, baseMs * Math.pow(2, Math.max(0, attempt - 1)));
  const jitterFactor = 0.8 + Math.random() * 0.4; // [0.8, 1.2]
  return Math.max(50, Math.round(exp * jitterFactor));
}
