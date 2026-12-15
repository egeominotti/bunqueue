import type { CronJob, CronJobInput } from '../../../domain/types/cron';
import { expandCronShortcut, getNextCronRun, getNextIntervalRun } from '../cronParser';

/** True when a cron's `endDate` window has passed or its `nextRun` exceeds `endDate`. */
export function isPastEndDate(cron: CronJob, now: number): boolean {
  return cron.endDate != null && (now > cron.endDate || cron.nextRun > cron.endDate);
}

/** Compute the first scheduled run bounded by `[startDate, endDate]`, or `0` when exhausted. */
export function computeBoundedInitialNextRun(
  input: CronJobInput,
  now: number,
  existing: boolean
): number {
  if (input.endDate != null && now > input.endDate) return 0;
  if (input.startDate != null && input.endDate != null && input.startDate > input.endDate) return 0;
  const futureStart = input.startDate != null && input.startDate > now ? input.startDate : null;
  let candidate: number;
  if (input.immediately && !existing) {
    candidate = futureStart ?? now;
  } else if (input.schedule) {
    const from = futureStart !== null ? futureStart - 1 : now;
    candidate = getNextCronRun(expandCronShortcut(input.schedule), from, input.timezone);
  } else {
    candidate =
      futureStart !== null ? futureStart : getNextIntervalRun(input.repeatEvery as number, now);
  }
  if (!Number.isFinite(candidate) || candidate <= 0) return 0;
  if (input.endDate != null && candidate > input.endDate) return 0;
  return candidate;
}

/** Compute the next scheduled run after firing, bounded by `[startDate, endDate]`, or `0`. */
export function computeBoundedNextRun(
  cron: CronJob,
  executionTime: number,
  scheduledRun: number
): number {
  const start = cron.startDate ?? null;
  const end = cron.endDate ?? null;
  let next: number;
  if (cron.schedule) {
    const from = start !== null && executionTime < start ? start - 1 : executionTime;
    next = getNextCronRun(expandCronShortcut(cron.schedule), from, cron.timezone ?? undefined);
  } else if (cron.repeatEvery) {
    next = getNextIntervalRun(cron.repeatEvery, scheduledRun);
    if (start !== null && next < start) next = start;
  } else {
    next = start !== null && executionTime < start ? start : executionTime;
  }
  if (!Number.isFinite(next) || next <= 0) return 0;
  if (end !== null && next > end) return 0;
  return next;
}
