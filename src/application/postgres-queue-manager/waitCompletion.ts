import type { JobId } from '../../domain/types/job';

const LIVE_UNFINISHED_STATES = new Set([
  'waiting',
  'prioritized',
  'delayed',
  'waiting-children',
  'active',
]);

export interface PostgresCompletionWaitStore {
  getCompletionAsync(jobId: JobId): Promise<{ found: boolean; result: unknown }>;
  getJobState(jobId: JobId): Promise<string>;
}

export type PostgresCompletionWaitRegistrar = (
  jobId: JobId,
  timeoutMs: number,
  signal: AbortSignal
) => Promise<boolean>;

/**
 * Wait for a PostgreSQL job's completion while honoring `signal` and ignoring delayed
 * completion events from an earlier completed generation while a retried/reused
 * generation is still live. Synchronous registration preserves base timeout validation.
 */
export function waitForPostgresJobCompletion(
  store: PostgresCompletionWaitStore,
  register: PostgresCompletionWaitRegistrar,
  jobId: JobId,
  timeoutMs: number,
  signal?: AbortSignal
): Promise<boolean> {
  const controller = new AbortController();
  const waitSignal = signal ? AbortSignal.any([controller.signal, signal]) : controller.signal;
  const initialWait = register(jobId, timeoutMs, waitSignal);
  return completeWaitLoop(
    store,
    register,
    jobId,
    timeoutMs,
    waitSignal,
    controller,
    initialWait,
    signal
  );
}

async function completeWaitLoop(
  store: PostgresCompletionWaitStore,
  register: PostgresCompletionWaitRegistrar,
  jobId: JobId,
  timeoutMs: number,
  waitSignal: AbortSignal,
  controller: AbortController,
  initialWait: Promise<boolean>,
  signal?: AbortSignal
): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  let waiting = initialWait;
  try {
    while (true) {
      if (signal?.aborted) return false;
      if ((await store.getCompletionAsync(jobId)).found) return !signal?.aborted;
      const woken = await waiting;
      if (!woken || signal?.aborted) return false;
      if ((await store.getCompletionAsync(jobId)).found) return !signal?.aborted;
      const state = await store.getJobState(jobId);
      if (signal?.aborted) return false;
      if (!LIVE_UNFINISHED_STATES.has(state)) return true;
      const remaining = deadline - Date.now();
      if (remaining <= 0) return false;
      waiting = register(jobId, remaining, waitSignal);
    }
  } finally {
    controller.abort();
  }
}
