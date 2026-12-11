import { safeTimeout } from '../../../shared/timers';
import type { SandboxThread, WorkerProcess } from '../types';

/** Create a freshly spawned WorkerProcess slot carrying forward restart counters. */
export function createWorkerSlotRecord(
  worker: SandboxThread,
  prev: WorkerProcess | undefined
): WorkerProcess {
  return {
    worker,
    busy: false,
    currentJob: null,
    currentToken: null,
    restarts: prev?.restarts ?? 0,
    consecutiveCrashes: prev?.consecutiveCrashes ?? 0,
    timeoutId: null,
    lastIdleAt: Date.now(),
    terminated: false,
    crashed: false,
    retired: false,
    loading: true,
  };
}

/** Running and still loading its processor: posts `ready` (or dies) next. */
export function isSlotLoading(worker: WorkerProcess): boolean {
  return worker.loading === true && !worker.terminated && !worker.excess;
}

/** Running, loaded and without a job: the only slot a job may be posted to. */
export function isSlotIdle(worker: WorkerProcess): boolean {
  return !worker.busy && !worker.terminated && !worker.excess && worker.loading !== true;
}

/** A recycled slot that may be respawned: never retired, excess, or still settling. */
export function findRecyclableSlot(workers: WorkerProcess[]): WorkerProcess | undefined {
  return workers.find((w) => w.terminated && !w.retired && !w.excess && !w.busy);
}

/** Terminate spare idle threads/processes after `idleRecycleMs` while keeping at least one warm. */
export function recycleSpareIdleSlots(workers: WorkerProcess[], idleRecycleMs: number): void {
  if (idleRecycleMs <= 0) return;
  const now = Date.now();
  let aliveIdleCount = 0;
  for (const w of workers) if (isSlotIdle(w)) aliveIdleCount++;
  for (const w of workers) {
    if (!isSlotIdle(w)) continue;
    if (aliveIdleCount <= 1) break;
    if (w.lastIdleAt > 0 && now - w.lastIdleAt >= idleRecycleMs) {
      w.worker.terminate();
      w.terminated = true;
      aliveIdleCount--;
    }
  }
}

/** Await pending thread/process terminations bounded by `timeoutMs` before unlinking wrapper. */
export async function awaitSlotTerminations(
  terminations: Promise<unknown>[],
  timeoutMs: number
): Promise<void> {
  if (terminations.length === 0) return;
  let clearDeadline: () => void = () => undefined;
  const deadline = new Promise<void>((resolve) => {
    const timer = safeTimeout(resolve, timeoutMs);
    clearDeadline = () => timer.clear();
  });
  try {
    await Promise.race([Promise.allSettled(terminations), deadline]);
  } finally {
    clearDeadline();
  }
}

/** Dispatch pulled batch items to idle slots, releasing any excess in parallel unless force-stopping. */
export async function dispatchPulledBatch<
  J extends { id: import('../../../domain/types/job').JobId; weight?: number },
>(
  pulled: Array<{ job: J; token: string | null }>,
  deps: {
    findIdle: () => WorkerProcess | undefined;
    canDispatch: () => boolean;
    isForceStopping: () => boolean;
    release: (id: J['id'], token: string | null) => Promise<void>;
    dispatch: (slot: WorkerProcess, job: J, token: string | null) => void;
  }
): Promise<void> {
  const excess: Array<{ job: J; token: string | null }> = [];
  for (const item of pulled) {
    const slot = deps.findIdle();
    if (!slot || !deps.canDispatch()) {
      excess.push(item);
      continue;
    }
    deps.dispatch(slot, item.job, item.token);
  }
  if (excess.length > 0 && !deps.isForceStopping()) {
    await Promise.allSettled(excess.map(({ job, token }) => deps.release(job.id, token)));
  }
}
