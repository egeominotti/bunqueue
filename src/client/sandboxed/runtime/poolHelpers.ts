import type { Job as DomainJob } from '../../../domain/types/job';
import { safeTimeout, type SafeTimer } from '../../../shared/timers';
import { releasePoolLeases, type PoolRelease } from '../../worker/poolLease';
import { QUIET_PULL } from '../../worker/pullFailureLog';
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
    dispatch: (
      slot: WorkerProcess,
      job: J,
      token: string | null,
      poolRelease: PoolRelease | null
    ) => void;
    leases?: PoolRelease[] | null;
  }
): Promise<void> {
  const excess: Array<{ job: J; token: string | null }> = [];
  for (const item of pulled) {
    const slot = deps.findIdle();
    if (!slot || !deps.canDispatch()) {
      excess.push(item);
      continue;
    }
    const lease = deps.leases ? (deps.leases.pop() ?? null) : null;
    if (deps.leases && !lease) {
      excess.push(item);
      continue;
    }
    deps.dispatch(slot, item.job, item.token, lease);
  }
  if (deps.leases) releasePoolLeases(deps.leases);
  if (excess.length > 0 && !deps.isForceStopping()) {
    await Promise.allSettled(excess.map(({ job, token }) => deps.release(job.id, token)));
  }
}

export interface SandboxedPullStep {
  stage: 'spawn' | 'pull';
  job: DomainJob | null;
  token: string | null;
}

export interface SandboxedPullPassDeps {
  readonly hasPool: boolean;
  readonly pollInterval: number;
  readonly isRunning: () => boolean;
  readonly canDispatch: () => boolean;
  readonly isForceStopping: () => boolean;
  readonly resetErrors: () => void;
  readonly pullSingle: (timeout: number) => Promise<{
    result: { job: DomainJob | null; token: string | null } | typeof QUIET_PULL;
    interrupted: boolean;
  }>;
  readonly pullBatch: (
    count: number,
    timeout: number
  ) => Promise<{
    result: Array<{ job: DomainJob; token: string | null }> | typeof QUIET_PULL;
    interrupted: boolean;
  }>;
  readonly afterEmptyPull: () => boolean;
  readonly waitPull: (ms: number) => Promise<void>;
  readonly release: (id: DomainJob['id'], token: string | null) => Promise<void>;
  readonly findIdle: () => WorkerProcess | undefined;
  readonly threadForJob: (preferred: WorkerProcess) => Promise<WorkerProcess | null>;
  readonly dispatch: (
    slot: WorkerProcess,
    job: DomainJob,
    token: string | null,
    poolRelease: PoolRelease | null
  ) => void;
}

/** Execute one single or batch SandboxedWorker pull pass with guaranteed lease cleanup. */
export async function executeSandboxedPullPass(
  opts: {
    step: SandboxedPullStep;
    preferredIdle: WorkerProcess;
    useBatch: boolean;
    count: number;
    leases: PoolRelease[] | null;
  },
  deps: SandboxedPullPassDeps
): Promise<boolean> {
  const { step, preferredIdle, useBatch, count, leases } = opts;
  const pullTimeout = deps.hasPool ? 0 : 1000;
  try {
    step.stage = 'pull';
    if (useBatch) {
      const { result: pulled, interrupted } = await deps.pullBatch(count, pullTimeout);
      deps.resetErrors();
      if (pulled === QUIET_PULL || !Array.isArray(pulled)) {
        if (leases) releasePoolLeases(leases);
        if (!deps.isRunning() || deps.afterEmptyPull()) return true;
        await deps.waitPull(deps.pollInterval);
        return false;
      }
      if (pulled.length === 0) {
        if (leases) releasePoolLeases(leases);
        if (interrupted) return !deps.isRunning();
        if (!deps.isRunning() || deps.afterEmptyPull()) return true;
        if (deps.hasPool) await deps.waitPull(deps.pollInterval);
        return !deps.isRunning();
      }
      await dispatchPulledBatch(pulled, {
        findIdle: deps.findIdle,
        canDispatch: deps.canDispatch,
        isForceStopping: deps.isForceStopping,
        release: deps.release,
        dispatch: deps.dispatch,
        leases,
      });
      return !deps.isRunning();
    }

    const { result: pulled, interrupted } = await deps.pullSingle(pullTimeout);
    deps.resetErrors();
    if (pulled === QUIET_PULL) {
      if (leases) releasePoolLeases(leases);
      if (!deps.isRunning() || deps.afterEmptyPull()) return true;
      await deps.waitPull(deps.pollInterval);
      return false;
    }
    const { job, token } = pulled;
    if (!job) {
      if (leases) releasePoolLeases(leases);
      if (interrupted) return !deps.isRunning();
      if (!deps.isRunning() || deps.afterEmptyPull()) return true;
      if (deps.hasPool) await deps.waitPull(deps.pollInterval);
      return !deps.isRunning();
    }
    if (!deps.canDispatch()) {
      await deps.release(job.id, token);
      return !deps.isRunning();
    }
    step.stage = 'spawn';
    step.job = job;
    step.token = token;
    const thread = await deps.threadForJob(preferredIdle);
    step.job = null;
    if (!thread || !deps.canDispatch()) {
      await deps.release(job.id, token);
      return !deps.isRunning();
    }
    deps.dispatch(thread, job, token, leases ? (leases.pop() ?? null) : null);
    return false;
  } finally {
    if (leases) releasePoolLeases(leases);
  }
}

export interface PullLoopController {
  wait(ms: number, isBackoff?: boolean): Promise<void>;
  wake(cancelBackoff?: boolean, interruptPull?: boolean): void;
  runPull<R>(
    parent: AbortSignal | undefined,
    run: (signal: AbortSignal) => Promise<R>
  ): Promise<{ result: R; interrupted: boolean }>;
}

/** Cancellable wait timer + linked pull-abort coordinator for SandboxedPool. */
export function createPullLoopController(): PullLoopController {
  let pending: { timer: SafeTimer; resume: () => void; isBackoff: boolean } | null = null;
  let activePullAbort: AbortController | null = null;
  return {
    wait(ms: number, isBackoff = false): Promise<void> {
      return new Promise((resolve) => {
        const resume = (): void => {
          pending = null;
          resolve();
        };
        pending = { timer: safeTimeout(resume, ms), resume, isBackoff };
      });
    },
    wake(cancelBackoff = true, interruptPull = false): void {
      if (interruptPull) activePullAbort?.abort();
      const wait = pending;
      if (!wait || (wait.isBackoff && !cancelBackoff)) return;
      wait.timer.clear();
      wait.resume();
    },
    async runPull<R>(
      parent: AbortSignal | undefined,
      run: (signal: AbortSignal) => Promise<R>
    ): Promise<{ result: R; interrupted: boolean }> {
      const controller = new AbortController();
      const onParentAbort = () => controller.abort();
      if (parent?.aborted) controller.abort();
      else parent?.addEventListener('abort', onParentAbort, { once: true });
      activePullAbort = controller;
      try {
        const result = await run(controller.signal);
        return { result, interrupted: controller.signal.aborted && !parent?.aborted };
      } finally {
        parent?.removeEventListener('abort', onParentAbort);
        if (activePullAbort === controller) activePullAbort = null;
      }
    },
  };
}
