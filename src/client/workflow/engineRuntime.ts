/**
 * Engine operational runtime helpers: periodic retention scheduler and health probes.
 *
 * Extracted from `engine.ts` so the public Engine facade stays well under 300 lines.
 */

import { clock, type TimerHandle } from './clock';
import type { WorkflowStoreBackend } from './storeBackend';
import type {
  ExecutionState,
  WorkflowEngineHealth,
  WorkflowRetentionOptions,
  WorkflowSweeperHealth,
} from './types';

export interface ResolvedRetentionOptions {
  readonly intervalMs: number;
  readonly maxAgeMs: number;
  readonly mode: 'cleanup' | 'archive';
  readonly states: ExecutionState[];
}

export function resolveRetentionOptions(opts: WorkflowRetentionOptions): ResolvedRetentionOptions {
  if (
    !Number.isSafeInteger(opts.intervalMs) ||
    opts.intervalMs < 50 ||
    opts.intervalMs > 86_400_000
  ) {
    throw new RangeError(
      'EngineOptions.retention.intervalMs must be an integer between 50 and 86400000'
    );
  }
  if (!Number.isFinite(opts.maxAgeMs) || opts.maxAgeMs < 0) {
    throw new RangeError('EngineOptions.retention.maxAgeMs must be a finite number >= 0');
  }
  const mode = opts.mode ?? 'cleanup';
  if (mode !== 'cleanup' && mode !== 'archive') {
    throw new RangeError('EngineOptions.retention.mode must be "cleanup" or "archive"');
  }
  const states: ExecutionState[] = opts.states ?? ['completed', 'failed', 'cancelled'];
  return { intervalMs: opts.intervalMs, maxAgeMs: opts.maxAgeMs, mode, states };
}

export class WorkflowRetentionScheduler {
  private timer: TimerHandle | null = null;
  private started = false;
  private stopped = false;
  private inFlightPromise: Promise<void> | null = null;

  constructor(
    private readonly store: WorkflowStoreBackend,
    private readonly config: ResolvedRetentionOptions,
    private readonly isActive: () => boolean
  ) {}

  start(): void {
    if (this.started || this.stopped) return;
    this.started = true;
    this.scheduleNext();
  }

  stop(): void {
    this.stopped = true;
    if (this.timer) {
      clock().clearTimeout(this.timer);
      this.timer = null;
    }
  }

  async drain(): Promise<void> {
    await this.inFlightPromise;
  }

  private scheduleNext(): void {
    if (this.stopped || !this.isActive()) return;
    this.timer = clock().setTimeout(() => {
      this.timer = null;
      void this.tick();
    }, this.config.intervalMs);
    this.timer.unref?.();
  }

  private tick(): Promise<void> {
    if (this.stopped || this.inFlightPromise || !this.isActive()) return Promise.resolve();
    const run = this.runTick().finally(() => {
      if (this.inFlightPromise === run) this.inFlightPromise = null;
      this.scheduleNext();
    });
    this.inFlightPromise = run;
    return run;
  }

  private async runTick(): Promise<void> {
    try {
      if (this.config.mode === 'archive') {
        await this.store.archive(this.config.maxAgeMs, this.config.states);
      } else {
        await this.store.cleanup(this.config.maxAgeMs, this.config.states);
      }
    } catch {
      // Transient storage failures retry on the next scheduled maintenance tick.
    }
  }
}

export const DISABLED_SWEEPER_HEALTH: WorkflowSweeperHealth = {
  enabled: false,
  lastRunAt: null,
  lastError: null,
  processedCount: 0,
};

export interface HealthProbeInput {
  backend: 'sqlite' | 'postgres';
  store: WorkflowStoreBackend;
  ready: boolean;
  closed: boolean;
  workerRunning: boolean;
  registeredWorkflows: string[];
  inFlightNodes: number;
  activeTimers: number;
  waitSweeper: WorkflowSweeperHealth;
  recoverySweeper: WorkflowSweeperHealth;
}

export async function buildEngineHealth(input: HealthProbeInput): Promise<WorkflowEngineHealth> {
  let storageOk = false;
  let storageError: string | null = null;
  if (!input.closed) {
    try {
      await input.store.ping();
      storageOk = true;
    } catch (err) {
      storageError = err instanceof Error ? err.message : String(err);
    }
  } else {
    storageError = 'Engine is closed';
  }
  return {
    healthy: !input.closed && input.ready && input.workerRunning && storageOk,
    backend: input.backend,
    ready: input.ready,
    closed: input.closed,
    workerRunning: input.workerRunning,
    registeredWorkflows: input.registeredWorkflows,
    inFlightNodes: input.inFlightNodes,
    activeTimers: input.activeTimers,
    storageOk,
    storageError,
    waitSweeper: input.waitSweeper,
    recoverySweeper: input.recoverySweeper,
  };
}
