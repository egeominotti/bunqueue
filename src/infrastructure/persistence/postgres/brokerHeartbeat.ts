import type { SQL } from 'bun';
import { storageLog } from '../../../shared/logger';
import { safeTimeout, type SafeTimer } from '../../../shared/timers';
import {
  heartbeatPostgresBroker,
  PostgresBrokerSessionFencedError,
  reclaimPurgedPostgresBrokerSession,
} from './brokerSessions';
import { createPostgresConnection, isUnsupportedStartupParameterError } from './connection';
import type { PostgresContext } from './context';
import { postgresBrokerHeartbeatMs, postgresRetryDelayMs } from './maintenanceSchedule';
import {
  POSTGRES_DEFAULT_HEALTH_STALL_MS,
  postgresHealthStallMs,
  type PostgresStorageHealthTracker,
} from './storageHealth';
import type { ResolvedPostgresStorageConfig } from './types';

class PostgresBrokerHeartbeatTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`PostgreSQL broker heartbeat timed out after ${timeoutMs}ms`);
    this.name = 'PostgresBrokerHeartbeatTimeoutError';
  }
}

/** Client-side bound for one broker heartbeat attempt so half-open sockets cannot starve staleMs. */
export function postgresBrokerHeartbeatTimeoutMs(
  config: Pick<ResolvedPostgresStorageConfig, 'leaseDurationMs' | 'statementTimeoutMs'>
): number {
  const stallMs = postgresHealthStallMs(config);
  const heartbeatMs = Number.isFinite(config.leaseDurationMs)
    ? postgresBrokerHeartbeatMs(config)
    : POSTGRES_DEFAULT_HEALTH_STALL_MS;
  return Math.min(heartbeatMs, stallMs);
}

export interface PostgresBrokerHeartbeatDeps {
  readonly context: PostgresContext;
  readonly healthTracker: PostgresStorageHealthTracker;
  readonly isClosing: () => boolean;
  readonly isDraining: () => boolean;
  readonly onPermanentlyFenced: () => void;
  readonly scheduleRetry: () => void;
  readonly createProbe?: (timeoutMs: number) => SQL;
}

/**
 * Manages periodic PostgreSQL broker heartbeats with client-side blackhole timeouts,
 * fresh single-connection probe fallback on wedged sockets, and idempotent atomic
 * recovery when a partition-purged broker row has no active takeover owner.
 */
export class PostgresBrokerHeartbeatController {
  private retryTimer: SafeTimer | null = null;
  private useFreshProbe = false;
  private activeProbe: SQL | null = null;
  private cancelActive: (() => void) | null = null;
  private pendingReclaimSessionId: string | null = null;
  private readonly ambiguousReclaimSessionIds = new Set<string>();
  private stopped = false;
  private fencedError: PostgresBrokerSessionFencedError | null = null;

  constructor(private readonly deps: PostgresBrokerHeartbeatDeps) {}

  isFenced(): boolean {
    return this.fencedError !== null;
  }

  isStopped(): boolean {
    return this.stopped;
  }

  /** Ambiguous reclaim session tokens minted by this broker that may need shutdown cleanup. */
  pendingReclaimSessionIds(): readonly string[] {
    return [...this.ambiguousReclaimSessionIds];
  }

  stop(): void {
    this.stopped = true;
    this.retryTimer?.clear();
    this.retryTimer = null;
    this.useFreshProbe = false;
    this.pendingReclaimSessionId = null;
    const cancel = this.cancelActive;
    this.cancelActive = null;
    cancel?.();
    const probe = this.activeProbe;
    this.activeProbe = null;
    if (probe) void probe.close({ timeout: 0 }).catch(() => undefined);
  }

  async run(): Promise<void> {
    if (this.fencedError) throw this.fencedError;
    const { context, healthTracker, isClosing, onPermanentlyFenced, scheduleRetry } = this.deps;
    if (this.stopped || isClosing()) return;
    healthTracker.beginFlight('maintenance:heartbeat', 'PostgreSQL broker heartbeat');
    const timeoutMs = postgresBrokerHeartbeatTimeoutMs(context.config);

    try {
      const outcome = this.useFreshProbe
        ? await this.runWithFreshProbe(timeoutMs)
        : await this.runBounded(context.sql, timeoutMs);
      if (outcome === 'stopped' || this.stopped) return;
      this.useFreshProbe = false;
      this.pendingReclaimSessionId = null;
      this.ambiguousReclaimSessionIds.clear();
      this.retryTimer?.clear();
      this.retryTimer = null;
    } catch (error) {
      if (error instanceof PostgresBrokerSessionFencedError) {
        this.fencedError = error;
        this.stopped = true;
        this.pendingReclaimSessionId = null;
        onPermanentlyFenced();
        throw error;
      }
      if (this.stopped || isClosing()) return;
      if (error instanceof PostgresBrokerHeartbeatTimeoutError) {
        this.useFreshProbe = true;
      }
      if (!this.retryTimer) {
        this.retryTimer = safeTimeout(() => {
          this.retryTimer = null;
          if (!this.stopped && !isClosing()) scheduleRetry();
        }, postgresRetryDelayMs(context.config));
      }
      throw error;
    } finally {
      healthTracker.endFlight('maintenance:heartbeat');
    }
  }

  private async runWithFreshProbe(timeoutMs: number): Promise<'completed' | 'stopped'> {
    const { context, createProbe } = this.deps;
    const probe = createProbe
      ? createProbe(timeoutMs)
      : createPostgresConnection(context.config, {
          includeSessionTimeouts: !context.poolerFallback,
          max: 1,
          connectionTimeout: Math.max(1, Math.min(5, Math.ceil(timeoutMs / 1000))),
        });
    this.activeProbe = probe;
    try {
      return await this.runBounded(probe, timeoutMs);
    } catch (error) {
      if (!context.poolerFallback && isUnsupportedStartupParameterError(error)) {
        context.poolerFallback = true;
      }
      throw error;
    } finally {
      if (this.activeProbe === probe) this.activeProbe = null;
      await probe.close({ timeout: 0 }).catch(() => undefined);
    }
  }

  private async runBounded(sql: SQL, timeoutMs: number): Promise<'completed' | 'stopped'> {
    const abortController = new AbortController();
    const attempt = this.executeHeartbeatOrReclaim(sql, abortController.signal);
    let resolveStop!: (outcome: 'stopped') => void;
    let rejectTimeout!: (error: Error) => void;
    const control = new Promise<'stopped'>((resolve, reject) => {
      resolveStop = resolve;
      rejectTimeout = reject;
    });
    const cancelForStop = (): void => {
      abortController.abort();
      void attempt.catch(() => undefined);
      resolveStop('stopped');
    };
    const abortForTimeout = (): void => {
      abortController.abort();
      // Suppress late rejections once the timed-out attempt settles in the background.
      void attempt.catch(() => undefined);
      rejectTimeout(new PostgresBrokerHeartbeatTimeoutError(timeoutMs));
    };
    this.cancelActive = cancelForStop;
    const timer = safeTimeout(abortForTimeout, timeoutMs);
    try {
      return await Promise.race([attempt.then(() => 'completed' as const), control]);
    } finally {
      if (this.cancelActive === cancelForStop) this.cancelActive = null;
      timer.clear();
    }
  }

  private async executeHeartbeatOrReclaim(sql: SQL, signal: AbortSignal): Promise<void> {
    const { context, isClosing, isDraining } = this.deps;
    try {
      await heartbeatPostgresBroker(context, sql);
    } catch (error) {
      if (signal.aborted || this.stopped) return;
      if (!(error instanceof PostgresBrokerSessionFencedError)) throw error;
      const canReclaim = () => !signal.aborted && !this.stopped && !isClosing() && !isDraining();
      if (!canReclaim()) throw error;
      const previousSessionId = context.config.brokerSessionId;
      // Reuse the same reclaim token across ambiguous timeout retries so a committed-but-unacked
      // reclaim is recognized as our own session instead of a foreign takeover.
      const nextSessionId = (this.pendingReclaimSessionId ??= Bun.randomUUIDv7());
      this.ambiguousReclaimSessionIds.add(nextSessionId);
      const activeSessionId = await reclaimPurgedPostgresBrokerSession(context, {
        sql,
        canReclaim,
        signal,
        nextSessionId,
      });
      if (signal.aborted || this.stopped) return;
      if (activeSessionId !== previousSessionId) {
        storageLog.warn('Recovered purged PostgreSQL broker session', {
          namespace: context.config.namespace,
          brokerId: context.config.brokerId,
          previousSessionId,
          brokerSessionId: activeSessionId,
        });
      }
    }
  }
}
