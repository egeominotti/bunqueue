/**
 * Cross-pod execution and compensation leases for PostgreSQL workflows.
 *
 * Prevents two Kubernetes pods from executing the same workflow node or running
 * the same saga compensation concurrently, fences stale writes after a lease
 * takeover with `WorkflowLeaseLostError`, and renews active leases automatically.
 */

import type { SQL } from 'bun';
import { isLive } from './admission';
import { clock, type TimerHandle } from './clock';
import {
  decodePostgresExecution,
  pgInt,
  pgRequiredInt,
  type PostgresExecutionRow,
} from './postgresCodec';
import { runWorkflowPgTx, type ResolvedWorkflowPostgresOptions } from './postgresConfig';
import {
  clearLeaseToken,
  createPostgresNodeLease,
  readLeaseUntil,
  renewLeaseToken,
  updateExecutionFenced,
} from './postgresLeaseSql';
import type { NodeClaimOutcome, StoreCompensationClaim } from './storeBackend';
import type { Execution, ExecutionState } from './types';

interface LocalActiveClaim {
  readonly settled: Promise<void>;
  readonly finish: () => void;
}

type CompensationTxOutcome =
  | { readonly kind: 'acquired' }
  | { readonly kind: 'busy' }
  | { readonly kind: 'not-compensatable'; readonly state: ExecutionState };

export class PostgresLeaseCoordinator {
  private readonly timers = new Set<TimerHandle>();
  private readonly pendingWaiters = new Set<() => void>();
  private readonly localCompensations = new Map<string, LocalActiveClaim>();
  private closed = false;

  constructor(
    private readonly sql: SQL,
    private readonly config: ResolvedWorkflowPostgresOptions
  ) {}

  stopAll(): void {
    this.closed = true;
    for (const timer of this.timers) clock().clearTimeout(timer);
    this.timers.clear();
    for (const wake of this.pendingWaiters) wake();
    this.pendingWaiters.clear();
    for (const claim of this.localCompensations.values()) claim.finish();
    this.localCompensations.clear();
  }

  async acquireNodeClaim(executionId: string, nodeIndex: number): Promise<NodeClaimOutcome> {
    const token = crypto.randomUUID();

    const claimed = await runWorkflowPgTx(this.sql, async (tx) => {
      const [row] = await tx<PostgresExecutionRow[]>`
        SELECT *
        FROM bunqueue_workflow_executions
        WHERE namespace = ${this.config.namespace} AND id = ${executionId}
        FOR UPDATE
      `;
      if (!row) return { kind: 'reject' as const, reason: 'missing' as const };
      if (!isLive(row.state)) return { kind: 'reject' as const, reason: 'not-live' as const };
      if (pgRequiredInt(row.current_node_index) !== nodeIndex) {
        return { kind: 'reject' as const, reason: 'stale-cursor' as const };
      }
      // Compute timestamps AFTER acquiring FOR UPDATE so lock wait or retry backoff
      // never compares against a stale clock or stamps a pre-shortened lease.
      const now = clock().now();
      const currentUntil = pgInt(row.lease_until);
      if (currentUntil !== null && currentUntil > now) {
        return {
          kind: 'reject' as const,
          reason:
            row.lease_kind === 'compensation'
              ? ('not-live' as const)
              : ('already-in-flight' as const),
        };
      }
      const leaseUntil = now + this.config.leaseDurationMs;

      const [updated] = await tx<PostgresExecutionRow[]>`
        UPDATE bunqueue_workflow_executions
        SET lease_kind = 'node',
            lease_owner = ${this.config.ownerId},
            lease_token = ${token},
            lease_node_index = ${nodeIndex},
            lease_until = ${leaseUntil}
        WHERE namespace = ${this.config.namespace} AND id = ${executionId}
        RETURNING *
      `;
      return { kind: 'acquired' as const, exec: decodePostgresExecution(updated) };
    });

    if (claimed.kind === 'reject') return claimed;
    return {
      kind: 'acquired',
      exec: claimed.exec,
      lease: createPostgresNodeLease({
        sql: this.sql,
        namespace: this.config.namespace,
        executionId,
        token,
        startRenewal: (isReleased) => this.startRenewal(executionId, token, isReleased),
        releaseToken: () => this.releaseToken(executionId, token),
      }),
    };
  }

  async acquireCompensationClaim(executionId: string): Promise<StoreCompensationClaim> {
    const existingLocal = this.localCompensations.get(executionId);
    if (existingLocal) {
      return { kind: 'claim-lost', sameOwner: true, settled: existingLocal.settled };
    }

    let finishLocal: () => void = () => undefined;
    const settledLocal = new Promise<void>((resolve) => {
      finishLocal = resolve;
    });
    const localClaim: LocalActiveClaim = { settled: settledLocal, finish: finishLocal };
    this.localCompensations.set(executionId, localClaim);
    const releaseLocal = (): void => {
      if (this.localCompensations.get(executionId) === localClaim) {
        this.localCompensations.delete(executionId);
      }
      localClaim.finish();
    };

    const token = crypto.randomUUID();

    let outcome: CompensationTxOutcome;
    try {
      outcome = await runWorkflowPgTx(this.sql, async (tx): Promise<CompensationTxOutcome> => {
        const [row] = await tx<
          Array<{ id: string; state: ExecutionState; lease_until: number | string | bigint | null }>
        >`
          SELECT id, state, lease_until
          FROM bunqueue_workflow_executions
          WHERE namespace = ${this.config.namespace} AND id = ${executionId}
          FOR UPDATE
        `;
        if (!row) throw new Error(`Execution "${executionId}" not found`);
        if (isLive(row.state)) return { kind: 'not-compensatable', state: row.state };
        const now = clock().now();
        const currentUntil = pgInt(row.lease_until);
        if (currentUntil !== null && currentUntil > now) return { kind: 'busy' };
        const leaseUntil = now + this.config.leaseDurationMs;
        await tx`
          UPDATE bunqueue_workflow_executions
          SET lease_kind = 'compensation',
              lease_owner = ${this.config.ownerId},
              lease_token = ${token},
              lease_node_index = NULL,
              lease_until = ${leaseUntil}
          WHERE namespace = ${this.config.namespace} AND id = ${executionId}
        `;
        return { kind: 'acquired' };
      });
    } catch (error) {
      releaseLocal();
      throw error;
    }

    if (outcome.kind === 'not-compensatable') {
      releaseLocal();
      return outcome;
    }

    if (outcome.kind === 'busy') {
      releaseLocal();
      let settledPromise: Promise<void> | null = null;
      const waitForClear = () => this.waitForRemoteLeaseClear(executionId);
      return {
        kind: 'claim-lost',
        sameOwner: false,
        remoteActive: true,
        get settled(): Promise<void> {
          settledPromise ??= waitForClear();
          return settledPromise;
        },
      };
    }

    let released = false;
    const stopHeartbeat = this.startRenewal(executionId, token, () => released);

    return {
      kind: 'acquired',
      update: async (exec: Execution) => {
        await updateExecutionFenced(this.sql, this.config.namespace, exec, token, false);
      },
      release: async () => {
        if (released) return;
        released = true;
        stopHeartbeat();
        try {
          await this.releaseToken(executionId, token);
        } finally {
          releaseLocal();
        }
      },
    };
  }

  private startRenewal(executionId: string, token: string, isReleased: () => boolean): () => void {
    const intervalMs = Math.max(100, Math.floor(this.config.leaseDurationMs / 3));
    let timer: TimerHandle | null = null;
    let stopped = false;

    const schedule = (): void => {
      if (stopped || this.closed || isReleased()) return;
      timer = clock().setTimeout(() => {
        if (timer) this.timers.delete(timer);
        timer = null;
        if (stopped || this.closed || isReleased()) return;
        const nextUntil = clock().now() + this.config.leaseDurationMs;
        renewLeaseToken(this.sql, this.config.namespace, executionId, token, nextUntil)
          .then((renewed) => {
            if (renewed) schedule();
          })
          .catch(() => {
            if (!stopped && !this.closed && !isReleased()) schedule();
          });
      }, intervalMs);
      timer.unref?.();
      this.timers.add(timer);
    };

    schedule();
    return () => {
      stopped = true;
      if (timer) {
        clock().clearTimeout(timer);
        this.timers.delete(timer);
        timer = null;
      }
    };
  }

  private async releaseToken(executionId: string, token: string): Promise<void> {
    if (this.closed) return;
    try {
      await clearLeaseToken(this.sql, this.config.namespace, executionId, token);
    } catch {
      // Best-effort cleanup during shutdown; lease_until bounds recovery otherwise.
    }
  }

  private async waitForRemoteLeaseClear(executionId: string): Promise<void> {
    const basePollMs = Math.min(100, Math.max(25, Math.floor(this.config.leaseDurationMs / 10)));
    let errorBackoffMs = basePollMs;
    while (!this.closed) {
      let state: { exists: boolean; until: number | null };
      try {
        state = await readLeaseUntil(this.sql, this.config.namespace, executionId);
        errorBackoffMs = basePollMs;
      } catch {
        if (this.closed) return;
        await this.sleepInterruptible(errorBackoffMs);
        errorBackoffMs = Math.min(1_000, errorBackoffMs * 2);
        continue;
      }
      if (!state.exists || state.until === null || state.until <= clock().now()) return;
      await this.sleepInterruptible(basePollMs);
    }
  }

  private sleepInterruptible(ms: number): Promise<void> {
    if (this.closed) return Promise.resolve();
    return new Promise<void>((resolve) => {
      let done = false;
      const finish = (): void => {
        if (done) return;
        done = true;
        this.pendingWaiters.delete(finish);
        this.timers.delete(timer);
        clock().clearTimeout(timer);
        resolve();
      };
      const timer = clock().setTimeout(finish, ms);
      timer.unref?.();
      this.timers.add(timer);
      this.pendingWaiters.add(finish);
    });
  }
}
