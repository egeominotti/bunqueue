/**
 * Cross-pod execution and compensation leases for PostgreSQL workflows.
 *
 * Prevents two Kubernetes pods from executing the same workflow node or running
 * the same saga compensation concurrently, fences stale writes after a lease
 * takeover with `WorkflowLeaseLostError`, and renews active leases with an
 * independent local expiry watchdog that self-fences even on TCP blackholes.
 */

import type { SQL } from 'bun';
import { isLive } from './admission';
import { clock, type TimerHandle } from './clock';
import { workflowPgNow } from './postgresClock';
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
  updateExecutionFenced,
} from './postgresLeaseSql';
import { startLeaseRenewalWithWatchdog, waitForRemoteLeaseClear } from './postgresLeaseWait';
import {
  WorkflowLeaseLostError,
  type NodeClaimOutcome,
  type StoreCompensationClaim,
} from './storeBackend';
import type { Execution, ExecutionState } from './types';

interface LocalActiveClaim {
  readonly settled: Promise<void>;
  readonly finish: () => void;
}

type CompensationTxOutcome =
  | { readonly kind: 'acquired'; readonly leaseUntil: number }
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
      const localBefore = clock().now();
      const now = await workflowPgNow(tx);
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
      return {
        kind: 'acquired' as const,
        exec: decodePostgresExecution(updated),
        localLeaseUntil: localBefore + this.config.leaseDurationMs,
      };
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
        startRenewal: (isReleased, onLeaseLost) =>
          startLeaseRenewalWithWatchdog({
            sql: this.sql,
            namespace: this.config.namespace,
            executionId,
            token,
            leaseDurationMs: this.config.leaseDurationMs,
            initialLeaseUntil: claimed.localLeaseUntil,
            isClosed: () => this.closed,
            isReleased,
            timers: this.timers,
            onLeaseLost,
          }),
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
        const localBefore = clock().now();
        const now = await workflowPgNow(tx);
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
        return { kind: 'acquired', leaseUntil: localBefore + this.config.leaseDurationMs };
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
      const waitForClear = () =>
        waitForRemoteLeaseClear(
          {
            sql: this.sql,
            namespace: this.config.namespace,
            leaseDurationMs: this.config.leaseDurationMs,
            isClosed: () => this.closed,
            timers: this.timers,
            pendingWaiters: this.pendingWaiters,
          },
          executionId
        );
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
    let dbLeaseCleared = false;
    const leaseAbort = new AbortController();
    const handleLeaseLost = (): void => {
      if (!leaseAbort.signal.aborted) {
        leaseAbort.abort(new WorkflowLeaseLostError(executionId));
      }
    };
    const stopHeartbeat = startLeaseRenewalWithWatchdog({
      sql: this.sql,
      namespace: this.config.namespace,
      executionId,
      token,
      leaseDurationMs: this.config.leaseDurationMs,
      initialLeaseUntil: outcome.leaseUntil,
      isClosed: () => this.closed,
      isReleased: () => released,
      timers: this.timers,
      onLeaseLost: handleLeaseLost,
    });

    return {
      kind: 'acquired',
      signal: leaseAbort.signal,
      update: async (exec: Execution, releaseLease = false) => {
        if (leaseAbort.signal.aborted) throw leaseAbort.signal.reason;
        if (released || dbLeaseCleared) throw new WorkflowLeaseLostError(executionId);
        try {
          await updateExecutionFenced(this.sql, this.config.namespace, exec, token, releaseLease);
          if (releaseLease) {
            dbLeaseCleared = true;
            stopHeartbeat();
          }
        } catch (err) {
          if (err instanceof WorkflowLeaseLostError) handleLeaseLost();
          throw err;
        }
      },
      release: async () => {
        if (released) return;
        released = true;
        stopHeartbeat();
        try {
          if (!dbLeaseCleared) await this.releaseToken(executionId, token);
        } finally {
          releaseLocal();
        }
      },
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
}
