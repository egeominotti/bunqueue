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
import { clock, isRealClock, type TimerHandle } from './clock';
import { resolvePgRowNow } from './postgresClock';
import {
  decodePostgresExecution,
  pgInt,
  pgRequiredInt,
  type PostgresExecutionRow,
} from './postgresCodec';
import { runWorkflowPgTx, type ResolvedWorkflowPostgresOptions } from './postgresConfig';
import { clearLeaseToken, createPostgresNodeLease } from './postgresLeaseSql';
import {
  createPostgresCompensationLease,
  startLeaseRenewalWithWatchdog,
  waitForRemoteLeaseClear,
} from './postgresLeaseWait';
import type { NodeClaimOutcome, StoreCompensationClaim } from './storeBackend';
import type { ExecutionState } from './types';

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
      const [row] = await tx<Array<PostgresExecutionRow & { __now_ms?: number | string | bigint }>>`
        WITH locked AS MATERIALIZED (
          SELECT *
          FROM bunqueue_workflow_executions
          WHERE namespace = ${this.config.namespace} AND id = ${executionId}
          FOR UPDATE
        )
        SELECT locked.*, FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS __now_ms
        FROM locked
      `;
      if (!row) return { kind: 'reject' as const, reason: 'missing' as const };
      if (!isLive(row.state)) return { kind: 'reject' as const, reason: 'not-live' as const };
      if (pgRequiredInt(row.current_node_index) !== nodeIndex) {
        return { kind: 'reject' as const, reason: 'stale-cursor' as const };
      }
      const now = resolvePgRowNow(row);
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
      const localBefore = clock().now();
      const [updated] = await tx<PostgresExecutionRow[]>`
        UPDATE bunqueue_workflow_executions
        SET lease_kind = 'node',
            lease_owner = ${this.config.ownerId},
            lease_token = ${token},
            lease_node_index = ${nodeIndex},
            lease_until = CASE
              WHEN ${isRealClock()}
                THEN FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT + ${this.config.leaseDurationMs}
              ELSE ${localBefore + this.config.leaseDurationMs}
            END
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
          this.startWatchdog(executionId, token, claimed.localLeaseUntil, isReleased, onLeaseLost),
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
          Array<{
            id: string;
            state: ExecutionState;
            lease_until: number | string | bigint | null;
            __now_ms?: number | string | bigint;
          }>
        >`
          WITH locked AS MATERIALIZED (
            SELECT id, state, lease_until
            FROM bunqueue_workflow_executions
            WHERE namespace = ${this.config.namespace} AND id = ${executionId}
            FOR UPDATE
          )
          SELECT locked.id, locked.state, locked.lease_until,
                 FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS __now_ms
          FROM locked
        `;
        if (!row) throw new Error(`Execution "${executionId}" not found`);
        if (isLive(row.state)) return { kind: 'not-compensatable', state: row.state };
        const now = resolvePgRowNow(row);
        const currentUntil = pgInt(row.lease_until);
        if (currentUntil !== null && currentUntil > now) return { kind: 'busy' };
        const localBefore = clock().now();
        await tx`
          UPDATE bunqueue_workflow_executions
          SET lease_kind = 'compensation',
              lease_owner = ${this.config.ownerId},
              lease_token = ${token},
              lease_node_index = NULL,
              lease_until = CASE
                WHEN ${isRealClock()}
                  THEN FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT + ${this.config.leaseDurationMs}
                ELSE ${localBefore + this.config.leaseDurationMs}
              END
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

    return createPostgresCompensationLease({
      sql: this.sql,
      namespace: this.config.namespace,
      executionId,
      token,
      startRenewal: (isReleased, onLeaseLost) =>
        this.startWatchdog(executionId, token, outcome.leaseUntil, isReleased, onLeaseLost),
      releaseToken: () => this.releaseToken(executionId, token),
      releaseLocal,
    });
  }

  private startWatchdog(
    executionId: string,
    token: string,
    initialLeaseUntil: number,
    isReleased: () => boolean,
    onLeaseLost: () => void
  ): () => void {
    return startLeaseRenewalWithWatchdog({
      sql: this.sql,
      namespace: this.config.namespace,
      executionId,
      token,
      leaseDurationMs: this.config.leaseDurationMs,
      initialLeaseUntil,
      isClosed: () => this.closed,
      isReleased,
      timers: this.timers,
      onLeaseLost,
    });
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
