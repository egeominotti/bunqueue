/**
 * Transactional signal delivery, parking, wait-expiry, and distributed wait sweep
 * for PostgreSQL workflow executions.
 *
 * Every row-level state transition locks `(namespace, id)` with `SELECT ... FOR UPDATE`
 * so concurrent signals, parks, and timeout expiries across Kubernetes pods remain
 * strictly first-writer-wins with zero table-wide contention.
 */

import type { SQL, TransactionSQL } from 'bun';
import { isLive } from './admission';
import { resolvePgRowNow } from './postgresClock';
import { packNullable, pgRequiredInt } from './postgresCodec';
import { runWorkflowPgTx } from './postgresConfig';
import {
  WorkflowLeaseLostError,
  type StoreExpireWaitOptions,
  type StoreParkOptions,
  type StoreSleepParkOptions,
} from './storeBackend';
import { pack, unpack } from './storeCodec';
import { executionNeedsRollback, packExecutionMeta } from './storeExecutionCodec';
import { hasActiveSleep, hasSignal } from './storeSignals';
import type { WaitExpiryOutcome } from './storeWaitExpiry';
import type { Execution, ExecutionState, ParkOutcome, SignalOutcome } from './types';
import { unusableEventName } from './workflowValidation';

interface SignalRow {
  workflow_name: string;
  state: ExecutionState;
  current_node_index: number | string | bigint;
  signals: Uint8Array | null;
  steps?: Uint8Array | null;
  lease_token: string | null;
  definition_hash?: string | null;
  __now_ms?: number | string | bigint;
}

function decodeSignals(blob: Uint8Array | null | undefined): Record<string, unknown> {
  return (unpack(blob) as Record<string, unknown> | null) ?? {};
}

export class PostgresSignalCoordinator {
  constructor(
    private readonly sql: SQL,
    private readonly namespace: string
  ) {}

  private async lockSignalRow(
    tx: TransactionSQL,
    id: string,
    includeSteps: boolean
  ): Promise<SignalRow | undefined> {
    const [row] = includeSteps
      ? await tx<SignalRow[]>`
          WITH locked AS MATERIALIZED (
            SELECT workflow_name, state, current_node_index, signals, steps, lease_token,
                   definition_hash
            FROM bunqueue_workflow_executions
            WHERE namespace = ${this.namespace} AND id = ${id}
            FOR UPDATE
          )
          SELECT locked.*, FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS __now_ms
          FROM locked
        `
      : await tx<SignalRow[]>`
          WITH locked AS MATERIALIZED (
            SELECT workflow_name, state, current_node_index, signals, lease_token
            FROM bunqueue_workflow_executions
            WHERE namespace = ${this.namespace} AND id = ${id}
            FOR UPDATE
          )
          SELECT locked.*, FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS __now_ms
          FROM locked
        `;
    return row;
  }

  async record(
    id: string,
    event: string,
    payload: unknown,
    shouldResume?: (
      workflowName: string,
      currentNodeIndex: number,
      definitionHash?: string
    ) => boolean
  ): Promise<SignalOutcome> {
    const bad = unusableEventName(event);
    if (bad !== null) throw new Error(`Cannot signal an event ${bad}`);
    return await runWorkflowPgTx(this.sql, async (tx) => {
      const row = await this.lockSignalRow(tx, id, true);
      if (!row) return { found: false, resumed: false, workflowName: '', currentNodeIndex: 0 };

      if (row.state !== 'running' && row.state !== 'waiting') {
        throw new Error(
          `Execution "${id}" is "${row.state}" and cannot receive the signal "${event}"`
        );
      }

      const signals = decodeSignals(row.signals);
      if (hasSignal(signals, event)) {
        throw new Error(`Signal "${event}" was already received for execution "${id}"`);
      }

      signals[event] = payload;
      const now = resolvePgRowNow(row);
      const packedSignals = pack(signals);
      const currentNodeIndex = pgRequiredInt(row.current_node_index);
      const definitionHash = row.definition_hash ?? undefined;
      const canResume =
        row.state === 'waiting' &&
        !hasActiveSleep(row.steps) &&
        (!shouldResume || shouldResume(row.workflow_name, currentNodeIndex, definitionHash));

      if (canResume) {
        // Keep `wait_deadline_at` intact until the resumed node advances or expires:
        // if enqueue fails and restoreWaiting flips the row back to `waiting`, the
        // original deadline stays indexed for distributed timeout recovery.
        await tx`
          UPDATE bunqueue_workflow_executions
          SET signals = ${packedSignals}, state = 'running', updated_at = ${now}
          WHERE namespace = ${this.namespace} AND id = ${id}
        `;
      } else {
        await tx`
          UPDATE bunqueue_workflow_executions
          SET signals = ${packedSignals}, updated_at = ${now}
          WHERE namespace = ${this.namespace} AND id = ${id}
        `;
      }

      return {
        found: true,
        resumed: canResume,
        workflowName: row.workflow_name,
        currentNodeIndex,
      };
    });
  }

  async restoreWaiting(id: string, event: string, nodeIndex: number): Promise<boolean> {
    return await runWorkflowPgTx(this.sql, async (tx) => {
      const row = await this.lockSignalRow(tx, id, false);
      if (!row || row.state !== 'running' || pgRequiredInt(row.current_node_index) !== nodeIndex) {
        return false;
      }
      if (row.lease_token !== null) return false;
      if (!hasSignal(decodeSignals(row.signals), event)) return false;

      const updated = await tx<Array<{ id: string }>>`
        UPDATE bunqueue_workflow_executions
        SET state = 'waiting', updated_at = ${resolvePgRowNow(row)}
        WHERE namespace = ${this.namespace}
          AND id = ${id}
          AND state = 'running'
          AND current_node_index = ${nodeIndex}
          AND lease_token IS NULL
        RETURNING id
      `;
      return updated.length === 1;
    });
  }

  async park(id: string, event: string, options?: StoreParkOptions): Promise<ParkOutcome> {
    return await runWorkflowPgTx(this.sql, async (tx) => {
      const row = await this.lockSignalRow(tx, id, false);
      const signals = decodeSignals(row?.signals);
      if (!row) return { signalPresent: false, parked: false, signals };
      if (options?.leaseToken !== undefined && row.lease_token !== options.leaseToken) {
        throw new WorkflowLeaseLostError(id);
      }
      if (row.state !== 'running' && row.state !== 'waiting') {
        return { signalPresent: false, parked: false, signals };
      }
      if (
        options?.nodeIndex !== undefined &&
        pgRequiredInt(row.current_node_index) !== options.nodeIndex
      ) {
        return { signalPresent: false, parked: false, signals };
      }
      if (hasSignal(signals, event)) {
        return { signalPresent: true, parked: false, signals };
      }

      const now = resolvePgRowNow(row);
      const waitDeadlineAt = options?.waitDeadlineAt ?? null;
      if (options?.steps !== undefined) {
        const packedSteps = pack(options.steps);
        await tx`
          UPDATE bunqueue_workflow_executions
          SET state = 'waiting',
              steps = ${packedSteps},
              wait_deadline_at = ${waitDeadlineAt},
              lease_kind = NULL,
              lease_owner = NULL,
              lease_token = NULL,
              lease_node_index = NULL,
              lease_until = NULL,
              updated_at = ${now}
          WHERE namespace = ${this.namespace} AND id = ${id}
        `;
      } else {
        await tx`
          UPDATE bunqueue_workflow_executions
          SET state = 'waiting',
              wait_deadline_at = ${waitDeadlineAt},
              lease_kind = NULL,
              lease_owner = NULL,
              lease_token = NULL,
              lease_node_index = NULL,
              lease_until = NULL,
              updated_at = ${now}
          WHERE namespace = ${this.namespace} AND id = ${id}
        `;
      }
      return { signalPresent: false, parked: true, signals };
    });
  }

  async parkSleep(id: string, options: StoreSleepParkOptions): Promise<boolean> {
    return await runWorkflowPgTx(this.sql, async (tx) => {
      const row = await this.lockSignalRow(tx, id, false);
      if (!row) return false;
      if (options.leaseToken !== undefined && row.lease_token !== options.leaseToken) {
        throw new WorkflowLeaseLostError(id);
      }
      if (row.state !== 'running' && row.state !== 'waiting') return false;
      if (pgRequiredInt(row.current_node_index) !== options.nodeIndex) return false;
      const now = resolvePgRowNow(row);
      await tx`
        UPDATE bunqueue_workflow_executions
        SET state = 'waiting',
            steps = ${pack(options.steps)},
            wait_deadline_at = ${options.waitDeadlineAt ?? null},
            lease_kind = NULL,
            lease_owner = NULL,
            lease_token = NULL,
            lease_node_index = NULL,
            lease_until = NULL,
            updated_at = ${now}
        WHERE namespace = ${this.namespace} AND id = ${id}
      `;
      return true;
    });
  }

  async expireWait(
    failed: Execution,
    event: string,
    nodeIndex: number,
    options?: StoreExpireWaitOptions
  ): Promise<WaitExpiryOutcome> {
    return await runWorkflowPgTx(this.sql, async (tx) => {
      const row = await this.lockSignalRow(tx, failed.id, false);
      if (!row) return { kind: 'moved' };
      if (options?.leaseToken !== undefined && row.lease_token !== options.leaseToken) {
        throw new WorkflowLeaseLostError(failed.id);
      }
      if (pgRequiredInt(row.current_node_index) !== nodeIndex || !isLive(row.state)) {
        return { kind: 'moved' };
      }

      const signals = decodeSignals(row.signals);
      if (hasSignal(signals, event)) return { kind: 'signalled', signals };

      failed.updatedAt = resolvePgRowNow(row);
      const packedSteps = pack(failed.steps);
      const packedResolved = packNullable(failed.resolvedSteps);
      const packedMeta = packExecutionMeta(failed);
      const needsRollback = executionNeedsRollback(failed);
      const updated = await tx<Array<{ id: string }>>`
        UPDATE bunqueue_workflow_executions
        SET state = 'failed',
            steps = ${packedSteps},
            resolved_steps = ${packedResolved},
            meta = ${packedMeta},
            needs_rollback = ${needsRollback},
            wait_deadline_at = NULL,
            lease_kind = NULL,
            lease_owner = NULL,
            lease_token = NULL,
            lease_node_index = NULL,
            lease_until = NULL,
            updated_at = ${failed.updatedAt}
        WHERE namespace = ${this.namespace}
          AND id = ${failed.id}
          AND state IN ('running', 'waiting')
          AND current_node_index = ${nodeIndex}
        RETURNING id
      `;
      return updated.length === 1 ? { kind: 'expired' } : { kind: 'moved' };
    });
  }
}
