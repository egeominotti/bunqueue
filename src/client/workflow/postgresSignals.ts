/**
 * Transactional signal delivery, parking, wait-expiry, and distributed wait sweep
 * for PostgreSQL workflow executions.
 *
 * Every row-level state transition locks `(namespace, id)` with `SELECT ... FOR UPDATE`
 * so concurrent signals, parks, and timeout expiries across Kubernetes pods remain
 * strictly first-writer-wins with zero table-wide contention.
 */

import type { SQL } from 'bun';
import { isLive } from './admission';
import { clock } from './clock';
import { packNullable, pgRequiredInt } from './postgresCodec';
import { runWorkflowPgTx } from './postgresConfig';
import {
  WorkflowLeaseLostError,
  type ExpiredWaitCandidate,
  type StoreExpireWaitOptions,
  type StoreParkOptions,
} from './storeBackend';
import { pack, unpack } from './storeCodec';
import { packExecutionMeta } from './storeExecutionCodec';
import { hasSignal } from './storeSignals';
import type { WaitExpiryOutcome } from './storeWaitExpiry';
import type { Execution, ExecutionState, ParkOutcome, SignalOutcome } from './types';

interface SignalRow {
  workflow_name: string;
  state: ExecutionState;
  current_node_index: number | string | bigint;
  signals: Uint8Array | null;
  lease_token: string | null;
}

function decodeSignals(blob: Uint8Array | null | undefined): Record<string, unknown> {
  return (unpack(blob) as Record<string, unknown> | null) ?? {};
}

export class PostgresSignalCoordinator {
  constructor(
    private readonly sql: SQL,
    private readonly namespace: string
  ) {}

  async record(
    id: string,
    event: string,
    payload: unknown,
    shouldResume?: (workflowName: string, currentNodeIndex: number) => boolean
  ): Promise<SignalOutcome> {
    return await runWorkflowPgTx(this.sql, async (tx) => {
      const [row] = await tx<SignalRow[]>`
        SELECT workflow_name, state, current_node_index, signals, lease_token
        FROM bunqueue_workflow_executions
        WHERE namespace = ${this.namespace} AND id = ${id}
        FOR UPDATE
      `;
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
      const now = clock().now();
      const packedSignals = pack(signals);
      const currentNodeIndex = pgRequiredInt(row.current_node_index);
      const canResume =
        row.state === 'waiting' &&
        (!shouldResume || shouldResume(row.workflow_name, currentNodeIndex));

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
      const [row] = await tx<SignalRow[]>`
        SELECT workflow_name, state, current_node_index, signals, lease_token
        FROM bunqueue_workflow_executions
        WHERE namespace = ${this.namespace} AND id = ${id}
        FOR UPDATE
      `;
      if (!row || row.state !== 'running' || pgRequiredInt(row.current_node_index) !== nodeIndex) {
        return false;
      }
      if (row.lease_token !== null) return false;
      if (!hasSignal(decodeSignals(row.signals), event)) return false;

      const updated = await tx<Array<{ id: string }>>`
        UPDATE bunqueue_workflow_executions
        SET state = 'waiting', updated_at = ${clock().now()}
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
      const [row] = await tx<SignalRow[]>`
        SELECT workflow_name, state, current_node_index, signals, lease_token
        FROM bunqueue_workflow_executions
        WHERE namespace = ${this.namespace} AND id = ${id}
        FOR UPDATE
      `;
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

      const now = clock().now();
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

  async expireWait(
    failed: Execution,
    event: string,
    nodeIndex: number,
    options?: StoreExpireWaitOptions
  ): Promise<WaitExpiryOutcome> {
    return await runWorkflowPgTx(this.sql, async (tx) => {
      const [row] = await tx<SignalRow[]>`
        SELECT workflow_name, state, current_node_index, signals, lease_token
        FROM bunqueue_workflow_executions
        WHERE namespace = ${this.namespace} AND id = ${failed.id}
        FOR UPDATE
      `;
      if (!row) return { kind: 'moved' };
      if (options?.leaseToken !== undefined && row.lease_token !== options.leaseToken) {
        throw new WorkflowLeaseLostError(failed.id);
      }
      if (pgRequiredInt(row.current_node_index) !== nodeIndex || !isLive(row.state)) {
        return { kind: 'moved' };
      }

      const signals = decodeSignals(row.signals);
      if (hasSignal(signals, event)) return { kind: 'signalled', signals };

      failed.updatedAt = clock().now();
      const packedSteps = pack(failed.steps);
      const packedResolved = packNullable(failed.resolvedSteps);
      const packedMeta = packExecutionMeta(failed);
      const updated = await tx<Array<{ id: string }>>`
        UPDATE bunqueue_workflow_executions
        SET state = 'failed',
            steps = ${packedSteps},
            resolved_steps = ${packedResolved},
            meta = ${packedMeta},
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

  async claimExpiredWaits(
    workflowNames: readonly string[],
    recheckDelayMs: number,
    limit: number
  ): Promise<ExpiredWaitCandidate[]> {
    if (workflowNames.length === 0 || limit <= 0) return [];
    const rows = await runWorkflowPgTx(this.sql, async (tx) => {
      const now = clock().now();
      const nextRecheckAt = now + recheckDelayMs;
      return await tx<
        Array<{ id: string; workflow_name: string; current_node_index: number | string | bigint }>
      >`
        WITH due AS (
          SELECT id
          FROM bunqueue_workflow_executions
          WHERE namespace = ${this.namespace}
            AND state = 'waiting'
            AND wait_deadline_at IS NOT NULL
            AND wait_deadline_at <= ${now}
            AND workflow_name = ANY(${tx.array([...workflowNames], 'TEXT')})
            AND (lease_until IS NULL OR lease_until <= ${now})
          ORDER BY wait_deadline_at ASC, id ASC
          LIMIT ${limit}
          FOR UPDATE SKIP LOCKED
        )
        UPDATE bunqueue_workflow_executions e
        SET wait_deadline_at = ${nextRecheckAt}
        FROM due
        WHERE e.namespace = ${this.namespace} AND e.id = due.id
        RETURNING e.id, e.workflow_name, e.current_node_index
      `;
    });
    return rows.map((row) => ({
      executionId: row.id,
      workflowName: row.workflow_name,
      nodeIndex: pgRequiredInt(row.current_node_index),
    }));
  }
}
