/**
 * CLI-only zero-DDL Workflow Engine inspection and signal backend for `bunqueue top`.
 * Reuses the MCP server's fail-closed WorkflowDb / PostgresWorkflowDb coordinators so
 * `bunqueue top` never creates tables, runs migrations, or diverges from Engine signal semantics.
 */

import { existsSync, statSync } from 'node:fs';
import { basename, resolve } from 'node:path';
import type { Execution } from '../../client/workflow/types';
import { unusableEventName } from '../../client/workflow/workflowValidation';
import { DEFAULT_WORKFLOW_QUEUE } from '../../mcp/workflow/config';
import { toJsonSafe } from '../../mcp/workflow/jsonSafe';
import { PostgresWorkflowDb } from '../../mcp/workflow/postgresWorkflowDb';
import { awaitedEvent, sleepingWakeAt } from '../../mcp/workflow/views';
import { WorkflowDb, type WorkflowInspectionStore } from '../../mcp/workflow/workflowDb';
import { scrubTerminalText } from './dlqCluster';
import type {
  TopWorkflowBackend,
  WorkflowExecutionRow,
  WorkflowInspectData,
  WorkflowSignalResult,
  WorkflowSignalRow,
  WorkflowSnapshot,
  WorkflowStateName,
  WorkflowStepRow,
  WorkflowSummaryCounts,
} from './workflowTypes';

export interface WorkflowSourceConfig {
  readonly sqlitePath?: string;
  readonly postgresUrl?: string;
  readonly postgresNamespace?: string;
  readonly queueName?: string;
}

type EnqueueStepFn = (
  queue: string,
  name: string,
  data: Record<string, unknown>
) => Promise<string>;

function rebrandStoreError(err: unknown): Error {
  const msg = err instanceof Error ? err.message : String(err);
  return new Error(
    msg
      .replaceAll('BUNQUEUE_MCP_WORKFLOW_DB', '--workflow-db')
      .replaceAll('BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL', '--workflow-pg')
  );
}

const PREVIEW_LIMIT = 240;

function previewJson(value: unknown): string {
  if (value === undefined) return 'undefined';
  try {
    const text = scrubTerminalText(JSON.stringify(toJsonSafe(value)));
    return text.length > PREVIEW_LIMIT ? `${text.slice(0, PREVIEW_LIMIT)}...` : text;
  } catch {
    return '[unserializable]';
  }
}

function toExecutionRow(exec: Execution): WorkflowExecutionRow {
  const stepValues = Object.values(exec.steps);
  const terminal =
    exec.state === 'completed' || exec.state === 'failed' || exec.state === 'cancelled';
  return {
    id: exec.id,
    workflowName: exec.workflowName,
    state: exec.state as WorkflowStateName,
    currentNodeIndex: exec.currentNodeIndex,
    stepCount: stepValues.length,
    completedSteps: stepValues.filter((s) => s.status === 'completed').length,
    failedSteps: stepValues.filter((s) => s.status === 'failed').length,
    waitEvent: awaitedEvent(exec),
    sleepWakeAt: sleepingWakeAt(exec),
    deadlineAt: exec.deadlineAt ?? null,
    needsRollback:
      exec.rollbackStatus === 'stuck' ||
      exec.state === 'compensating' ||
      exec.state === 'compensation-stuck',
    idempotencyKey: exec.idempotencyKey ?? null,
    createdAt: exec.createdAt,
    updatedAt: exec.updatedAt,
    completedAt: terminal ? exec.updatedAt : null,
  };
}

function summarize(rows: readonly WorkflowExecutionRow[]): WorkflowSummaryCounts {
  let running = 0;
  let waiting = 0;
  let completed = 0;
  let failed = 0;
  let cancelled = 0;
  let compensating = 0;
  let stuck = 0;
  for (const r of rows) {
    if (r.state === 'running') running += 1;
    else if (r.state === 'waiting') waiting += 1;
    else if (r.state === 'completed') completed += 1;
    else if (r.state === 'failed') failed += 1;
    else if (r.state === 'cancelled') cancelled += 1;
    else if (r.state === 'compensating') compensating += 1;
    else if (r.state === 'compensation-stuck') stuck += 1;
  }
  return {
    total: rows.length,
    running,
    waiting,
    completed,
    failed,
    cancelled,
    compensating,
    stuck,
  };
}

function toInspectData(exec: Execution): WorkflowInspectData {
  const steps: WorkflowStepRow[] = Object.entries(exec.steps).map(([name, rec]) => ({
    name,
    status: rec.status,
    attempts: rec.attempts ?? 1,
    durationMs:
      rec.startedAt !== undefined && rec.completedAt !== undefined
        ? Math.max(0, rec.completedAt - rec.startedAt)
        : null,
    errorPreview: rec.error ? scrubTerminalText(rec.error).slice(0, PREVIEW_LIMIT) : null,
    resultPreview: rec.result !== undefined ? previewJson(rec.result) : null,
  }));
  const signals: WorkflowSignalRow[] = Object.entries(exec.signals).map(([event, payload]) => ({
    event,
    receivedAt: null,
    payloadPreview: previewJson(payload),
  }));
  return {
    execution: toExecutionRow(exec),
    definitionHash: exec.definitionHash ?? null,
    inputPreview: previewJson(exec.input),
    errorPreview: exec.failureReason
      ? scrubTerminalText(exec.failureReason).slice(0, PREVIEW_LIMIT)
      : null,
    steps,
    signals,
    loadedAt: Date.now(),
  };
}

/** Build a live zero-DDL workflow backend for `bunqueue top`, or null when unconfigured. */
export function createTopWorkflowBackend(
  config: WorkflowSourceConfig,
  enqueueStep: EnqueueStepFn
): TopWorkflowBackend | null {
  const sqliteRaw = config.sqlitePath?.trim();
  const pgRaw = config.postgresUrl?.trim();
  if (sqliteRaw && pgRaw) {
    throw new Error(
      'Cannot configure both --workflow-db (SQLite) and --workflow-pg (PostgreSQL) at the same time'
    );
  }
  if (!sqliteRaw && !pgRaw) return null;

  let store: WorkflowInspectionStore;
  let backend: 'sqlite' | 'postgres';
  let targetLabel: string;
  let signalUnavailableReason: string | null = null;
  const queue = config.queueName?.trim() || DEFAULT_WORKFLOW_QUEUE;

  if (pgRaw) {
    const ns = config.postgresNamespace?.trim() || 'default';
    store = new PostgresWorkflowDb(pgRaw, ns);
    backend = 'postgres';
    targetLabel = `postgres (${ns})`;
  } else {
    const fullPath = resolve(sqliteRaw!);
    if (!existsSync(fullPath) || !statSync(fullPath).isFile()) {
      throw new Error(
        `Workflow SQLite database "${fullPath}" does not exist or is not a file; point --workflow-db at an existing Engine dataPath`
      );
    }
    const db = new WorkflowDb(fullPath);
    try {
      db.assertWorkflowStore();
    } catch (err) {
      throw rebrandStoreError(err);
    }
    if (db.holdsQueueTables()) {
      signalUnavailableReason =
        'SQLite store holds embedded queue tables; signal from application Engine or use TCP mode';
    }
    store = db;
    backend = 'sqlite';
    targetLabel = `sqlite:${basename(fullPath)}`;
  }

  return {
    async fetchWorkflows(limit: number): Promise<WorkflowSnapshot> {
      const safeLimit = Number.isFinite(limit)
        ? Math.max(1, Math.min(200, Math.floor(limit)))
        : 200;
      let execs: Execution[];
      try {
        execs = await store.list(undefined, undefined, { limit: safeLimit });
      } catch (err) {
        throw rebrandStoreError(err);
      }
      const rows = execs.map(toExecutionRow);
      return {
        configured: true,
        backend,
        targetLabel,
        signalEnabled: signalUnavailableReason === null,
        signalUnavailableReason,
        summary: summarize(rows),
        executions: rows,
        loadedAt: Date.now(),
      };
    },

    async fetchWorkflowDetail(executionId: string): Promise<WorkflowInspectData> {
      const exec = await store.get(executionId);
      if (!exec) throw new Error(`Workflow execution "${executionId}" not found`);
      return toInspectData(exec);
    },

    async signalWorkflow(
      executionId: string,
      event: string,
      payload?: unknown
    ): Promise<WorkflowSignalResult> {
      if (signalUnavailableReason) throw new Error(signalUnavailableReason);
      const bad = unusableEventName(event);
      if (bad) throw new Error(`Cannot signal an event ${bad}`);
      const current = await store.get(executionId);
      if (!current) throw new Error(`Workflow execution "${executionId}" not found`);
      const awaited = awaitedEvent(current);
      if (awaited !== null && awaited !== event) {
        throw new Error(
          `Execution "${executionId}" is waiting for "${awaited}", not "${event}"; nothing recorded`
        );
      }

      const outcome = await store.recordSignal(executionId, event, payload);
      if (!outcome.found) throw new Error(`Workflow execution "${executionId}" not found`);
      if (!outcome.resumed) {
        return {
          executionId,
          workflowName: outcome.workflowName,
          event,
          recorded: true,
          resumed: false,
          note: 'Signal recorded; will open matching waitFor when reached',
        };
      }

      try {
        const jobId = await enqueueStep(queue, 'wf:step', {
          executionId,
          workflowName: outcome.workflowName,
          nodeIndex: outcome.currentNodeIndex,
        });
        return {
          executionId,
          workflowName: outcome.workflowName,
          event,
          recorded: true,
          resumed: true,
          jobId,
        };
      } catch (err) {
        try {
          await store.restoreSignalWait(executionId, event, outcome.currentNodeIndex);
        } catch {
          // Leave running with signal recorded so Engine.recover() resumes it.
        }
        const msg = err instanceof Error ? err.message : String(err);
        throw new Error(`Signal recorded but resume enqueue to "${queue}" failed: ${msg}`);
      }
    },
  };
}
