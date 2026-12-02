/** In-memory live workflow simulator for `bunqueue top --demo` and the docs browser simulator. */

import { scrubTerminalText } from './dlqCluster';
import type {
  WorkflowExecutionRow,
  WorkflowInspectData,
  WorkflowSignalResult,
  WorkflowSignalRow,
  WorkflowSnapshot,
  WorkflowStateName,
  WorkflowStepRow,
  WorkflowSummaryCounts,
} from './workflowTypes';

interface DemoWorkflowRecord {
  id: string;
  workflowName: string;
  state: WorkflowStateName;
  currentNodeIndex: number;
  waitEvent: string | null;
  sleepWakeAt: number | null;
  deadlineAt: number | null;
  needsRollback: boolean;
  idempotencyKey: string | null;
  definitionHash: string;
  inputPreview: string;
  errorPreview: string | null;
  createdAt: number;
  updatedAt: number;
  completedAt: number | null;
  steps: WorkflowStepRow[];
  signals: WorkflowSignalRow[];
}

function step(
  name: string,
  status: string,
  attempts: number,
  durationMs: number | null,
  resultPreview: string | null = null,
  errorPreview: string | null = null
): WorkflowStepRow {
  return { name, status, attempts, durationMs, errorPreview, resultPreview };
}

function summarize(rows: readonly DemoWorkflowRecord[]): WorkflowSummaryCounts {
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

function toRow(r: DemoWorkflowRecord): WorkflowExecutionRow {
  return {
    id: r.id,
    workflowName: r.workflowName,
    state: r.state,
    currentNodeIndex: r.currentNodeIndex,
    stepCount: r.steps.length,
    completedSteps: r.steps.filter((s) => s.status === 'completed').length,
    failedSteps: r.steps.filter((s) => s.status === 'failed').length,
    waitEvent: r.waitEvent,
    sleepWakeAt: r.sleepWakeAt,
    deadlineAt: r.deadlineAt,
    needsRollback: r.needsRollback,
    idempotencyKey: r.idempotencyKey,
    createdAt: r.createdAt,
    updatedAt: r.updatedAt,
    completedAt: r.completedAt,
  };
}

/** Create an interactive simulated workflow store for `--demo` and the homepage browser simulator. */
export function createDemoWorkflowController(bootNow: number) {
  const records: DemoWorkflowRecord[] = [
    {
      id: 'wf-ord-8491',
      workflowName: 'order-fulfillment',
      state: 'waiting',
      currentNodeIndex: 2,
      waitEvent: 'payment.approved',
      sleepWakeAt: null,
      deadlineAt: bootNow + 25 * 60_000,
      needsRollback: false,
      idempotencyKey: 'order:ord-8491',
      definitionHash: '7a3f9c2e',
      inputPreview: '{"orderId":"ord-8491","amount":24900,"currency":"USD"}',
      errorPreview: null,
      createdAt: bootNow - 142_000,
      updatedAt: bootNow - 18_000,
      completedAt: null,
      steps: [
        step('reserve-inventory', 'completed', 1, 42, '{"sku":"PRO-12","reserved":true}'),
        step('authorize-card', 'completed', 1, 188, '{"authId":"ch_9f2a"}'),
        step('await-approval', 'waiting', 1, null),
      ],
      signals: [],
    },
    {
      id: 'wf-shp-7712',
      workflowName: 'shipment-saga',
      state: 'compensation-stuck',
      currentNodeIndex: 3,
      waitEvent: null,
      sleepWakeAt: null,
      deadlineAt: null,
      needsRollback: true,
      idempotencyKey: 'ship:shp-7712',
      definitionHash: '4d8b11e0',
      inputPreview: '{"shipmentId":"shp-7712","carrier":"dhl-eu"}',
      errorPreview: 'Compensation "refund-carrier" exhausted 3 retries: HTTP 503 upstream timeout',
      createdAt: bootNow - 615_000,
      updatedAt: bootNow - 34_000,
      completedAt: null,
      steps: [
        step('charge-label', 'completed', 1, 95, '{"labelId":"lbl_7712"}'),
        step('book-pickup', 'completed', 1, 210, '{"pickupId":"pk_19"}'),
        step('dispatch-manifest', 'failed', 3, 940, null, 'Carrier gateway 502 Bad Gateway'),
        step('refund-carrier', 'failed', 3, 1205, null, 'HTTP 503 upstream timeout'),
      ],
      signals: [],
    },
    {
      id: 'wf-inv-3029',
      workflowName: 'invoice-sync',
      state: 'running',
      currentNodeIndex: 1,
      waitEvent: null,
      sleepWakeAt: null,
      deadlineAt: bootNow + 10 * 60_000,
      needsRollback: false,
      idempotencyKey: 'inv:2026-12-02',
      definitionHash: '91e04ab7',
      inputPreview: '{"tenant":"acme-eu","batchSize":120}',
      errorPreview: null,
      createdAt: bootNow - 28_000,
      updatedAt: bootNow - 2_000,
      completedAt: null,
      steps: [
        step('fetch-ledger', 'completed', 1, 134, '{"rows":120}'),
        step('generate-pdfs', 'running', 1, null),
      ],
      signals: [],
    },
    {
      id: 'wf-etl-1044',
      workflowName: 'nightly-etl',
      state: 'waiting',
      currentNodeIndex: 1,
      waitEvent: null,
      sleepWakeAt: bootNow + 9 * 60_000,
      deadlineAt: null,
      needsRollback: false,
      idempotencyKey: null,
      definitionHash: '2c5d88f1',
      inputPreview: '{"warehouse":"eu-central","partition":"2026-12-02"}',
      errorPreview: null,
      createdAt: bootNow - 420_000,
      updatedAt: bootNow - 60_000,
      completedAt: null,
      steps: [
        step('extract-events', 'completed', 1, 612, '{"chunks":18}'),
        step('sleep:cooldown', 'waiting', 1, null),
      ],
      signals: [],
    },
    {
      id: 'wf-onb-9921',
      workflowName: 'customer-onboarding',
      state: 'completed',
      currentNodeIndex: 3,
      waitEvent: null,
      sleepWakeAt: null,
      deadlineAt: null,
      needsRollback: false,
      idempotencyKey: 'cust:9921',
      definitionHash: 'b81209c4',
      inputPreview: '{"customerId":"cus_9921","plan":"pro"}',
      errorPreview: null,
      createdAt: bootNow - 905_000,
      updatedAt: bootNow - 880_000,
      completedAt: bootNow - 880_000,
      steps: [
        step('create-workspace', 'completed', 1, 64, '{"wsId":"ws_9921"}'),
        step('provision-keys', 'completed', 1, 39, '{"keyId":"key_1"}'),
        step('send-welcome', 'completed', 1, 112, '{"sent":true}'),
      ],
      signals: [
        {
          event: 'email.verified',
          receivedAt: bootNow - 892_000,
          payloadPreview: '{"verified":true}',
        },
      ],
    },
  ];

  return {
    fetchWorkflows(limit: number): WorkflowSnapshot {
      const now = Date.now();
      const sorted = [...records].sort((a, b) => b.updatedAt - a.updatedAt).slice(0, limit);
      return {
        configured: true,
        backend: 'demo',
        targetLabel: 'demo workflow store',
        signalEnabled: true,
        signalUnavailableReason: null,
        summary: summarize(records),
        executions: sorted.map(toRow),
        loadedAt: now,
      };
    },

    fetchWorkflowDetail(executionId: string): WorkflowInspectData {
      const hit = records.find((r) => r.id === executionId);
      if (!hit) throw new Error(`Workflow execution "${executionId}" not found`);
      return {
        execution: toRow(hit),
        definitionHash: hit.definitionHash,
        inputPreview: hit.inputPreview,
        errorPreview: hit.errorPreview,
        steps: hit.steps,
        signals: hit.signals,
        loadedAt: Date.now(),
      };
    },

    signalWorkflow(executionId: string, event: string, payload?: unknown): WorkflowSignalResult {
      const hit = records.find((r) => r.id === executionId);
      if (!hit) throw new Error(`Workflow execution "${executionId}" not found`);
      const trimmed = event.trim();
      if (!trimmed) throw new Error('Signal event name is required');
      if (hit.state !== 'waiting' && hit.state !== 'running') {
        throw new Error(`Execution "${executionId}" is ${hit.state} and cannot accept signals`);
      }
      if (hit.waitEvent && hit.waitEvent !== trimmed) {
        throw new Error(
          `Execution "${executionId}" is waiting for "${hit.waitEvent}", not "${trimmed}"`
        );
      }
      const now = Date.now();
      const payloadPreview = scrubTerminalText(
        payload === undefined ? '{}' : JSON.stringify(payload)
      ).slice(0, 240);
      hit.signals = [...hit.signals, { event: trimmed, receivedAt: now, payloadPreview }];
      const resumed = hit.state === 'waiting' && hit.waitEvent === trimmed;
      if (resumed) {
        hit.state = 'completed';
        hit.waitEvent = null;
        hit.updatedAt = now;
        hit.completedAt = now;
        hit.steps = hit.steps.map((s) =>
          s.status === 'waiting'
            ? { ...s, status: 'completed', durationMs: 12, resultPreview: payloadPreview }
            : s
        );
      } else {
        hit.updatedAt = now;
      }
      return {
        executionId: hit.id,
        workflowName: hit.workflowName,
        event: trimmed,
        recorded: true,
        resumed,
        ...(resumed ? { jobId: `demo-wf-${now % 100_000}` } : {}),
        ...(resumed ? {} : { note: 'Signal stored for upcoming waitFor gate' }),
      };
    },
  };
}
