/** Interactive state, action, prompt, and data-source contracts for `bunqueue top`. */

import type {
  DlqTriageSummary,
  JobInspectData,
  QueueInspectData,
  QueueSortField,
  TopCliOptions,
  TopSnapshot,
  TopTheme,
  TopView,
} from './types';
import type { WorkflowInspectData, WorkflowSignalResult, WorkflowSnapshot } from './workflowTypes';

export interface SparklineHistory {
  readonly push: readonly number[];
  readonly pull: readonly number[];
  readonly complete: readonly number[];
  readonly fail: readonly number[];
}

export interface ActivityEvent {
  readonly at: number;
  readonly level: 'info' | 'ok' | 'warn' | 'error';
  readonly message: string;
}

export type KeyEvent =
  | { readonly name: 'up' }
  | { readonly name: 'down' }
  | { readonly name: 'left' }
  | { readonly name: 'right' }
  | { readonly name: 'pageup' }
  | { readonly name: 'pagedown' }
  | { readonly name: 'home' }
  | { readonly name: 'end' }
  | { readonly name: 'enter' }
  | { readonly name: 'escape' }
  | { readonly name: 'backspace' }
  | { readonly name: 'space' }
  | { readonly name: 'tab' }
  | { readonly name: 'shift-tab' }
  | { readonly name: 'ctrl-c' }
  | { readonly name: 'ctrl-l' }
  | { readonly name: 'char'; readonly char: string };

export type TopAction =
  | { readonly type: 'quit' }
  | { readonly type: 'refresh' }
  | { readonly type: 'set-interval'; readonly intervalMs: number }
  | { readonly type: 'toggle-pause'; readonly queue: string; readonly pause: boolean }
  | { readonly type: 'set-rate-limit'; readonly queue: string; readonly limit: number | null }
  | { readonly type: 'set-concurrency'; readonly queue: string; readonly limit: number | null }
  | { readonly type: 'push-job'; readonly queue: string; readonly data: unknown }
  | { readonly type: 'drain-queue'; readonly queue: string }
  | { readonly type: 'inspect-queue'; readonly queue: string }
  | { readonly type: 'inspect-job'; readonly jobId: string }
  | { readonly type: 'cancel-job'; readonly jobId: string }
  | { readonly type: 'promote-job'; readonly jobId: string }
  | { readonly type: 'discard-job'; readonly jobId: string }
  | { readonly type: 'load-dlq'; readonly queue: string }
  | { readonly type: 'retry-dlq-job'; readonly queue: string; readonly jobId: string }
  | { readonly type: 'retry-dlq-all'; readonly queue: string }
  | { readonly type: 'purge-dlq'; readonly queue: string }
  | { readonly type: 'toggle-webhook'; readonly id: string; readonly enabled: boolean }
  | { readonly type: 'remove-webhook'; readonly id: string }
  | { readonly type: 'delete-cron'; readonly name: string }
  | { readonly type: 'load-workflows' }
  | { readonly type: 'inspect-workflow'; readonly executionId: string }
  | {
      readonly type: 'signal-workflow';
      readonly executionId: string;
      readonly event: string;
      readonly payload?: unknown;
    }
  | { readonly type: 'focus-node'; readonly nodeId: string | null }
  | { readonly type: 'compact-memory' };

export interface ConfirmPrompt {
  readonly message: string;
  readonly action: TopAction;
}

export type InputPromptKind =
  'command' | 'rate-limit' | 'concurrency' | 'push-job' | 'signal-workflow';

export interface InputPrompt {
  readonly kind: InputPromptKind;
  readonly label: string;
  readonly value: string;
  readonly queue?: string;
  readonly executionId?: string;
}

export interface TopNotice {
  readonly level: 'info' | 'ok' | 'warn' | 'error';
  readonly text: string;
  readonly at: number;
}

export interface TopState {
  readonly options: TopCliOptions;
  readonly snapshot: TopSnapshot | null;
  readonly history: SparklineHistory;
  readonly queueDeltas: Readonly<Record<string, number>>;
  readonly activity: readonly ActivityEvent[];
  readonly tickCount: number;
  readonly intervalMs: number;
  readonly theme: TopTheme;
  readonly showSplit: boolean;
  readonly view: TopView;
  readonly sortField: QueueSortField;
  readonly sortDesc: boolean;
  readonly selectedIndex: number;
  readonly inspectJobIndex: number;
  readonly selectedQueueName: string | null;
  readonly filterActive: boolean;
  readonly filterText: string;
  readonly frozen: boolean;
  readonly showHelp: boolean;
  readonly inspectQueue: string | null;
  readonly inspectData: QueueInspectData | null;
  readonly inspectJobId: string | null;
  readonly inspectJobData: JobInspectData | null;
  readonly workflows: WorkflowSnapshot | null;
  readonly inspectWorkflowId: string | null;
  readonly inspectWorkflowData: WorkflowInspectData | null;
  readonly dlqQueue: string | null;
  readonly dlqTriage: DlqTriageSummary | null;
  readonly inputPrompt: InputPrompt | null;
  readonly confirm: ConfirmPrompt | null;
  readonly notice: TopNotice | null;
  readonly reconnecting: boolean;
  readonly lastError: string | null;
  readonly focusedNodeId: string | null;
}

/** Unified data/control backend implemented by both TopTcpClient and DemoDataSource. */
export interface TopDataSource {
  fetchSnapshot(): Promise<TopSnapshot>;
  fetchQueueDetail(queue: string): Promise<QueueInspectData>;
  fetchJobDetail(jobId: string): Promise<JobInspectData>;
  fetchDlqTriage(queue: string, limit: number): Promise<DlqTriageSummary>;
  togglePause(queue: string, pause: boolean): Promise<void>;
  setRateLimit(queue: string, limit: number | null): Promise<void>;
  setConcurrency(queue: string, limit: number | null): Promise<void>;
  pushJob(queue: string, data: unknown): Promise<string>;
  drainQueue(queue: string): Promise<number>;
  cancelJob(jobId: string): Promise<void>;
  promoteJob(jobId: string): Promise<void>;
  discardJob(jobId: string): Promise<void>;
  retryDlqJob(queue: string, jobId: string): Promise<number>;
  retryDlqAll(queue: string): Promise<number>;
  purgeDlq(queue: string): Promise<number>;
  toggleWebhook(id: string, enabled: boolean): Promise<void>;
  removeWebhook(id: string): Promise<void>;
  deleteCron(name: string): Promise<void>;
  fetchWorkflows?(limit: number): Promise<WorkflowSnapshot>;
  fetchWorkflowDetail?(executionId: string): Promise<WorkflowInspectData>;
  signalWorkflow?(
    executionId: string,
    event: string,
    payload?: unknown
  ): Promise<WorkflowSignalResult>;
  setFocusedNode?(nodeId: string | null): void;
  compactMemory(): Promise<void>;
  close(): void;
}
