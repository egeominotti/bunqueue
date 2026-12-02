/** Browser-safe workflow inspection and signal types for `bunqueue top [7] Workflows`. */

export type WorkflowStateName =
  | 'running'
  | 'waiting'
  | 'completed'
  | 'failed'
  | 'cancelled'
  | 'compensating'
  | 'compensation-stuck';

export interface WorkflowExecutionRow {
  readonly id: string;
  readonly workflowName: string;
  readonly state: WorkflowStateName;
  readonly currentNodeIndex: number;
  readonly stepCount: number;
  readonly completedSteps: number;
  readonly failedSteps: number;
  readonly waitEvent: string | null;
  readonly sleepWakeAt: number | null;
  readonly deadlineAt: number | null;
  readonly needsRollback: boolean;
  readonly idempotencyKey: string | null;
  readonly createdAt: number;
  readonly updatedAt: number;
  readonly completedAt: number | null;
}

export interface WorkflowStepRow {
  readonly name: string;
  readonly status: string;
  readonly attempts: number;
  readonly durationMs: number | null;
  readonly errorPreview: string | null;
  readonly resultPreview: string | null;
}

export interface WorkflowSignalRow {
  readonly event: string;
  readonly receivedAt: number | null;
  readonly payloadPreview: string;
}

export interface WorkflowInspectData {
  readonly execution: WorkflowExecutionRow;
  readonly definitionHash: string | null;
  readonly inputPreview: string;
  readonly errorPreview: string | null;
  readonly steps: readonly WorkflowStepRow[];
  readonly signals: readonly WorkflowSignalRow[];
  readonly loadedAt: number;
}

export interface WorkflowSummaryCounts {
  readonly total: number;
  readonly running: number;
  readonly waiting: number;
  readonly completed: number;
  readonly failed: number;
  readonly cancelled: number;
  readonly compensating: number;
  readonly stuck: number;
}

export interface WorkflowSnapshot {
  readonly configured: boolean;
  readonly backend: 'none' | 'demo' | 'sqlite' | 'postgres';
  readonly targetLabel: string;
  readonly signalEnabled: boolean;
  readonly signalUnavailableReason: string | null;
  readonly summary: WorkflowSummaryCounts;
  readonly executions: readonly WorkflowExecutionRow[];
  readonly loadedAt: number;
}

export interface WorkflowSignalResult {
  readonly executionId: string;
  readonly workflowName: string;
  readonly event: string;
  readonly recorded: boolean;
  readonly resumed: boolean;
  readonly jobId?: string;
  readonly note?: string;
}

/** CLI-side workflow store backend attached to TopTcpClient when workflow env/flags are set. */
export interface TopWorkflowBackend {
  fetchWorkflows(limit: number): Promise<WorkflowSnapshot>;
  fetchWorkflowDetail(executionId: string): Promise<WorkflowInspectData>;
  signalWorkflow(
    executionId: string,
    event: string,
    payload?: unknown
  ): Promise<WorkflowSignalResult>;
}
