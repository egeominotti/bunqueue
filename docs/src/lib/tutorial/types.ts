export type TutorialJobState = 'waiting' | 'delayed' | 'active' | 'completed' | 'dlq';
export type TutorialLogLevel = 'log' | 'info' | 'warn' | 'error';
export type HighlightTokenKind =
  'plain' | 'keyword' | 'string' | 'number' | 'comment' | 'type' | 'fn' | 'op';

export interface TutorialJobView {
  id: string;
  queue: string;
  name: string;
  state: TutorialJobState;
  priority: number;
  attemptsMade: number;
  maxAttempts: number;
  progress: number;
  groupId?: string;
  tags: string[];
  weight: number;
  delay?: number;
  processedBy?: string;
  result?: unknown;
  failedReason?: string;
  logs: string[];
}

export interface TutorialLogEntry {
  level: TutorialLogLevel;
  timeMs: number;
  message: string;
}

export interface TutorialWorkflowStepView {
  name: string;
  status: 'pending' | 'running' | 'completed' | 'failed' | 'compensated' | 'waiting';
  result?: unknown;
  error?: string;
}

export interface TutorialWorkflowView {
  id: string;
  workflowName: string;
  state: 'running' | 'waiting' | 'completed' | 'failed' | 'compensating' | 'cancelled';
  steps: TutorialWorkflowStepView[];
  signals: Record<string, unknown>;
  waitingFor?: string;
  failureReason?: string;
  rollbackStatus?: 'completed' | 'failed' | 'not-applicable';
}

export interface TutorialSnapshot {
  jobs: TutorialJobView[];
  logs: TutorialLogEntry[];
  streams: Record<string, string[]>;
  workflows: TutorialWorkflowView[];
  events: string[];
}

export interface TutorialRunResult {
  ok: boolean;
  error: string | null;
  durationMs: number;
  snapshot: TutorialSnapshot;
  passed: boolean;
  checkMessage: string;
}

export interface TutorialLesson {
  id: string;
  number: number;
  chapter: string;
  title: string;
  summary: string;
  explanation: string;
  assignment: string;
  hint: string;
  starterCode: string;
  solutionCode: string;
  verify: (ctx: TutorialRunResult) => { passed: boolean; message: string };
}

export interface TutorialChapter {
  id: string;
  title: string;
  lessons: number[];
}

export interface HighlightToken {
  kind: HighlightTokenKind;
  text: string;
}

export interface TutorialRunOptions {
  timeoutMs?: number;
  onSnapshot?: (snapshot: TutorialSnapshot) => void;
}

export interface TutorialJobOptions {
  priority?: number;
  delay?: number;
  attempts?: number;
  backoff?: number | { type?: 'fixed' | 'exponential'; delay: number };
  jobId?: string;
  groupId?: string | number;
  group?: { id: string | number };
  tags?: string[];
  weight?: number;
  deduplication?: { id: string; ttl?: number };
  repeat?: { every?: number; pattern?: string; limit?: number; immediately?: boolean };
}

export interface TutorialWorkerOptions {
  name?: string;
  concurrency?: number;
  tags?: readonly string[];
  minWaitMs?: number;
  minWaiting?: number;
  group?: { concurrency?: number };
  embedded?: boolean;
}

export interface TutorialStreamChunk {
  seq: number;
  event: string;
  data: unknown;
  timestamp: number;
}

export type TutorialStreamEvent =
  | ({ type: 'chunk' } & TutorialStreamChunk)
  | { type: 'done'; jobId: string; state: string; result?: unknown; error?: string };

export interface TutorialJobHandle<T = unknown> {
  id: string;
  name: string;
  queueName: string;
  data: T;
  opts: TutorialJobOptions;
  attemptsMade: number;
  progress: number;
  logs: string[];
  processedBy?: string;
  priority: number;
  groupId?: string;
  tags: string[];
  weight: number;
  returnvalue?: unknown;
  failedReason?: string;
  updateProgress(n: number): Promise<void>;
  log(msg: string): Promise<void>;
  stream(data: unknown, opts?: { event?: string }): Promise<TutorialStreamChunk>;
  getChildrenValues<R = unknown>(): Promise<Record<string, R>>;
  waitUntilFinished(): Promise<unknown>;
}

export interface TutorialClock {
  setT(fn: () => void, ms: number): ReturnType<typeof setTimeout>;
  setI(fn: () => void, ms: number): ReturnType<typeof setInterval>;
  clear(id?: unknown): void;
  disposed(): boolean;
  now(): number;
}
