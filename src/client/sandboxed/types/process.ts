import type { Job as DomainJob } from '../../../domain/types/job';
import type { JobStreamReceipt, StreamChunkOptions } from '../../../domain/types/jobStream';
import type { SafeTimer } from '../../../shared/timers';
import type {
  ChangePriorityOpts,
  FlowEntry,
  GetDependenciesOpts,
  JobDependencies,
  JobDependenciesCount,
  JobJson,
  JobJsonRaw,
  JobJsonSandbox,
  JobStateType,
  MoveToDelayedOpts,
  RemoveJobOpts,
  RetryJobOpts,
} from '../../types/job';
import type { JobOptions } from '../../types/options';
import type { ActiveConsumerSpan } from '../../telemetryHelpers';

/**
 * The pool only posts jobs to and terminates a sandbox thread: Bun's Web Worker
 * here, a worker_threads adapter in bunqueue-client. Portable types keep the
 * published declarations free of Bun and DOM globals.
 */
export interface SandboxThread {
  postMessage(message: unknown): void;
  terminate(force?: boolean): unknown;
}

export type SandboxManualOutcome =
  | { readonly kind: 'transitioned' }
  | { readonly kind: 'completed'; readonly value: unknown }
  | { readonly kind: 'failed'; readonly error: Error };

export interface WorkerProcess {
  worker: SandboxThread;
  busy: boolean;
  currentJob: DomainJob | null;
  currentToken: string | null;
  /** Total thread respawns for this slot (reported in `getStats().restarts`). */
  restarts: number;
  /** Consecutive unplanned crashes since the last healthy completion (checked against `maxRestarts`). */
  consecutiveCrashes?: number;
  /** The per-job timeout armed for `currentJob`; cancel it with `clear()`. */
  timeoutId: SafeTimer | null;
  /** Optional worker-side TTL timer armed when shorter than `effectiveTimeout`. */
  ttlTimer?: SafeTimer | null;
  /** Bounded grace timer armed after TTL cooperative abort before hard termination. */
  ttlGraceTimer?: SafeTimer | null;
  /** Set once worker-side TTL expires for the current delivery (prevents late ACK). */
  ttlError?: string;
  lastIdleAt: number;
  /** Not running: recycled while idle, terminated by its job timeout, or crashed. */
  terminated: boolean;
  /** The thread's death was handled (its job failed, a restart decided); once only. */
  crashed: boolean;
  /** Crashed beyond the restart budget: never respawned and never given a job. */
  retired: boolean;
  /** In-flight ordered IPC chain (progress/log/stream) awaited before ACK/FAIL. */
  pendingIpc?: Promise<void>;
  /** Concurrent non-ordered RPC promises awaited before ACK/FAIL. */
  pendingRpc?: Set<Promise<void>>;
  /** True while this delivery's IPC flush + ACK/FAIL outcome is settling (keeps lease renewable). */
  settling?: boolean;
  /** True only while terminal ACK/FAIL/control-flow is on the wire (suppresses ambiguous stale HB). */
  outcomeInFlight?: boolean;
  /** True after the `'job'` IPC frame was posted to the thread (guards pre-dispatch cancelJob). */
  dispatched?: boolean;
  /** Monotonic per-delivery sequence number matching `'job'` and `'abort'` IPC frames. */
  deliveryId?: number;
  /** Count of in-flight manual transition RPCs (`moveTo*`/`discard`/`rateLimitGroup`). */
  manualTransitionInFlight?: number;
  /** True when queued pre-timeout IPC frames must be skipped without blocking timeout settlement. */
  ipcCancelled?: boolean;
  /** Set when the processor manually transitioned/completed/failed the job via RPC. */
  manualOutcome?: SandboxManualOutcome;
  /** True when dynamic concurrency scale-down marked this slot for retirement after current job. */
  excess?: boolean;
  /** Set once a definitive lease-renewal rejection was emitted for the current delivery. */
  lockLost?: boolean;
  /**
   * Spawned, its processor module still loading: given no job until the thread posts
   * `ready`. A message reaching a thread before then could be lost. Unset = loaded.
   */
  loading?: boolean;
  /** One-shot `ConcurrencyPool` lease held while this slot processes its current job. */
  poolRelease?: (() => void) | null;
  /** Active OpenTelemetry consumer span handle for the current delivery, if enabled. */
  telemetrySpan?: ActiveConsumerSpan | null;
}

export type SandboxControlFlowKind = 'delayed' | 'rateLimit' | 'waiting' | 'waitingChildren';

export interface SerializedSandboxJob {
  id: string;
  name: string;
  data: unknown;
  queue: string;
  queueName: string;
  prefix: string;
  queueQualifiedName: string;
  attempts: number;
  attemptsMade: number;
  attemptsStarted: number;
  opts: Record<string, unknown>;
  token?: string;
  timestamp: number;
  progress?: number | object;
  delay: number;
  priority: number;
  parent?: { id: string; queueQualifiedName: string };
  parentKey?: string;
  parentId?: string;
  processedBy?: string;
  stalledCounter: number;
  processedOn?: number;
  finishedOn?: number;
  deduplicationId?: string;
  debounceId?: string;
  repeatJobKey?: string;
  gid?: string;
  deferredFailure?: string;
  stacktrace: string[] | null;
  returnvalue: unknown;
  returnValue?: unknown;
  failedReason?: string;
}

/** Public job interface passed to sandboxed worker processors. */
export interface SandboxedJob<T = unknown, R = unknown, N extends string = string> {
  id: string;
  name: N;
  data: T;
  queue: string;
  queueName: string;
  prefix: string;
  queueQualifiedName: string;
  attempts: number;
  attemptsMade: number;
  attemptsStarted: number;
  opts: JobOptions;
  token?: string;
  timestamp: number;
  delay: number;
  priority: number;
  parent?: { id: string; queueQualifiedName: string };
  parentKey?: string;
  parentId?: string;
  processedBy?: string;
  stalledCounter: number;
  processedOn?: number;
  finishedOn?: number;
  deduplicationId?: string;
  debounceId?: string;
  repeatJobKey?: string;
  gid?: string;
  deferredFailure?: string;
  stacktrace: string[] | null;
  returnvalue?: R;
  returnValue?: R;
  failedReason?: string;
  progress(value: number | object): void;
  updateProgress(value: number | object): Promise<void>;
  log(message: string): Promise<void>;
  stream(data: unknown, opts?: StreamChunkOptions): Promise<JobStreamReceipt>;
  updateData(data: T): Promise<void>;
  extendLock(token: string, duration: number): Promise<number>;
  getState(): Promise<JobStateType>;
  isWaiting(): Promise<boolean>;
  isActive(): Promise<boolean>;
  isDelayed(): Promise<boolean>;
  isCompleted(): Promise<boolean>;
  isFailed(): Promise<boolean>;
  isWaitingChildren(): Promise<boolean>;
  getChildrenValues<ChildR = unknown>(): Promise<Record<string, ChildR>>;
  getFailedChildrenValues(): Promise<Record<string, string>>;
  getIgnoredChildrenFailures(): Promise<Record<string, string>>;
  getDependencies(opts?: GetDependenciesOpts): Promise<JobDependencies>;
  getDependenciesCount(opts?: GetDependenciesOpts): Promise<JobDependenciesCount>;
  moveToDelayed(timestamp: number, token?: string, opts?: MoveToDelayedOpts): Promise<void>;
  moveToWait(token?: string): Promise<boolean>;
  moveToWaitingChildren(
    token?: string,
    opts?: { child?: { id: string; queue: string } }
  ): Promise<boolean>;
  moveToCompleted(returnValue: unknown, token?: string): Promise<unknown>;
  moveToFailed(error: Error, token?: string): Promise<void>;
  discard(): void;
  changeDelay(delay: number): Promise<void>;
  changePriority(opts: ChangePriorityOpts): Promise<void>;
  promote(): Promise<void>;
  remove(opts?: RemoveJobOpts): Promise<void>;
  retry(state?: 'completed' | 'failed', opts?: RetryJobOpts): Promise<void>;
  clearLogs(keepLogs?: number): Promise<void>;
  removeChildDependency(): Promise<boolean>;
  removeDeduplicationKey(): Promise<boolean>;
  removeUnprocessedChildren(): Promise<void>;
  toJSON(): Promise<JobJson<T, R, N>>;
  asJSON(): Promise<JobJsonRaw>;
  asJSONSandbox(): Promise<JobJsonSandbox<T, R, N>>;
  toFlowEntry(parentKeyOpts?: Record<string, unknown>): FlowEntry;
  fail(error: string | Error): void;
}

export type IPCRequest =
  | { type: 'job'; job: SerializedSandboxJob; deliveryId?: number; abortedReason?: string }
  | {
      type: 'rpc-result';
      callId: number;
      ok: boolean;
      value?: unknown;
      error?: string;
      errorName?: string;
    }
  | { type: 'abort'; jobId: string; deliveryId?: number; reason: string };

export interface IPCResponse {
  type: 'result' | 'error' | 'progress' | 'log' | 'stream' | 'fail' | 'ready' | 'rpc';
  jobId?: string;
  callId?: number;
  method?: string;
  args?: unknown[];
  result?: unknown;
  error?: string;
  errorName?: string;
  stack?: string;
  unrecoverable?: boolean;
  controlFlow?: SandboxControlFlowKind;
  /** What the processor passed to `job.progress()`: a number, or a BullMQ-style object. */
  progress?: unknown;
  message?: string;
  data?: unknown;
  event?: string;
}
