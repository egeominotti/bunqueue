import type { Job as DomainJob } from '../../../domain/types/job';
import type { SafeTimer } from '../../../shared/timers';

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
}

export type SandboxControlFlowKind = 'delayed' | 'rateLimit' | 'waiting' | 'waitingChildren';

export interface SerializedSandboxJob {
  id: string;
  name: string;
  data: unknown;
  queue: string;
  queueName: string;
  attempts: number;
  attemptsMade: number;
  attemptsStarted: number;
  opts: Record<string, unknown>;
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
  deduplicationId?: string;
  repeatJobKey?: string;
  stacktrace: string[] | null;
  returnvalue: unknown;
  failedReason?: string;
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
