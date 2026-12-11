import type { Job } from '../../types';

export interface LocksRenewedEvent {
  count: number;
  jobIds: string[];
}

export interface WorkerEventMap<T = unknown, R = unknown, N extends string = string> {
  ready: () => void;
  drained: () => void;
  closed: () => void;
  closing: (msg: string) => void;
  paused: () => void;
  resumed: () => void;
  active: (job: Job<T, unknown, N>) => void;
  completed: (job: Job<T, unknown, N>, result: R) => void;
  failed: (job: Job<T, unknown, N>, error: Error) => void;
  progress: (job: Job<T, unknown, N> | null, progress: number) => void;
  stalled: (jobId: string, reason: string) => void;
  error: (error: Error) => void;
  cancelled: (data: { jobId: string; reason: string }) => void;
  log: (job: Job<T, unknown, N>, message: string) => void;
  lockRenewalFailed: (jobIds: string[]) => void;
  locksRenewed: (data: LocksRenewedEvent) => void;
}
