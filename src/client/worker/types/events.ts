import type { Job } from '../../types';

export interface LocksRenewedEvent {
  count: number;
  jobIds: string[];
}

export interface WorkerEventMap<T = unknown, R = unknown> {
  ready: () => void;
  drained: () => void;
  closed: () => void;
  closing: (msg: string) => void;
  paused: () => void;
  resumed: () => void;
  active: (job: Job<T>) => void;
  completed: (job: Job<T>, result: R) => void;
  failed: (job: Job<T>, error: Error) => void;
  progress: (job: Job<T> | null, progress: number) => void;
  stalled: (jobId: string, reason: string) => void;
  error: (error: Error) => void;
  cancelled: (data: { jobId: string; reason: string }) => void;
  log: (job: Job<T>, message: string) => void;
  lockRenewalFailed: (jobIds: string[]) => void;
  locksRenewed: (data: LocksRenewedEvent) => void;
}
