import type { KeepJobsPolicy } from '../../../domain/types/jobs/retention';

export interface PendingAck {
  id: string;
  result: unknown;
  token?: string;
  removeOnComplete?: KeepJobsPolicy;
  resolve: (applied: boolean) => void;
  reject: (error: Error) => void;
}

export interface TcpConnection {
  send: (
    command: Record<string, unknown>,
    options?: { timeout?: number; minTimeout?: number }
  ) => Promise<Record<string, unknown>>;
}
