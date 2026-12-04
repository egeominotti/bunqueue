import type { SafeTimer } from '../../../shared/timers';

export interface PendingCommand {
  id: number;
  reqId: string;
  command: Record<string, unknown>;
  resolve: (value: Record<string, unknown>) => void;
  reject: (error: Error) => void;
  /** The command's timeout timer (`safeTimeout`); cancel it with `timeout.clear()`. */
  timeout: SafeTimer;
  /** This command's own timeout in ms; the connection's `commandTimeout` when absent. */
  timeoutMs?: number;
  /** Internal health-check pings count toward ping failures, not command timeouts. */
  skipTimeoutThreshold?: boolean;
  promise?: Promise<Record<string, unknown>>;
}

/** Per-command options for `TcpClient.send` and `TcpConnectionPool.send`. */
export interface SendOptions {
  /**
   * Timeout for this command in ms, replacing the connection's `commandTimeout`.
   * Long-poll commands such as WaitJob, which the broker holds on purpose, use it
   * so that the hold is not reported as a timeout. Only a positive finite value
   * applies (any length, above 2^31 - 1 ms included); anything else keeps the default.
   */
  timeout?: number;
  /**
   * Lower bound for the command timeout in ms. When set without `timeout`, the
   * effective deadline is `Math.max(connection.commandTimeout, minTimeout)` so
   * long-poll commands keep headroom without shrinking a larger user timeout.
   */
  minTimeout?: number;
  /** Internal flag for health-check pings to avoid double-counting command timeouts. */
  skipTimeoutThreshold?: boolean;
}
