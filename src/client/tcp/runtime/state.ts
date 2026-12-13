import { EventEmitter } from 'node:events';
import { CoalescedTimeoutPool } from '../../../shared/deadlineTimer';
import { CommandQueue } from '../connection';
import { HealthTracker } from '../health';
import { resolveConnectionOptions } from '../options';
import { ReconnectManager } from '../reconnect';
import {
  defineRedactedSummary,
  protectConnectionOptions,
  sanitizeConnectionOptions,
} from '../secretOptions';
import type { ConnectionOptions, SocketWrapper } from '../types';
import type { JobEvent } from '../../../domain/types/queue';
import type { JobStreamChunk, JobStreamEndEvent } from '../../../domain/types/jobStream';

/** Shared TCP client state and event contract. */
export class TcpClientState extends EventEmitter {
  on(
    event: 'connected' | 'disconnected' | 'maxReconnectAttemptsReached',
    listener: () => void
  ): this;
  on(event: 'reconnecting', listener: (data: { attempt: number; delay: number }) => void): this;
  on(event: 'error', listener: (error: Error) => void): this;
  on(event: 'warning', listener: (data: { type: string; reqId?: string }) => void): this;
  on(event: 'queueEvent', listener: (event: JobEvent) => void): this;
  on(
    event: 'jobStreamChunk',
    listener: (frame: { readonly jobId: string; readonly chunk: JobStreamChunk }) => void
  ): this;
  on(event: 'jobStreamEnd', listener: (frame: JobStreamEndEvent) => void): this;
  on(
    event: 'health',
    listener: (data: { type: string; latency?: number; reason?: string }) => void
  ): this;
  on(event: string, listener: (...args: any[]) => void): this {
    return super.on(event, listener);
  }

  once(
    event: 'connected' | 'disconnected' | 'maxReconnectAttemptsReached',
    listener: () => void
  ): this;
  once(event: 'reconnecting', listener: (data: { attempt: number; delay: number }) => void): this;
  once(event: 'error', listener: (error: Error) => void): this;
  once(event: 'warning', listener: (data: { type: string; reqId?: string }) => void): this;
  once(event: 'queueEvent', listener: (event: JobEvent) => void): this;
  once(
    event: 'jobStreamChunk',
    listener: (frame: { readonly jobId: string; readonly chunk: JobStreamChunk }) => void
  ): this;
  once(event: 'jobStreamEnd', listener: (frame: JobStreamEndEvent) => void): this;
  once(
    event: 'health',
    listener: (data: { type: string; latency?: number; reason?: string }) => void
  ): this;
  once(event: string, listener: (...args: any[]) => void): this {
    return super.once(event, listener);
  }

  protected socket: SocketWrapper | null = null;
  protected connected = false;
  protected connecting = false;
  /**
   * Which socket is current. Bumped when an attempt starts, by close() and when a
   * forced reconnect retires the socket: events of an older socket are ignored, and an
   * attempt that finishes after its generation was retired closes its socket and fails
   * instead of taking over (close() and a newer attempt always win).
   */
  protected generation = 0;
  /** Callers of connect() waiting on the attempt in flight; close() rejects them. */
  protected readonly connectWaiters = new Set<(error: Error) => void>();
  protected readonly options: Required<ConnectionOptions>;
  protected readonly health: HealthTracker;
  protected readonly reconnect: ReconnectManager;
  protected readonly commands: CommandQueue;
  protected readonly deadlineTimers = new CoalescedTimeoutPool();
  protected reqIdCounter = 0;

  constructor(options: Partial<ConnectionOptions> = {}) {
    super();
    // Throws on an invalid duration or limit, before any timer can be armed with it;
    // `undefined` keeps the default (spreading it would have replaced the default).
    this.options = protectConnectionOptions(resolveConnectionOptions('TcpClient', options));
    this.commands = new CommandQueue();
    this.health = new HealthTracker({
      pingInterval: this.options.pingInterval,
      maxPingFailures: this.options.maxPingFailures,
      maxCommandTimeouts: this.options.maxCommandTimeouts,
    });
    this.reconnect = new ReconnectManager({
      maxReconnectAttempts: this.options.maxReconnectAttempts,
      reconnectDelay: this.options.reconnectDelay,
      maxReconnectDelay: this.options.maxReconnectDelay,
      autoReconnect: this.options.autoReconnect,
    });

    this.reconnect.on('reconnecting', (data) => this.safeEmit('reconnecting', data));
    this.reconnect.on('maxReconnectAttemptsReached', () => {
      this.safeEmit('maxReconnectAttemptsReached');
      this.commands.rejectAll(new Error('Max reconnection attempts reached'));
    });
  }

  /** Emit to each listener independently so one throwing observer cannot starve siblings or waiters. */
  protected safeEmit(event: string, ...args: unknown[]): void {
    const listeners = this.rawListeners(event);
    for (let i = 0; i < listeners.length; i++) {
      try {
        (listeners[i] as (...params: unknown[]) => void).apply(this, args);
      } catch {
        // User listener errors must not abort sibling listeners, waiters, or reconnect state.
      }
    }
  }
}

defineRedactedSummary(TcpClientState.prototype, (client) => {
  const internal = client as unknown as {
    connected: boolean;
    connecting: boolean;
    reconnect: ReconnectManager;
    options: Record<string, unknown>;
  };
  return {
    connected: internal.connected,
    connecting: internal.connecting,
    closed: internal.reconnect.isClosed(),
    options: sanitizeConnectionOptions(internal.options),
  };
});
