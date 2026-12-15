import type { EventType, JobEvent } from '../../domain/types/queue';
import { safeTimeout, type SafeTimer } from '../../shared/timers';
import type { ConnectionOptions } from '../types';
import { resolveToken } from '../resolveToken';
import { TcpClient } from '../tcpClient';

interface TcpEventSubscriptionOptions {
  connection?: ConnectionOptions;
  /**
   * Ask the broker for only these event types. A broker without the filter ignores it
   * and sends every type, so `onEvent` must still check the type it handles.
   */
  eventTypes?: readonly EventType[];
  /** Optional initial stream cursor (`'0-0'`, `<ts>-<seq>`, or `'$'`) sent on `SubscribeEvents`. */
  lastEventId?: string;
  onError: (error: Error) => void;
  onEvent: (event: JobEvent) => void;
  /** Called each time the stream subscribes again after a lost connection. */
  onResubscribed?: () => void;
  queue: string;
}

/** One dedicated TCP connection with one broker-side queue subscription. */
export class TcpEventSubscription {
  private readonly client: TcpClient;
  private readonly queue: string;
  private readonly eventTypes: readonly EventType[] | undefined;
  private readonly initialLastEventId: string | undefined;
  private latestEventId: string | undefined;
  private readonly onError: (error: Error) => void;
  private readonly onResubscribed: (() => void) | undefined;
  private closed = false;
  private ready = false;
  /** Whether any subscription succeeded, so a later one is a re-subscription. */
  private subscribedBefore = false;
  private generation = 0;
  private subscriptionPromise: Promise<void> | null = null;
  private retryTimer: SafeTimer | null = null;
  private retryDelayMs = 50;

  constructor(options: TcpEventSubscriptionOptions) {
    this.queue = options.queue;
    this.eventTypes = options.eventTypes;
    this.initialLastEventId = options.lastEventId;
    this.onError = options.onError;
    this.onResubscribed = options.onResubscribed;
    const connection = options.connection ?? {};
    this.client = new TcpClient({
      host: connection.host ?? 'localhost',
      port: connection.port ?? 6789,
      socketPath: connection.socketPath,
      token: resolveToken(connection.token) ?? '',
      tls: connection.tls ?? false,
      connectTimeout: connection.connectTimeout,
      autoReconnect: connection.autoReconnect,
      maxReconnectAttempts: connection.maxReconnectAttempts,
      reconnectDelay: connection.reconnectDelay,
      maxReconnectDelay: connection.maxReconnectDelay,
      pingInterval: connection.pingInterval ?? 30_000,
      maxPingFailures: connection.maxPingFailures,
      commandTimeout: connection.commandTimeout ?? 30_000,
      maxCommandTimeouts: connection.maxCommandTimeouts ?? 3,
      pipelining: connection.pipelining ?? true,
      maxInFlight: connection.maxInFlight ?? 100,
    });

    this.client.on('queueEvent', (event) => {
      if (this.closed || event.queue !== this.queue) return;
      if (typeof event.eventId === 'string' && event.eventId.length > 0) {
        this.latestEventId = event.eventId;
      }
      options.onEvent(event);
    });
    this.client.on('error', (error) => {
      if (!this.closed) this.onError(error);
    });
    this.client.on('disconnected', () => {
      if (this.closed) return;
      this.generation++;
      this.ready = false;
      this.subscriptionPromise = null;
      this.clearRetryTimer();
    });
    this.client.on('connected', () => {
      if (!this.closed) void this.ensureSubscribed().catch(() => undefined);
    });

    void this.ensureSubscribed().catch(() => undefined);
  }

  waitUntilReady(): Promise<void> {
    if (this.closed) return Promise.reject(new Error('Event subscription is closed'));
    if (this.ready && this.client.isConnected()) {
      return this.client.send({ cmd: 'Ping' }).then((reply) => {
        if (reply.ok !== true) throw new Error('Queue event connection is not ready');
      });
    }
    return this.ensureSubscribed();
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.generation++;
    const wasReady = this.ready;
    this.ready = false;
    this.subscriptionPromise = null;
    this.clearRetryTimer();
    if (wasReady && this.client.isConnected()) {
      void this.client.send({ cmd: 'UnsubscribeEvents' }).catch(() => undefined);
    }
    this.client.close();
  }

  private clearRetryTimer(): void {
    this.retryTimer?.clear();
    this.retryTimer = null;
  }

  private scheduleRetry(generation: number): void {
    if (this.closed || this.ready || generation !== this.generation || this.retryTimer) return;
    if (!this.client.isConnected()) return;
    const delay = this.retryDelayMs;
    this.retryDelayMs = Math.min(this.retryDelayMs * 2, 5_000);
    this.retryTimer = safeTimeout(() => {
      this.retryTimer = null;
      if (this.closed || this.ready || generation !== this.generation) return;
      if (!this.client.isConnected()) return;
      void this.ensureSubscribed().catch(() => undefined);
    }, delay);
  }

  private ensureSubscribed(): Promise<void> {
    if (this.closed) return Promise.reject(new Error('Event subscription is closed'));
    if (this.ready) return Promise.resolve();
    if (this.subscriptionPromise) return this.subscriptionPromise;

    const generation = this.generation;
    const replayFrom = this.subscribedBefore ? this.latestEventId : this.initialLastEventId;
    const operation = (this.client.isConnected() ? Promise.resolve() : this.client.connect())
      .then(() =>
        this.client.send({
          cmd: 'SubscribeEvents',
          queue: this.queue,
          ...(this.eventTypes ? { eventTypes: this.eventTypes } : {}),
          ...(replayFrom !== undefined ? { lastEventId: replayFrom } : {}),
        })
      )
      .then((reply) => {
        if (reply.ok !== true) {
          throw new Error(
            typeof reply.error === 'string' ? reply.error : 'Queue event subscription failed'
          );
        }
        if (this.closed || generation !== this.generation) {
          throw new Error('Event subscription changed while connecting');
        }
        this.ready = true;
        this.retryDelayMs = 50;
        this.clearRetryTimer();
        // Events sent while the connection was down are lost; listeners re-read.
        if (this.subscribedBefore) this.onResubscribed?.();
        this.subscribedBefore = true;
      });
    this.subscriptionPromise = operation;
    void operation.then(
      () => {
        if (this.subscriptionPromise === operation) this.subscriptionPromise = null;
      },
      (error: unknown) => {
        if (this.subscriptionPromise === operation) this.subscriptionPromise = null;
        if (!this.closed) {
          this.onError(error instanceof Error ? error : new Error(String(error)));
          // If the socket stayed open after a transient SubscribeEvents refusal/timeout,
          // schedule a bounded retry so events do not remain silently dead.
          this.scheduleRetry(generation);
        }
      }
    );
    return operation;
  }
}
