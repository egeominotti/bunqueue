/**
 * QueueEvents - BullMQ-style event listener
 */

import { EventEmitter } from 'node:events';
import { resolvePrefixKey } from './jobPrefix';
import { rejectLegacyConnectionOptions } from './legacyConnectionOptions';
import { getSharedManager } from './manager';
import type { JobEvent } from '../domain/types/queue';
import { TcpEventSubscription } from './queue-events/tcpSubscription';
import { signalEventStream } from './queue-events/streamSignals';
import {
  dispatchQueueEvent,
  mapClientEventTypesToBroker,
  type QueueEventsListenerMap,
} from './queue-events/dispatch';
import type { QueueEventsOptions } from './types/events';
import type { Span, SpanKind } from './telemetry';
import { trace as traceWithTelemetry } from './telemetryTrace';

export type {
  ActiveEvent,
  AddedEvent,
  CleanedEvent,
  CompletedEvent,
  DeduplicatedEvent,
  DelayedEvent,
  DrainedEvent,
  DuplicatedEvent,
  FailedEvent,
  GroupsPausedEvent,
  GroupsResumedEvent,
  ProgressEvent,
  QueueEventsOptions,
  RemovedEvent,
  RetriedEvent,
  RetriesExhaustedEvent,
  StalledEvent,
  WaitingChildrenEvent,
  WaitingEvent,
} from './types/events';

/**
 * QueueEvents class for listening to queue events without processing jobs.
 *
 * @template R - Type of the job result (for 'completed' event)
 * @template P - Type of the progress data (for 'progress' event)
 */
export class QueueEvents<R = unknown, P = unknown> extends EventEmitter {
  readonly name: string;
  readonly opts: QueueEventsOptions;
  private running = false;
  private closed = false;
  private _closing: Promise<void> | undefined;
  private unsubscribe: (() => void) | null = null;
  private subscription: TcpEventSubscription | null = null;
  private replayPromise: Promise<void> | null = null;
  private ready = false;
  private readonly prefixKey: string;
  private readonly queueKey: string;

  constructor(name: string, options: QueueEventsOptions = {}) {
    super();
    // Without `connection` this class falls back to embedded mode, so flat keys
    // are rejected unless the caller explicitly selected embedded mode.
    rejectLegacyConnectionOptions('QueueEvents', options, options.embedded === true);
    this.name = name;
    this.opts = options;
    this.prefixKey = resolvePrefixKey(options);
    this.queueKey = this.prefixKey + name;
    if (options.autorun !== false) this.start();
  }

  /** Fully qualified queue name (`<prefix>:<name>`). */
  get qualifiedName(): string {
    const prefix = this.prefixKey.replace(/:+$/, '');
    return `${prefix || 'bull'}:${this.name}`;
  }

  /** Promise settled once this instance has begun closing, or `undefined` while open. */
  get closing(): Promise<void> | undefined {
    return this._closing;
  }

  /** Whether this QueueEvents instance has been closed. */
  get isClosed(): boolean {
    return this.closed;
  }

  /** Wrap `callback` in a fault-isolated telemetry span scoped to this queue. */
  trace<U>(
    spanKind: SpanKind,
    operation: string,
    destination: string,
    callback: (span?: Span, dstPropagationMetadata?: string) => U | Promise<U>,
    srcPropagationMetadata?: string
  ): Promise<U> {
    return traceWithTelemetry(
      this.opts.telemetry,
      spanKind,
      this.name,
      operation,
      destination,
      callback,
      srcPropagationMetadata
    );
  }

  /** Start listening when constructed with `{ autorun: false }` (BullMQ v5). */
  async run(): Promise<void> {
    if (this.closed) throw new Error('QueueEvents is closed');
    if (this.running) throw new Error('Queue Events is already running.');
    this.start();
    await this.waitUntilReady();
  }

  on<K extends keyof QueueEventsListenerMap<R, P>>(
    event: K,
    listener: QueueEventsListenerMap<R, P>[K]
  ): this;
  on(event: string, listener: (...args: any[]) => void): this;
  on(event: string, listener: (...args: any[]) => void): this {
    return super.on(event, listener);
  }

  once<K extends keyof QueueEventsListenerMap<R, P>>(
    event: K,
    listener: QueueEventsListenerMap<R, P>[K]
  ): this;
  once(event: string, listener: (...args: any[]) => void): this;
  once(event: string, listener: (...args: any[]) => void): this {
    return super.once(event, listener);
  }

  off<K extends keyof QueueEventsListenerMap<R, P>>(
    event: K,
    listener: QueueEventsListenerMap<R, P>[K]
  ): this;
  off(event: string, listener: (...args: any[]) => void): this;
  off(event: string, listener: (...args: any[]) => void): this {
    return super.off(event, listener);
  }

  private start(): void {
    if (this.running || this.unsubscribe || this.subscription) return;
    this.running = true;

    const brokerEventTypes = this.opts.eventTypes?.length
      ? mapClientEventTypesToBroker(this.opts.eventTypes)
      : undefined;
    const allowed = brokerEventTypes ? new Set<string>(brokerEventTypes) : null;
    const handler = (event: JobEvent) => {
      try {
        if (event.queue !== this.queueKey) return;
        if (allowed && !allowed.has(event.eventType)) return;
        dispatchQueueEvent(this, event);
      } catch (err) {
        this.emitTransportError(err instanceof Error ? err : new Error(String(err)));
      }
    };

    const embedded = this.opts.embedded ?? this.opts.connection === undefined;
    if (embedded) {
      const manager = getSharedManager(this.opts.dataPath);
      const lastEventId = this.opts.lastEventId;
      if (lastEventId !== undefined && lastEventId !== '$') {
        let replaying = true;
        const pendingLive: JobEvent[] = [];
        this.unsubscribe = manager.subscribe((event) => {
          if (replaying) {
            if (event.queue === this.queueKey) pendingLive.push(event);
            return;
          }
          handler(event);
        });
        const buffered = manager.getEventsSince(this.queueKey, lastEventId);
        this.ready = true;
        this.replayPromise = new Promise<void>((resolve) => {
          queueMicrotask(() => {
            try {
              if (this.closed) return;
              const seenIds = new Set<string>();
              for (const entry of buffered) {
                if (this.closed) return;
                seenIds.add(entry.id);
                if (entry.event.eventId) seenIds.add(entry.event.eventId);
                handler(entry.event);
              }
              for (const liveEvent of pendingLive) {
                if (this.closed) return;
                if (liveEvent.eventId && seenIds.has(liveEvent.eventId)) continue;
                if (liveEvent.eventId) seenIds.add(liveEvent.eventId);
                handler(liveEvent);
              }
            } finally {
              pendingLive.length = 0;
              replaying = false;
              resolve();
            }
          });
        });
        return;
      }
      this.unsubscribe = manager.subscribe(handler);
      this.ready = true;
      return;
    }

    this.subscription = new TcpEventSubscription({
      connection: this.opts.connection,
      queue: this.queueKey,
      eventTypes: brokerEventTypes,
      lastEventId: this.opts.lastEventId,
      onEvent: handler,
      onError: (error) => this.emitTransportError(error),
      onResubscribed: () => signalEventStream(this, 'resubscribed'),
    });
  }

  private emitTransportError(error: Error): void {
    if (this.listenerCount('error') > 0) this.emit('error', error);
  }

  /** Emit an error event (can be called externally) */
  emitError(error: Error): void {
    this.emit('error', error);
  }

  /** Wait until QueueEvents is ready to receive events (BullMQ v5 compatible). */
  async waitUntilReady(): Promise<void> {
    if (this.closed) throw new Error('QueueEvents is closed');
    if (this.subscription) {
      await this.subscription.waitUntilReady();
      if (this.closed) throw new Error('QueueEvents is closed');
      this.ready = true;
      return;
    }
    if (this.replayPromise) {
      await this.replayPromise;
      if (this.closed) throw new Error('QueueEvents is closed');
      return;
    }
    if (!this.running) return;
    if (!this.ready) throw new Error('QueueEvents is closed');
  }

  /** Disconnect from the event stream (alias for close()). */
  disconnect(): Promise<void> {
    this.close();
    return this._closing ?? Promise.resolve();
  }

  /** Close the event listener and remove all listeners */
  close(): void {
    this._closing ??= Promise.resolve();
    this.closed = true;
    this.running = false;
    this.ready = false;
    this.replayPromise = null;
    if (this.unsubscribe) {
      this.unsubscribe();
      this.unsubscribe = null;
    }
    this.subscription?.close();
    this.subscription = null;
    this.removeAllListeners();
    signalEventStream(this, 'closed');
  }
}
