/**
 * QueueEvents - BullMQ-style event listener
 */

import { EventEmitter } from 'node:events';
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
  private running = false;
  private closed = false;
  private unsubscribe: (() => void) | null = null;
  private subscription: TcpEventSubscription | null = null;
  private ready = false;
  private readonly queueKey: string;
  private readonly options: QueueEventsOptions;

  constructor(name: string, options: QueueEventsOptions = {}) {
    super();
    // Without `connection` this class falls back to embedded mode, so flat keys
    // are rejected unless the caller explicitly selected embedded mode.
    rejectLegacyConnectionOptions('QueueEvents', options, options.embedded === true);
    this.name = name;
    this.options = options;
    this.queueKey = (options.prefixKey ?? options.prefix ?? '') + name;
    if (options.autorun !== false) this.start();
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

    const brokerEventTypes = this.options.eventTypes?.length
      ? mapClientEventTypesToBroker(this.options.eventTypes)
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

    const embedded = this.options.embedded ?? this.options.connection === undefined;
    if (embedded) {
      this.unsubscribe = getSharedManager(this.options.dataPath).subscribe(handler);
      this.ready = true;
      return;
    }

    this.subscription = new TcpEventSubscription({
      connection: this.options.connection,
      queue: this.queueKey,
      eventTypes: brokerEventTypes,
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
    if (!this.running) return;
    if (!this.ready) throw new Error('QueueEvents is closed');
  }

  /** Disconnect from the event stream (alias for close()). */
  disconnect(): Promise<void> {
    this.close();
    return Promise.resolve();
  }

  /** Close the event listener and remove all listeners */
  close(): void {
    this.closed = true;
    this.running = false;
    this.ready = false;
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
