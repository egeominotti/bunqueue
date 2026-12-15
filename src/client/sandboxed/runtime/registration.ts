import { safeHostname } from '../../../shared/hostname';
import type { EventEmitter } from 'node:events';
import { EventType } from '../../../domain/types/queue';
import { safeInterval, type SafeTimer } from '../../../shared/timers';
import { getSharedManager, type SharedManager } from '../../manager';
import { TcpEventSubscription } from '../../queue-events/tcpSubscription';
import { isClientClosedError } from '../../tcp/errors';
import { sendOnPrimaryConnection, subscribePrimaryLifecycle } from '../../tcp/poolControl';
import type { TcpConnectionPool } from '../../tcpPool';
import type { ConnectionOptions } from '../../types';
import { safeEmitWorkerEvent } from '../../worker/safeEmit';

export interface SandboxedRegistrationDeps {
  readonly emitter: EventEmitter;
  readonly workerId: string;
  readonly queueKey: string;
  readonly getWorkerName: () => string;
  readonly getConcurrency: () => number;
  readonly getHeartbeatInterval: () => number;
  readonly getSkipStalledCheck: () => boolean;
  readonly getTcp: () => TcpConnectionPool | null;
  readonly getConnection: () => ConnectionOptions | undefined;
  readonly getCustomManager: () => SharedManager | null;
  readonly getCounts: () => { activeJobs: number; processed: number; failed: number };
  readonly isStopping: () => boolean;
  readonly onError: (error: Error) => void;
}

/**
 * Manages broker worker registration (`RegisterWorker` / `UnregisterWorker`),
 * periodic worker `Heartbeat` stats reporting (`bunqueue top` / Dashboard / Prometheus),
 * and queue-scoped `stalled` event subscriptions for `SandboxedWorker`.
 */
export class SandboxedRegistration {
  private epoch = 0;
  private registered = false;
  private registerGeneration = 0;
  private registeringGeneration = -1;
  private wantsRegistration = false;
  private heartbeatTimer: SafeTimer | null = null;
  private heartbeatInFlight = false;
  private reconnectUnsubscribe: (() => void) | null = null;
  private stalledUnsubscribe: (() => void) | null = null;
  private stalledSubscription: TcpEventSubscription | null = null;
  private startedAt = Date.now();

  constructor(private readonly deps: SandboxedRegistrationDeps) {}

  start(): void {
    const epoch = ++this.epoch;
    this.startedAt = Date.now();
    this.wantsRegistration = true;
    const tcp = this.deps.getTcp();
    if (!tcp) {
      this.registerEmbedded();
    } else {
      this.reconnectUnsubscribe?.();
      this.registerGeneration++;
      this.registeringGeneration = -1;
      this.reconnectUnsubscribe = subscribePrimaryLifecycle(tcp, {
        onConnected: () => {
          if (epoch !== this.epoch || !this.wantsRegistration || this.deps.isStopping()) return;
          if (!this.registered && this.registeringGeneration === this.registerGeneration) return;
          this.registerGeneration++;
          this.registered = false;
          this.registerTcp(epoch);
        },
        onDisconnected: () => {
          if (epoch !== this.epoch) return;
          this.registerGeneration++;
          this.registered = false;
        },
      });
      this.registerTcp(epoch);
    }
    this.startHeartbeat(epoch);
    if (!this.deps.getSkipStalledCheck() && !this.stalledUnsubscribe) {
      this.subscribeStalled();
    }
  }

  async waitForStalledReady(): Promise<void> {
    if (this.stalledSubscription) await this.stalledSubscription.waitUntilReady();
  }

  async stop(): Promise<void> {
    this.epoch++;
    this.wantsRegistration = false;
    this.reconnectUnsubscribe?.();
    this.reconnectUnsubscribe = null;
    this.heartbeatTimer?.clear();
    this.heartbeatTimer = null;
    if (this.stalledUnsubscribe) {
      this.stalledUnsubscribe();
      this.stalledUnsubscribe = null;
    }
    if (!this.registered) return;
    this.registered = false;
    const tcp = this.deps.getTcp();
    if (!tcp) {
      const manager = this.deps.getCustomManager() ?? getSharedManager();
      manager.unregisterWorker?.(this.deps.workerId);
      return;
    }
    await this.sendUnregisterTcp(tcp);
  }

  private async sendUnregisterTcp(tcp: TcpConnectionPool): Promise<void> {
    try {
      await sendOnPrimaryConnection(tcp, { cmd: 'UnregisterWorker', workerId: this.deps.workerId });
    } catch {
      // Best-effort unregister; broker cleans up via stale worker timeout.
    }
  }

  private registerEmbedded(): void {
    if (this.registered) return;
    const manager = this.deps.getCustomManager() ?? getSharedManager();
    if (typeof manager.registerWorker !== 'function') return;
    manager.registerWorker(
      this.deps.getWorkerName(),
      [this.deps.queueKey],
      this.deps.getConcurrency(),
      {
        workerId: this.deps.workerId,
        hostname: safeHostname(),
        pid: process.pid,
        startedAt: this.startedAt,
      }
    );
    this.registered = true;
  }

  private registerTcp(epoch: number): void {
    const tcp = this.deps.getTcp();
    const gen = this.registerGeneration;
    if (!tcp || this.registered || this.registeringGeneration === gen) return;
    this.registeringGeneration = gen;
    void sendOnPrimaryConnection(tcp, {
      cmd: 'RegisterWorker',
      name: this.deps.getWorkerName(),
      queues: [this.deps.queueKey],
      concurrency: this.deps.getConcurrency(),
      workerId: this.deps.workerId,
      hostname: safeHostname(),
      pid: process.pid,
      startedAt: this.startedAt,
    })
      .then((res) => {
        if (res.ok !== true) {
          throw new Error(typeof res.error === 'string' ? res.error : 'RegisterWorker failed');
        }
        if (epoch !== this.epoch || !this.wantsRegistration || this.deps.isStopping()) {
          // Clean up ghost registration only if no newer epoch wants this workerId registered.
          if (!this.wantsRegistration || this.deps.isStopping()) {
            void this.sendUnregisterTcp(tcp);
          }
          return;
        }
        if (gen === this.registerGeneration) this.registered = true;
      })
      .catch((cause: unknown) => {
        if (
          epoch !== this.epoch ||
          gen !== this.registerGeneration ||
          (this.deps.isStopping() && isClientClosedError(cause))
        ) {
          return;
        }
        const err = cause instanceof Error ? cause : new Error(String(cause));
        this.deps.onError(Object.assign(err, { context: 'worker-register' as const }));
      })
      .finally(() => {
        if (this.registeringGeneration === gen) this.registeringGeneration = -1;
      });
  }

  private startHeartbeat(epoch: number): void {
    const interval = this.deps.getHeartbeatInterval();
    if (interval <= 0 || this.heartbeatTimer) return;
    this.heartbeatTimer = safeInterval(() => {
      if (epoch !== this.epoch || !this.registered || !this.wantsRegistration) return;
      const counts = this.deps.getCounts();
      const tcp = this.deps.getTcp();
      if (!tcp) {
        const manager = this.deps.getCustomManager() ?? getSharedManager();
        manager.workerManager?.heartbeat?.(this.deps.workerId, counts);
        return;
      }
      if (this.heartbeatInFlight) return;
      this.heartbeatInFlight = true;
      const gen = this.registerGeneration;
      void sendOnPrimaryConnection(tcp, { cmd: 'Heartbeat', id: this.deps.workerId, ...counts })
        .then((res) => {
          if (
            epoch !== this.epoch ||
            gen !== this.registerGeneration ||
            !this.wantsRegistration ||
            this.deps.isStopping()
          ) {
            return;
          }
          if (res.ok !== true) {
            this.registerGeneration++;
            this.registered = false;
            this.registerTcp(epoch);
          }
        })
        .catch((cause: unknown) => {
          if (
            epoch !== this.epoch ||
            gen !== this.registerGeneration ||
            (this.deps.isStopping() && isClientClosedError(cause))
          ) {
            return;
          }
          const err = cause instanceof Error ? cause : new Error(String(cause));
          this.deps.onError(Object.assign(err, { context: 'worker-heartbeat' as const }));
        })
        .finally(() => {
          this.heartbeatInFlight = false;
        });
    }, interval);
  }

  private subscribeStalled(): void {
    const handleEvent = (event: { queue: string; eventType: EventType; jobId: string }) => {
      if (event.queue !== this.deps.queueKey) return;
      if (event.eventType === EventType.Stalled) {
        safeEmitWorkerEvent(
          this.deps.emitter,
          'stalled',
          'stalled-listener',
          event.jobId,
          event.jobId,
          'active'
        );
      }
    };
    const tcp = this.deps.getTcp();
    if (!tcp) {
      const manager = this.deps.getCustomManager() ?? getSharedManager();
      if (typeof manager.subscribe === 'function') {
        this.stalledUnsubscribe = manager.subscribe(handleEvent);
      }
      return;
    }
    const subscription = new TcpEventSubscription({
      connection: this.deps.getConnection(),
      queue: this.deps.queueKey,
      eventTypes: [EventType.Stalled],
      onEvent: handleEvent,
      onError: (err) => this.deps.onError(err),
    });
    this.stalledSubscription = subscription;
    this.stalledUnsubscribe = () => {
      subscription.close();
      if (this.stalledSubscription === subscription) this.stalledSubscription = null;
    };
  }
}
