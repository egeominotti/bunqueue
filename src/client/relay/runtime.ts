/** Relay background runtime: registration, timers, recovery, serialized delivery, and coalesced ACK. */

import {
  RelayError,
  RelayErrorCode,
  type RelayLagInfo,
  type RelayLocalMessageEvent,
  type RelayNodeInfo,
  type RelayRetainedMessage,
  type ResolvedRelayDefaults,
} from '../../domain/types/relay';
import { safeInterval, type SafeTimer } from '../../shared/timers';
import type { LocalRelayEndpoint, RelayEndpointRegistry } from './dispatch';
import type { RelayTransport } from './transport';

export interface RelayRuntimeHooks {
  readonly onRecovered: () => void;
  readonly onSwept: (nodeIds: string[]) => void;
  readonly onLag: (info: RelayLagInfo) => void;
  readonly onError: (error: Error) => void;
}

export class RelayRuntime {
  private heartbeatTimer: SafeTimer | null = null;
  private sweepTimer: SafeTimer | null = null;
  private initPromise: Promise<void> | null = null;
  private recoveryPromise: Promise<void> | null = null;
  private closePromise: Promise<void> | null = null;
  private deliveryChain: Promise<void> = Promise.resolve();
  private registrationEpoch = 0;
  private ackFlushing = false;
  private pendingAckSeq = 0;
  private lastAckedSeq = 0;
  private lastObservedDropped = 0;
  closed = false;

  constructor(
    private readonly namespace: string,
    private readonly nodeId: string,
    private readonly nodeInfo: RelayNodeInfo,
    private readonly defaults: ResolvedRelayDefaults,
    private readonly transport: RelayTransport,
    private readonly endpoints: RelayEndpointRegistry,
    private readonly hooks: RelayRuntimeHooks
  ) {}

  initialize(): Promise<void> {
    if (this.initPromise) return this.initPromise;
    const epoch = ++this.registrationEpoch;
    const run = (async () => {
      try {
        await this.transport.registerNode(
          this.namespace,
          this.nodeId,
          this.nodeInfo,
          this.defaults.leaseDuration,
          this.defaults.inboxMaxLength
        );
        if (this.closed || epoch !== this.registrationEpoch) return;
        await this.attachStream(0, epoch);
        if (this.closed || epoch !== this.registrationEpoch) return;
        this.startTimers();
      } catch (err) {
        if (!this.closed) this.safeOnError(err instanceof Error ? err : new Error(String(err)));
        throw err;
      }
    })();
    this.initPromise = run;
    return run;
  }

  async addSubWithRecovery(
    endpoint: LocalRelayEndpoint,
    pattern: string
  ): Promise<RelayRetainedMessage | null> {
    for (let attempt = 0; attempt < 3; attempt++) {
      if (this.recoveryPromise) await this.recoveryPromise;
      if (this.closed) throw new Error('Relay is closed');
      if (!endpoint.active) return null;
      const epoch = this.registrationEpoch;
      try {
        const retained = await this.transport.addSubscription(
          this.namespace,
          this.nodeId,
          endpoint.id,
          pattern
        );
        if (this.closed) throw new Error('Relay is closed');
        if (!endpoint.active) return null;
        if (epoch !== this.registrationEpoch || this.recoveryPromise) continue;
        endpoint.committed = true;
        return retained;
      } catch (err) {
        if (err instanceof RelayError && err.code === RelayErrorCode.NodeNotRegistered) {
          await this.recover();
          continue;
        }
        throw err;
      }
    }
    throw new RelayError(
      RelayErrorCode.NodeNotRegistered,
      `node "${this.nodeId}" could not stabilize subscription during recovery`
    );
  }

  recover(): Promise<void> {
    if (this.closed) return Promise.resolve();
    if (this.recoveryPromise) return this.recoveryPromise;
    let run!: Promise<void>;
    run = (async () => {
      const epoch = ++this.registrationEpoch;
      this.pendingAckSeq = 0;
      this.lastAckedSeq = 0;
      this.lastObservedDropped = 0;
      await this.transport.stopStream().catch(() => undefined);
      if (this.closed || epoch !== this.registrationEpoch) return;
      await this.transport.registerNode(
        this.namespace,
        this.nodeId,
        this.nodeInfo,
        this.defaults.leaseDuration,
        this.defaults.inboxMaxLength
      );
      if (this.closed || epoch !== this.registrationEpoch) return;
      for (const ep of this.endpoints.listActive()) {
        if (this.closed || epoch !== this.registrationEpoch) return;
        await this.transport.addSubscription(this.namespace, this.nodeId, ep.id, ep.pattern);
      }
      if (this.closed || epoch !== this.registrationEpoch) return;
      await this.attachStream(0, epoch);
      if (!this.closed && epoch === this.registrationEpoch) this.hooks.onRecovered();
    })().finally(() => {
      if (this.recoveryPromise === run) this.recoveryPromise = null;
    });
    this.recoveryPromise = run;
    return run;
  }

  close(): Promise<void> {
    if (this.closePromise) return this.closePromise;
    this.closed = true;
    this.registrationEpoch++;
    this.heartbeatTimer?.clear();
    this.heartbeatTimer = null;
    this.sweepTimer?.clear();
    this.sweepTimer = null;
    this.endpoints.clearAll();
    this.closePromise = (async () => {
      try {
        await this.transport.stopStream().catch(() => undefined);
        await this.initPromise?.catch(() => undefined);
        await this.recoveryPromise?.catch(() => undefined);
        await this.transport.stopStream().catch(() => undefined);
        await this.transport.unregisterNode(this.namespace, this.nodeId).catch(() => undefined);
      } finally {
        await this.transport.close().catch(() => undefined);
      }
    })();
    return this.closePromise;
  }

  private attachStream(afterSeq: number, epoch: number): Promise<void> {
    return this.transport.startStream(
      this.namespace,
      this.nodeId,
      afterSeq,
      this.defaults.lagThreshold,
      {
        onMessage: (ev) => this.handleIncomingMessage(ev, epoch),
        onLag: (info) => {
          if (epoch === this.registrationEpoch) this.emitLag(info);
        },
        onNodeNotRegistered: () => {
          if (!this.closed && epoch === this.registrationEpoch) {
            void this.recover().catch((err) =>
              this.safeOnError(err instanceof Error ? err : new Error(String(err)))
            );
          }
        },
        onError: (err) => this.safeOnError(err),
      }
    );
  }

  private handleIncomingMessage(event: RelayLocalMessageEvent, epoch: number): void {
    if (this.closed || epoch !== this.registrationEpoch) return;
    this.deliveryChain = this.deliveryChain.then(
      async () => {
        if (this.closed || epoch !== this.registrationEpoch) return;
        try {
          await this.endpoints.dispatch(event, (err) => this.safeOnError(err));
        } catch (err) {
          this.safeOnError(err instanceof Error ? err : new Error(String(err)));
        }
        if (this.closed || epoch !== this.registrationEpoch) return;
        if (event.seq > this.pendingAckSeq) {
          this.pendingAckSeq = event.seq;
          this.scheduleAck(epoch);
        }
      },
      () => undefined
    );
  }

  private scheduleAck(epoch: number): void {
    const stale = epoch !== this.registrationEpoch || this.pendingAckSeq <= this.lastAckedSeq;
    if (this.closed || this.ackFlushing || stale) return;
    this.ackFlushing = true;
    void (async () => {
      let failed = false;
      try {
        while (
          !this.closed &&
          epoch === this.registrationEpoch &&
          this.pendingAckSeq > this.lastAckedSeq
        ) {
          const target = this.pendingAckSeq;
          await this.transport.ackInbox(this.namespace, this.nodeId, target);
          if (this.closed || epoch !== this.registrationEpoch) return;
          if (target > this.lastAckedSeq) this.lastAckedSeq = target;
        }
      } catch (err) {
        failed = true;
        const isMissing =
          err instanceof RelayError && err.code === RelayErrorCode.NodeNotRegistered;
        if (!this.closed && epoch === this.registrationEpoch && !isMissing) {
          this.safeOnError(err instanceof Error ? err : new Error(String(err)));
        }
      } finally {
        this.ackFlushing = false;
        const canContinue = !failed || epoch !== this.registrationEpoch;
        if (!this.closed && canContinue && this.pendingAckSeq > this.lastAckedSeq) {
          this.scheduleAck(this.registrationEpoch);
        }
      }
    })();
  }

  private startTimers(): void {
    this.heartbeatTimer = safeInterval(() => {
      if (!this.closed) void this.runHeartbeat();
    }, this.defaults.heartbeatInterval).unref();
    this.sweepTimer = safeInterval(() => {
      if (!this.closed) void this.runSweep();
    }, this.defaults.sweepInterval).unref();
  }

  private async runHeartbeat(): Promise<void> {
    try {
      const hb = await this.transport.heartbeatNode(
        this.namespace,
        this.nodeId,
        this.defaults.leaseDuration
      );
      if (this.closed) return;
      if (hb.backlog >= this.defaults.lagThreshold || hb.dropped > this.lastObservedDropped) {
        this.lastObservedDropped = hb.dropped;
        this.emitLag({
          backlog: hb.backlog,
          dropped: hb.dropped,
          threshold: this.defaults.lagThreshold,
        });
      }
    } catch (err) {
      if (this.closed) return;
      if (err instanceof RelayError && err.code === RelayErrorCode.NodeNotRegistered) {
        await this.recover().catch((recErr) =>
          this.safeOnError(recErr instanceof Error ? recErr : new Error(String(recErr)))
        );
        return;
      }
      this.safeOnError(err instanceof Error ? err : new Error(String(err)));
    }
  }

  private async runSweep(): Promise<void> {
    try {
      const swept = await this.transport.sweepExpiredNodes(this.namespace);
      if (!this.closed && swept.length > 0) this.hooks.onSwept(swept);
    } catch (err) {
      if (!this.closed) this.safeOnError(err instanceof Error ? err : new Error(String(err)));
    }
  }

  private emitLag(info: RelayLagInfo): void {
    if (this.closed) return;
    if (info.dropped > this.lastObservedDropped) this.lastObservedDropped = info.dropped;
    this.hooks.onLag(info);
  }

  private safeOnError(error: Error): void {
    try {
      this.hooks.onError(error);
    } catch {
      // Isolate throwing user 'error' listeners.
    }
  }
}
