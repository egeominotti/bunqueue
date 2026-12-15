import { decodeMessagePack } from '../../../shared/msgpack';
import type { JobEvent } from '../../../domain/types/queue';
import type { JobStreamChunk, JobStreamEndEvent } from '../../../domain/types/jobStream';
import type { SendOptions } from '../types';
import { TcpClientConnectivity } from './connectivity';

function isJobEvent(value: unknown): value is JobEvent {
  if (!value || typeof value !== 'object') return false;
  const event = value as Record<string, unknown>;
  return (
    typeof event.eventType === 'string' &&
    typeof event.queue === 'string' &&
    typeof event.jobId === 'string' &&
    typeof event.timestamp === 'number' &&
    Number.isFinite(event.timestamp)
  );
}

function isJobStreamChunk(value: unknown): value is JobStreamChunk {
  if (!value || typeof value !== 'object') return false;
  const chunk = value as Record<string, unknown>;
  return (
    typeof chunk.seq === 'number' &&
    Number.isSafeInteger(chunk.seq) &&
    chunk.seq >= 1 &&
    typeof chunk.event === 'string' &&
    typeof chunk.timestamp === 'number' &&
    Number.isFinite(chunk.timestamp)
  );
}

function isJobStreamEnd(value: Record<string, unknown>): boolean {
  return typeof value.jobId === 'string' && typeof value.state === 'string';
}

function isRelayMessageFrame(value: Record<string, unknown>): boolean {
  const msg = value.message;
  if (!msg || typeof msg !== 'object') return false;
  const m = msg as Record<string, unknown>;
  return (
    typeof value.namespace === 'string' &&
    typeof value.nodeId === 'string' &&
    typeof value.seq === 'number' &&
    Number.isSafeInteger(value.seq) &&
    value.seq >= 1 &&
    Array.isArray(value.endpointIds) &&
    value.endpointIds.every((id) => typeof id === 'string') &&
    typeof m.topic === 'string' &&
    typeof m.data === 'string' &&
    typeof m.mid === 'string' &&
    typeof m.ts === 'number' &&
    Number.isFinite(m.ts) &&
    typeof m.retained === 'boolean'
  );
}

function isRelayLagFrame(value: Record<string, unknown>): boolean {
  return (
    typeof value.namespace === 'string' &&
    typeof value.nodeId === 'string' &&
    typeof value.backlog === 'number' &&
    Number.isFinite(value.backlog) &&
    typeof value.dropped === 'number' &&
    Number.isFinite(value.dropped) &&
    typeof value.threshold === 'number' &&
    Number.isFinite(value.threshold)
  );
}

/** Response dispatch, health tracking, and reconnect decisions. */
export abstract class TcpClientHealth extends TcpClientConnectivity {
  protected handleData(frame: Uint8Array): void {
    let response: Record<string, unknown>;
    try {
      response = decodeMessagePack<Record<string, unknown>>(frame);
      if (response.type === 'event' && !isJobEvent(response.event)) {
        throw new Error('Invalid queue event frame');
      }
      if (
        response.type === 'stream' &&
        (typeof response.jobId !== 'string' || !isJobStreamChunk(response.chunk))
      ) {
        throw new Error('Invalid job stream frame');
      }
      if (response.type === 'streamEnd' && !isJobStreamEnd(response)) {
        throw new Error('Invalid job stream end frame');
      }
      if (response.type === 'relayMessage' && !isRelayMessageFrame(response)) {
        throw new Error('Invalid relay message frame');
      }
      if (response.type === 'relayLag' && !isRelayLagFrame(response)) {
        throw new Error('Invalid relay lag frame');
      }
    } catch {
      const error = new Error('Invalid response from server');
      this.safeEmit('warning', { type: 'malformed_frame' });
      this.commands.rejectAll(error);
      this.forceReconnect();
      return;
    }

    if (response.type === 'event') {
      this.safeEmit('queueEvent', response.event);
      return;
    }
    if (response.type === 'stream') {
      this.safeEmit('jobStreamChunk', {
        jobId: response.jobId as string,
        chunk: response.chunk as JobStreamChunk,
      });
      return;
    }
    if (response.type === 'streamEnd') {
      const endEvent: JobStreamEndEvent = {
        type: 'done',
        jobId: response.jobId as string,
        state: response.state as string,
        ...(response.result !== undefined && { result: response.result }),
        ...(typeof response.error === 'string' && { error: response.error }),
        ...(response.truncated === true && { truncated: true }),
      };
      this.safeEmit('jobStreamEnd', endEvent);
      return;
    }
    if (response.type === 'relayMessage') {
      this.safeEmit('relayMessage', {
        namespace: response.namespace,
        nodeId: response.nodeId,
        seq: response.seq,
        endpointIds: response.endpointIds,
        message: response.message,
        backlog: typeof response.backlog === 'number' ? response.backlog : 0,
        dropped: typeof response.dropped === 'number' ? response.dropped : 0,
        lagging: response.lagging === true,
      });
      return;
    }
    if (response.type === 'relayLag') {
      this.safeEmit('relayLag', {
        namespace: response.namespace,
        nodeId: response.nodeId,
        backlog: response.backlog,
        dropped: response.dropped,
        threshold: response.threshold,
      });
      return;
    }
    const reqId = response.reqId as string | undefined;

    if (reqId) {
      const pending = this.commands.removeByReqId(reqId);
      if (pending) {
        try {
          pending.resolve(response);
        } finally {
          pending.timeout.clear();
        }
        this.processQueue();
        return;
      }
    }

    const current = this.commands.getCurrentCommand();
    if (current) {
      try {
        current.resolve(response);
      } finally {
        current.timeout.clear();
      }
      this.commands.setCurrentCommand(null);
      this.processQueue();
      return;
    }

    this.safeEmit('warning', { type: 'unknown_response', reqId });
  }

  /**
   * The current socket closed (events of a retired socket never get here). An attempt
   * in flight owns `connecting`: it fails on its own and resets it, or schedules the
   * retry, so a close during an attempt only clears the socket and its commands.
   */
  protected handleClose(): void {
    const wasConnected = this.connected;
    this.connected = false;
    this.socket = null;
    this.health.stopPing();
    this.commands.rejectAll(new Error('Connection lost'));
    this.deadlineTimers.clearAll();

    if (wasConnected) {
      this.safeEmit('disconnected');
      if (this.reconnect.canReconnect()) {
        this.reconnect.scheduleReconnect(() => this.connect());
      }
    }
  }

  async ping(): Promise<boolean> {
    if (!this.connected) return false;
    const gen = this.generation;
    try {
      const start = performance.now();
      const response = await this.send({ cmd: 'Ping' }, { skipTimeoutThreshold: true });
      if (gen !== this.generation || this.reconnect.isClosed()) return false;
      const data = response.data as Record<string, unknown> | undefined;
      const success = data?.pong === true;

      if (success) {
        const latency = Math.max(0, performance.now() - start);
        this.health.recordPingSuccess(latency);
        this.safeEmit('health', { type: 'ping_success', latency });
      } else {
        this.handlePingFailure();
      }
      return success;
    } catch {
      // A ping rejected because the socket closed or retired must not mutate health or double-reconnect.
      if (gen !== this.generation || this.reconnect.isClosed()) return false;
      this.handlePingFailure();
      return false;
    }
  }

  protected abstract send(
    command: Record<string, unknown>,
    options?: SendOptions
  ): Promise<Record<string, unknown>>;

  private handlePingFailure(): void {
    if (this.health.recordPingFailure()) {
      this.safeEmit('health', { type: 'unhealthy', reason: 'max_ping_failures' });
      this.forceReconnect();
    } else {
      this.safeEmit('health', { type: 'ping_failed' });
    }
  }

  protected handleCommandTimeout(): void {
    if (this.health.recordCommandTimeout()) {
      this.safeEmit('health', { type: 'unhealthy', reason: 'max_command_timeouts' });
      this.forceReconnect();
    }
  }

  private forceReconnect(): void {
    if (this.reconnect.isClosed()) return;
    // Retire the socket (and an attempt in flight): its close, when it comes, must not
    // run the lost-connection path again against the connection that replaces it.
    const wasConnected = this.connected;
    this.generation++;
    const socket = this.socket;
    this.socket = null;
    this.connected = false;
    this.connecting = false;
    if (socket) {
      try {
        socket.end();
      } catch {
        // Socket already torn down.
      }
    }
    this.health.stopPing();
    this.commands.rejectAll(() => new Error('Connection lost'));
    this.deadlineTimers.clearAll();
    const waiters = [...this.connectWaiters];
    this.connectWaiters.clear();
    for (const rejectWaiter of waiters) rejectWaiter(new Error('Connection lost'));
    if (wasConnected) this.safeEmit('disconnected');
    if (this.reconnect.canReconnect()) this.reconnect.scheduleReconnect(() => this.connect());
  }

  getHealth() {
    return this.health.getHealth(this.getState());
  }

  protected abstract getState(): 'connected' | 'connecting' | 'disconnected' | 'closed';

  protected generateReqId(): string {
    this.reqIdCounter = (this.reqIdCounter + 1) & 0x7fffffff;
    return String(this.reqIdCounter);
  }
}
