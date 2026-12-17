import type { Socket } from 'bun';
import type { QueueManager } from '../../../application/queueManager';
import type { JobEvent } from '../../../domain/types/queue';
import { uuid } from '../../../shared/hash';
import { tcpLog } from '../../../shared/logger';
import { encodeFramedMessagePack } from '../../../shared/msgpack';
import { Semaphore } from '../../../shared/semaphore';
import { safeTimeout } from '../../../shared/timers';
import { FrameParser, MAX_FRAME_SIZE, createConnectionState } from '../protocol';
import { getRateLimiter } from '../rateLimiter';
import { SocketWriteQueue } from '../socketWriteQueue';
import type { TcpConnectionData } from '../types/tcpServer';
import { releaseClientJobsWithRetry } from './clientRelease';
import {
  MAX_CONCURRENT_PER_CONNECTION,
  MAX_QUEUED_PER_CONNECTION,
  PRE_AUTH_MAX_FRAME_SIZE,
} from './constants';
import { fanoutJobEvent, fanoutJobEvents } from './eventFanout';
import { EventSubscriberIndex } from './eventSubscriberIndex';
import {
  armAuthTimeout,
  clearSocketTimers,
  DEFAULT_MAX_TCP_CONNECTIONS,
  DEFAULT_TCP_AUTH_TIMEOUT_MS,
} from './security';
import { abortAndTerminateSocket, safeTerminateSocket, shedDegradedSockets } from './storageGuard';

/** Owns per-client state, slowloris timers, backpressure, and disconnect cleanup. */
export class TcpConnectionRegistry {
  readonly connections = new Map<string, Socket<TcpConnectionData>>();
  private eventUnsubscribe: (() => void) | null = null;
  /** Live connections (in `connections`) whose `eventQueue` is set, keyed by that queue. */
  private readonly eventSubscribers = new EventSubscriberIndex<Socket<TcpConnectionData>>();
  /** Set by a post-drain `closeAll`: jobs still held are abandoned, not released. */
  private abandonJobsOnClose = false;

  constructor(
    private readonly queueManager: QueueManager,
    private readonly authTokens: Set<string>,
    private readonly idleTimeoutMs: number,
    private readonly maxWriteQueueBytes: number,
    private readonly drainSignal?: AbortSignal,
    private readonly maxConnections = DEFAULT_MAX_TCP_CONNECTIONS,
    private readonly authTimeoutMs = DEFAULT_TCP_AUTH_TIMEOUT_MS
  ) {}

  init(socket: Socket<TcpConnectionData>): boolean {
    if (socket.data) return true;
    if (this.connections.size >= this.maxConnections) {
      tcpLog.warn('Rejecting TCP connection: maxConnections reached', {
        active: this.connections.size,
        maxConnections: this.maxConnections,
      });
      safeTerminateSocket(socket);
      return false;
    }
    const clientId = uuid();
    const abortController = new AbortController();
    socket.data = {
      state: createConnectionState(clientId),
      abortController,
      frameParser: new FrameParser(
        this.authTokens.size > 0 ? PRE_AUTH_MAX_FRAME_SIZE : MAX_FRAME_SIZE
      ),
      ctx: {
        queueManager: this.queueManager,
        authTokens: this.authTokens,
        authenticated: this.authTokens.size === 0,
        clientId,
        signal: this.drainSignal
          ? AbortSignal.any([abortController.signal, this.drainSignal])
          : abortController.signal,
        drainSignal: this.drainSignal,
        connectionSignal: abortController.signal,
      },
      semaphore: new Semaphore(MAX_CONCURRENT_PER_CONNECTION, MAX_QUEUED_PER_CONNECTION),
      writeQueue: new SocketWriteQueue(this.maxWriteQueueBytes, {
        coalesce: true,
        onFlushError: () => abortAndTerminateSocket(socket, (s) => this.clearStallTimer(s)),
      }),
      stallTimer: null,
      authTimer: null,
      frameCloseTimer: null,
      failedAuthAttempts: 0,
      eventQueue: null,
      eventTypes: null,
    };
    if (this.authTokens.size > 0 && this.authTimeoutMs > 0) {
      socket.data.authTimer = armAuthTimeout(socket, clientId, this.authTimeoutMs, (s) =>
        this.clearStallTimer(s)
      );
    }
    this.connections.set(clientId, socket);
    this.eventSubscribers.track(socket);
    this.queueManager.emitDashboardEvent('client:connected', { clientId, transport: 'tcp' });
    return true;
  }

  clearStallTimer(socket: Socket<TcpConnectionData>): void {
    if (socket.data?.stallTimer) {
      socket.data.stallTimer.clear();
      socket.data.stallTimer = null;
    }
  }

  updateStallTimer(socket: Socket<TcpConnectionData>, completedAnyFrame = false): void {
    if (this.idleTimeoutMs <= 0) return;
    if (!socket.data.frameParser.hasPartialFrame) {
      this.clearStallTimer(socket);
      return;
    }
    // Reset only when a complete frame finished (healthy split-chunk pipelining);
    // keep the deadline non-resettable during 0-frame slowloris trickle drips.
    if (completedAnyFrame) {
      this.clearStallTimer(socket);
    } else if (socket.data.stallTimer !== null) {
      return;
    }
    socket.data.stallTimer = safeTimeout(() => {
      socket.data.stallTimer = null;
      tcpLog.warn('Closing stalled connection (incomplete frame)', {
        clientId: socket.data.state.clientId,
        bufferedBytes: socket.data.frameParser.bufferedBytes,
        idleTimeoutMs: this.idleTimeoutMs,
      });
      socket.data.writeQueue.clear();
      safeTerminateSocket(socket);
    }, this.idleTimeoutMs);
  }

  dropForWriteOverflow(socket: Socket<TcpConnectionData>): boolean {
    const { writeQueue, state } = socket.data;
    if (!writeQueue.isOverBudget) return false;
    tcpLog.warn('Closing connection: write queue exceeded budget', {
      clientId: state.clientId,
      queuedBytes: writeQueue.bytesQueued,
    });
    abortAndTerminateSocket(socket, (s) => this.clearStallTimer(s));
    return true;
  }

  close(socket: Socket<TcpConnectionData>): void {
    if (!socket.data) return;
    socket.data.abortController.abort();
    const clientId = socket.data.state.clientId;
    clearSocketTimers(socket);
    socket.data.writeQueue.clear();
    if (socket.data.eventQueue !== null) {
      this.eventSubscribers.remove(socket, socket.data.eventQueue);
      socket.data.eventQueue = null;
    }
    this.connections.delete(clientId);
    this.releaseEventBridgeIfIdle();
    getRateLimiter().removeClient(clientId);
    if (!socket.data.abandonJobsOnClose) {
      try {
        this.queueManager.unregisterWorkersByClientId(clientId);
      } catch (error) {
        tcpLog.error('Failed to unregister workers on TCP close', {
          clientId,
          error: String(error),
        });
      }
    }
    this.queueManager.emitDashboardEvent('client:disconnected', {
      clientId,
      transport: 'tcp',
    });
    // Server shutdown closes every connection only after the active-job drain: a job
    // still held then is abandoned to the next process's stall recovery, not released.
    if (this.abandonJobsOnClose || socket.data.abandonJobsOnClose) return;

    releaseClientJobsWithRetry(this.queueManager, clientId).catch((error: unknown) => {
      const touched = this.queueManager.forceReleaseClientJobs(clientId);
      tcpLog.error('Client jobs release failed; fell back to force-release', {
        clientId,
        error: String(error),
        forcedJobs: touched,
        note: 'Stall detector will recover orphaned active jobs on next tick',
      });
    });
  }

  broadcast(message: unknown): void {
    const frame = encodeFramedMessagePack(message);
    for (const socket of this.connections.values()) {
      if (this.authTokens.size > 0 && !socket.data.ctx.authenticated) continue;
      socket.data.writeQueue.write(socket, frame);
      if (socket.data.writeQueue.isOverBudget) {
        this.clearStallTimer(socket);
        socket.data.writeQueue.clear();
        safeTerminateSocket(socket);
      }
    }
  }

  subscribeEvents(
    socket: Socket<TcpConnectionData>,
    queue: string,
    eventTypes?: readonly string[] | null
  ): void {
    // Only live connections receive events; skip closed sockets so a pipelined
    // SubscribeEvents never attaches an idle global event bridge.
    if (this.connections.get(socket.data.state.clientId) !== socket) return;
    const previous = socket.data.eventQueue;
    socket.data.eventQueue = queue;
    // Each subscription replaces the previous one, filter included.
    socket.data.eventTypes = eventTypes ? new Set(eventTypes) : null;
    if (previous !== queue) {
      if (previous !== null) this.eventSubscribers.remove(socket, previous);
      this.eventSubscribers.add(socket, queue);
    }
    if (!this.eventUnsubscribe) {
      this.eventUnsubscribe = this.queueManager.subscribe(
        (event) => this.broadcastEvent(event),
        (events) => this.broadcastEvents(events)
      );
    }
  }

  unsubscribeEvents(socket: Socket<TcpConnectionData>): void {
    if (socket.data.eventQueue !== null) {
      this.eventSubscribers.remove(socket, socket.data.eventQueue);
    }
    socket.data.eventQueue = null;
    socket.data.eventTypes = null;
    this.releaseEventBridgeIfIdle();
  }

  private broadcastEvent(event: JobEvent): void {
    fanoutJobEvent(this.eventSubscribers, event, (s) => this.dropForWriteOverflow(s));
  }

  private broadcastEvents(events: readonly JobEvent[]): void {
    fanoutJobEvents(this.eventSubscribers, events, (s) => this.dropForWriteOverflow(s));
  }

  private releaseEventBridgeIfIdle(): void {
    if (!this.eventUnsubscribe || !this.eventSubscribers.isEmpty) return;
    this.eventUnsubscribe();
    this.eventUnsubscribe = null;
  }

  shedDegradedConnections(): number {
    return shedDegradedSockets(this);
  }

  /**
   * Terminate every connection. `abandonJobs` (server shutdown after its drain) leaves
   * the jobs those clients still hold in place instead of releasing them to the queue.
   */
  closeAll(abandonJobs = false): void {
    this.abandonJobsOnClose = abandonJobs;
    this.eventUnsubscribe?.();
    this.eventUnsubscribe = null;
    this.eventSubscribers.clear();
    for (const socket of this.connections.values()) {
      clearSocketTimers(socket);
      socket.data.eventQueue = null;
      socket.data.writeQueue.clear();
      safeTerminateSocket(socket);
    }
    this.connections.clear();
  }
}
