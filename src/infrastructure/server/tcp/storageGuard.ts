import type { Socket } from 'bun';
import type { QueueManager } from '../../../application/queueManager';
import { assertDuration } from '../../../shared/durations';
import { tcpLog } from '../../../shared/logger';
import { isStorageDegraded } from '../../../shared/storageHealth';
import { safeInterval, safeTimeout, type SafeTimer } from '../../../shared/timers';
import type { TcpConnectionData } from '../types/tcpServer';
import { tcpErrorResponse } from './responses';

/** Default poll interval for shedding TCP sockets when PostgreSQL storage degrades. */
export const DEFAULT_STORAGE_HEALTH_POLL_MS = 1_000;

/** Diagnostic and handshake commands permitted while PostgreSQL storage is degraded. */
const ALLOWED_WHILE_DEGRADED = new Set<string>(['Auth', 'Hello', 'StorageStatus']);

export interface DegradedShedRegistry {
  readonly connections: ReadonlyMap<string, Socket<TcpConnectionData>>;
  clearStallTimer(socket: Socket<TcpConnectionData>): void;
  shedDegradedConnections(): number;
}

export interface StorageWatchdog {
  stop(): void;
}

/** Resolve and validate `TcpServerConfig.storageHealthPollMs` (0 disables). */
export function resolveStorageHealthPollMs(configured: number | undefined): number {
  if (configured === undefined || configured === null) return DEFAULT_STORAGE_HEALTH_POLL_MS;
  return assertDuration(configured, 'TcpServerConfig.storageHealthPollMs');
}

/** Terminate a socket, ignoring already-closed errors. */
export function safeTerminateSocket(socket: Socket<TcpConnectionData>): void {
  try {
    socket.terminate();
  } catch {
    // Socket may already be closed.
  }
}

/** Abort in-flight work, clear timers/write queue, and terminate a socket. */
export function abortAndTerminateSocket(
  socket: Socket<TcpConnectionData>,
  clearStallTimer: (socket: Socket<TcpConnectionData>) => void
): void {
  socket.data.abortController.abort();
  clearStallTimer(socket);
  socket.data.writeQueue.clear();
  safeTerminateSocket(socket);
}

/** True when a PostgreSQL-backed broker currently reports degraded storage. */
export function isPostgresDegraded(queueManager: QueueManager): boolean {
  return (
    queueManager.storageBackend === 'postgres' && isStorageDegraded(queueManager.getStorageStatus())
  );
}

/** True for handshake/diagnostic commands allowed while PostgreSQL storage is degraded. */
export function isAllowedWhileStorageDegraded(cmd: string): boolean {
  return ALLOWED_WHILE_DEGRADED.has(cmd);
}

/**
 * Shed every open connection without releasing its jobs back to PostgreSQL:
 * under a silent partition, releasing leases would stall against the dead DB or
 * race with peer failover, so leases are left to broker-side stall recovery.
 */
export function shedDegradedSockets(
  registry: Pick<DegradedShedRegistry, 'connections' | 'clearStallTimer'>
): number {
  let shed = 0;
  for (const socket of [...registry.connections.values()]) {
    socket.data.abandonJobsOnClose = true;
    socket.data.abortController.abort();
    registry.clearStallTimer(socket);
    socket.data.writeQueue.clear();
    safeTerminateSocket(socket);
    shed++;
  }
  return shed;
}

/** Fast-fail a storage-dependent command on a degraded PG broker and close the socket. */
export function rejectDegradedCommand(
  socket: Socket<TcpConnectionData>,
  registry: Pick<DegradedShedRegistry, 'connections' | 'clearStallTimer'>,
  safeWrite: (encodeFrame: () => Uint8Array) => void,
  requestId?: string
): void {
  socket.data.abandonJobsOnClose = true;
  socket.data.abortController.abort();
  registry.clearStallTimer(socket);
  safeWrite(() => tcpErrorResponse('Storage unavailable', requestId));
  if (registry.connections.get(socket.data.state.clientId) !== socket) return;
  if (!socket.data.writeQueue.flush(socket)) {
    safeTerminateSocket(socket);
    return;
  }
  // Arm before socket.end() so a synchronous close(socket) clears stallTimer immediately.
  socket.data.stallTimer = safeTimeout(() => {
    socket.data.stallTimer = null;
    safeTerminateSocket(socket);
  }, 500).unref();
  try {
    socket.end();
  } catch {
    registry.clearStallTimer(socket);
  }
}

/**
 * Fast-fail a storage-dependent command while a PostgreSQL broker is degraded.
 * Returns true when the command was rejected and the socket closed.
 */
export function rejectIfPostgresDegraded(
  socket: Socket<TcpConnectionData>,
  registry: Pick<DegradedShedRegistry, 'connections' | 'clearStallTimer'>,
  cmd: string,
  safeWrite: (encodeFrame: () => Uint8Array) => void,
  requestId?: string
): boolean {
  const { ctx } = socket.data;
  const isAuthenticated = ctx.authTokens.size === 0 || ctx.authenticated;
  if (!isAuthenticated || isAllowedWhileStorageDegraded(cmd)) {
    return false;
  }
  let degraded = false;
  try {
    degraded = isPostgresDegraded(ctx.queueManager);
  } catch (error) {
    tcpLog.warn('Failed to inspect PostgreSQL storage status; failing closed', {
      error: String(error),
    });
    degraded = ctx.queueManager.storageBackend === 'postgres';
  }
  if (!degraded) return false;
  rejectDegradedCommand(socket, registry, safeWrite, requestId);
  return true;
}

/**
 * Poll PostgreSQL storage health and shed pre-existing TCP connections when the broker
 * transitions to degraded storage so persistent clients reconnect to a healthy pod.
 */
export function startDegradedStorageWatchdog(
  queueManager: QueueManager,
  registry: Pick<DegradedShedRegistry, 'shedDegradedConnections'>,
  pollMs: number
): StorageWatchdog {
  if (queueManager.storageBackend !== 'postgres' || pollMs <= 0) {
    return { stop() {} };
  }

  let wasDegraded = false;
  let timer: SafeTimer | null = safeInterval(() => {
    let status: ReturnType<QueueManager['getStorageStatus']>;
    let degraded = false;
    try {
      status = queueManager.getStorageStatus();
      degraded = queueManager.storageBackend === 'postgres' && isStorageDegraded(status);
    } catch (error) {
      tcpLog.warn('Failed to inspect PostgreSQL storage status in TCP watchdog', {
        error: String(error),
      });
      return;
    }

    if (degraded && !wasDegraded) {
      wasDegraded = true;
      const shed = registry.shedDegradedConnections();
      if (shed > 0) {
        tcpLog.warn('Shedding TCP connections after PostgreSQL storage degraded', {
          connections: shed,
          ...(status.error ? { reason: status.error } : {}),
        });
      }
    } else if (!degraded && wasDegraded) {
      wasDegraded = false;
    }
  }, pollMs).unref();

  return {
    stop(): void {
      if (timer === null) return;
      timer.clear();
      timer = null;
    },
  };
}
