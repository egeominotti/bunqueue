/**
 * Pre-auth TCP transport security limits and socket guards:
 * - connection ceiling (`TCP_MAX_CONNECTIONS`, default 10,000)
 * - non-resettable pre-auth handshake deadline (`TCP_AUTH_TIMEOUT_MS`, default 15s)
 * - failed-auth attempt threshold before closing a socket (`MAX_FAILED_AUTH_ATTEMPTS = 5`)
 * - per-IP rate-limit key for unauthenticated traffic (prevents reconnect UUID resets)
 * - half-open termination fallback timer after `FrameSizeError`
 */

import type { Socket } from 'bun';
import type { Command } from '../../../domain/types/command';
import type { Response } from '../../../domain/types/response';
import {
  assertDuration,
  assertInteger,
  parseDurationEnv,
  parseIntegerEnv,
} from '../../../shared/durations';
import { tcpLog } from '../../../shared/logger';
import { safeTimeout, type SafeTimer } from '../../../shared/timers';
import { warnConfigOnce } from '../../../config/warnings';
import { MAX_FRAME_SIZE } from '../protocol';
import type { TcpConnectionData } from '../types/tcpServer';
import { MAX_REQ_ID_LENGTH, SETTLEMENT_COMMANDS } from './constants';
import { abortAndTerminateSocket, safeTerminateSocket } from './storageGuard';

export const DEFAULT_MAX_TCP_CONNECTIONS = 10_000;
export const DEFAULT_TCP_AUTH_TIMEOUT_MS = 15_000;
export const MAX_FAILED_AUTH_ATTEMPTS = 5;
const FRAME_CLOSE_FALLBACK_MS = 500;

export function resolveMaxTcpConnections(configured: number | undefined): number {
  if (configured !== undefined && configured !== null) {
    return assertInteger(configured, 'TcpServerConfig.maxConnections', { min: 1 });
  }
  return parseIntegerEnv(
    'TCP_MAX_CONNECTIONS',
    Bun.env.TCP_MAX_CONNECTIONS,
    DEFAULT_MAX_TCP_CONNECTIONS,
    {
      min: 1,
      warn: warnConfigOnce,
    }
  );
}

export function resolveTcpAuthTimeoutMs(configured: number | undefined): number {
  if (configured !== undefined && configured !== null) {
    return assertDuration(configured, 'TcpServerConfig.authTimeoutMs');
  }
  return parseDurationEnv(
    'TCP_AUTH_TIMEOUT_MS',
    Bun.env.TCP_AUTH_TIMEOUT_MS,
    DEFAULT_TCP_AUTH_TIMEOUT_MS,
    {
      min: 0,
      invalid: DEFAULT_TCP_AUTH_TIMEOUT_MS,
      warn: warnConfigOnce,
    }
  );
}

/** Rate-limit unauthenticated frames by peer IP so reconnecting cannot reset auth quotas. */
export function resolveTcpRateLimitKey(
  socket: Socket<TcpConnectionData>,
  isAuthenticated: boolean
): string {
  if (isAuthenticated) return socket.data.state.clientId;
  const addr = socket.remoteAddress?.trim();
  return addr ? `preauth:${addr}` : `preauth:${socket.data.state.clientId}`;
}

/** Arm a bounded fallback timer so half-open peers cannot linger after socket.end(). */
export function armFrameCloseFallback(socket: Socket<TcpConnectionData>): SafeTimer {
  return safeTimeout(() => {
    if (socket.data) socket.data.frameCloseTimer = null;
    safeTerminateSocket(socket);
  }, FRAME_CLOSE_FALLBACK_MS);
}

/** Arm the non-resettable pre-auth handshake deadline on a newly opened socket. */
export function armAuthTimeout(
  socket: Socket<TcpConnectionData>,
  clientId: string,
  authTimeoutMs: number,
  onClearStall: (s: Socket<TcpConnectionData>) => void
): SafeTimer {
  return safeTimeout(() => {
    if (!socket.data || socket.data.ctx.authenticated) return;
    socket.data.authTimer = null;
    tcpLog.warn('Closing unauthenticated TCP connection (auth timeout)', { clientId });
    abortAndTerminateSocket(socket, onClearStall);
  }, authTimeoutMs);
}

/** Clear all per-socket security and slowloris timers. */
export function clearSocketTimers(socket: Socket<TcpConnectionData>): void {
  if (!socket.data) return;
  socket.data.stallTimer?.clear();
  socket.data.stallTimer = null;
  socket.data.authTimer?.clear();
  socket.data.authTimer = null;
  socket.data.frameCloseTimer?.clear();
  socket.data.frameCloseTimer = null;
}

/** Flush an error frame and close the socket with a bounded fallback terminate timer. */
export function closeAfterErrorFrame(socket: Socket<TcpConnectionData>, frame?: Uint8Array): void {
  socket.data.abortController.abort();
  socket.data.stallTimer?.clear();
  socket.data.stallTimer = null;
  if (frame) socket.data.writeQueue.write(socket, frame);
  socket.data.writeQueue.flush(socket);
  socket.end();
  socket.data.frameCloseTimer?.clear();
  socket.data.frameCloseTimer = armFrameCloseFallback(socket);
}

/** Update per-socket auth state after an Auth command; returns true if the socket must close. */
export function handleTcpAuthOutcome(
  socket: Socket<TcpConnectionData>,
  response: Response
): boolean {
  const { ctx, frameParser } = socket.data;
  if (response.ok && ctx.authenticated) {
    socket.data.failedAuthAttempts = 0;
    socket.data.authTimer?.clear();
    socket.data.authTimer = null;
    frameParser.setMaxFrameSize(MAX_FRAME_SIZE);
    return false;
  }
  if (!response.ok) {
    socket.data.failedAuthAttempts++;
    return socket.data.failedAuthAttempts >= MAX_FAILED_AUTH_ATTEMPTS;
  }
  return false;
}

/** Validate reqId length and check if a decoded TCP command bypasses rate limiting. */
export function inspectTcpFrameAuth(
  socket: Socket<TcpConnectionData>,
  command: Command | undefined
): { requestId: string | undefined; isExemptSettlement: boolean; rateLimitKey: string } {
  const rawReqId = command?.reqId;
  const requestId =
    typeof rawReqId === 'string' && rawReqId.length <= MAX_REQ_ID_LENGTH ? rawReqId : undefined;
  const { ctx } = socket.data;
  const isAuthenticated = ctx.authTokens.size === 0 || ctx.authenticated;
  const isExemptSettlement =
    isAuthenticated &&
    command !== null &&
    command !== undefined &&
    typeof command === 'object' &&
    typeof command.cmd === 'string' &&
    SETTLEMENT_COMMANDS.has(command.cmd);
  return {
    requestId,
    isExemptSettlement,
    rateLimitKey: resolveTcpRateLimitKey(socket, isAuthenticated),
  };
}
