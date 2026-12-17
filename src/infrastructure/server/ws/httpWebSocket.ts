/** WebSocket lifecycle adapter bridging Bun's ServerWebSocket callbacks to WsHandler. */

import type { ServerWebSocket } from 'bun';
import type { QueueManager } from '../../../application/queueManager';
import { httpLog } from '../../../shared/logger';
import { sanitizeServerError } from '../errors';
import { getRateLimiter } from '../rateLimiter';
import type { HandlerContext } from '../types';
import type { WsData, WsHandler } from '../wsHandler';

export interface HttpWebSocketDeps {
  queueManager: QueueManager;
  authTokens: Set<string>;
  drainSignal: AbortSignal;
  wsHandler: WsHandler;
}

export function createHttpWebSocketHandlers(deps: HttpWebSocketDeps) {
  const { queueManager, authTokens, drainSignal, wsHandler } = deps;
  return {
    // Idle timeout (120s) + max 1 MiB message payload
    idleTimeout: 120,
    maxPayloadLength: 1024 * 1024,
    open(ws: ServerWebSocket<WsData>) {
      wsHandler.onOpen(ws);
    },
    async message(ws: ServerWebSocket<WsData>, message: string | Buffer) {
      const ctx: HandlerContext = {
        queueManager,
        authTokens,
        authenticated: ws.data.authenticated,
        clientId: ws.data.id,
        signal: ws.data.connectionSignal
          ? AbortSignal.any([drainSignal, ws.data.connectionSignal])
          : drainSignal,
        drainSignal,
        connectionSignal: ws.data.connectionSignal,
      };
      try {
        await wsHandler.onMessage(ws, message, ctx);
      } catch (err) {
        httpLog.error('WebSocket message error', {
          clientId: ws.data.id,
          error: sanitizeServerError(err),
        });
      }
    },
    close(ws: ServerWebSocket<WsData>) {
      const clientId = ws.data.id;
      ws.data.closed?.abort();
      wsHandler.onClose(ws);
      getRateLimiter().removeClient(clientId);
      try {
        queueManager.unregisterWorkersByClientId(clientId);
      } catch {
        // Ignore cleanup errors on closing sockets.
      }
      void queueManager.releaseClientJobs(clientId).catch((err: unknown) => {
        httpLog.error('Failed to release WebSocket client jobs', { clientId, error: String(err) });
      });
    },
  };
}
