/** HTTP Server - REST API, SSE, and WebSocket support */

import type { Server, ServerWebSocket } from 'bun';
import type { QueueManager } from '../../application/queueManager';
import type { HandlerContext } from './types';
import { uuid } from '../../shared/hash';
import type { JobEvent } from '../../domain/types/queue';
import { httpLog } from '../../shared/logger';
import { getRateLimiter, rateLimiterEnvConfig } from './rateLimiter';
import { SseHandler } from './sseHandler';
import { WsHandler, type WsData } from './wsHandler';
import {
  jsonResponse,
  corsResponse,
  healthEndpointDurable,
  isHttpSettlementRoute,
  readinessEndpoint,
  gcEndpoint,
  heapStatsEndpoint,
} from './httpEndpoints';
import type { TlsMaterial, TlsServerOptions } from './tls';
import type { TlsListenerSwap } from './tlsReload';
import { createHttpListener } from './httpListener';
import { routeHttpRequest } from './httpRouter';
import { sanitizeServerError } from './errors';
import { checkAuth, resolveClientIp } from './httpAuth';

/** HTTP Server configuration */
export interface HttpServerConfig {
  port?: number;
  hostname?: string;
  socketPath?: string;
  authTokens?: string[];
  corsOrigins?: string[];
  requireAuthForMetrics?: boolean;
  /** Trust X-Forwarded-For / X-Real-IP headers for rate-limit client attribution (default false). */
  trustProxy?: boolean;
  /** Current TCP client count, supplied by the TCP server when available. */
  getTcpConnectionCount?: () => number;
  /** Native TLS termination (https/wss). Protocol and routes are unchanged. */
  tls?: TlsServerOptions;
}

/** Create and start HTTP server */
export function createHttpServer(queueManager: QueueManager, config: HttpServerConfig) {
  rateLimiterEnvConfig(); // A malformed RATE_LIMIT_* fails startup, not every request.
  const authTokens = new Set(config.authTokens ?? []);
  const corsOrigins = new Set(config.corsOrigins ?? ['*']);
  const trustProxy = config.trustProxy ?? Bun.env.TRUST_PROXY === 'true';
  const wsHandler = new WsHandler(authTokens.size > 0);
  const sseHandler = new SseHandler();
  // Aborted by `beginDrain()`: HTTP and WebSocket pulls, parked or new, deliver nothing.
  const drainController = new AbortController();
  // Aborted by `stop()`: ends every pull still held by the drain.
  const stopController = new AbortController();

  // Subscribe to queue events for broadcast
  const unsubscribe = queueManager.subscribe((event: JobEvent) => {
    wsHandler.broadcast(event);
    sseHandler.broadcast(event);
  });

  // Periodic broadcasts & dashboard event forwarding
  wsHandler.startBroadcasts(queueManager);
  sseHandler.startBroadcasts(queueManager);
  queueManager.setDashboardEmit((event, data) => {
    wsHandler.emitEvent(event, data);
    sseHandler.emitEvent(event, data);
  });

  const getCorsOrigin = () => (corsOrigins.has('*') ? '*' : Array.from(corsOrigins).join(', '));
  const withCors = async (r: Response | Promise<Response>): Promise<Response> => {
    const res = await r;
    if (!res.headers.has('Access-Control-Allow-Origin')) {
      res.headers.set('Access-Control-Allow-Origin', getCorsOrigin());
    }
    return res;
  };

  const fetch = async (req: Request, server: Server<WsData>) => {
    const url = new URL(req.url);
    const path = url.pathname;

    // CORS preflight
    if (req.method === 'OPTIONS') {
      return corsResponse(corsOrigins);
    }

    // Health endpoints (no auth, no rate limit)
    if (path === '/health') {
      return withCors(
        healthEndpointDurable(
          queueManager,
          wsHandler.size,
          sseHandler.size,
          config.getTcpConnectionCount?.() ?? 0
        )
      );
    }
    if (path === '/healthz' || path === '/live') {
      return withCors(new Response('OK', { status: 200 }));
    }
    if (path === '/ready') {
      return readinessEndpoint(queueManager, corsOrigins, drainController.signal.aborted);
    }

    const denyIfUnauth = (request: Request): Response | null => {
      const denied = checkAuth(request, authTokens, corsOrigins);
      if (denied) queueManager.emitDashboardEvent('auth:failed', { transport: 'http' });
      return denied;
    };

    // Rate limiting (authenticated settlement/heartbeat routes bypass to avoid lease expiry under SNAT)
    const clientIp = resolveClientIp(req, server, trustProxy);
    const settlementBypass =
      isHttpSettlementRoute(req.method, path) && checkAuth(req, authTokens, corsOrigins) === null;
    if (!settlementBypass && !getRateLimiter().isAllowed(clientIp)) {
      queueManager.emitDashboardEvent('ratelimit:hit', { clientId: clientIp });
      return jsonResponse({ ok: false, error: 'Rate limit exceeded' }, 429, corsOrigins);
    }

    // Debug endpoints (rate-limited and require auth)
    if (path === '/gc' && req.method === 'POST') {
      const denied = denyIfUnauth(req);
      if (denied) return denied;
      return withCors(gcEndpoint(queueManager));
    }
    if (path === '/heapstats' && req.method === 'GET') {
      const denied = denyIfUnauth(req);
      if (denied) return denied;
      return withCors(heapStatsEndpoint(queueManager));
    }

    // WebSocket upgrade
    if (path === '/ws' || path.startsWith('/ws/')) {
      const denied = denyIfUnauth(req);
      if (denied) return denied;
      if (!wsHandler.canAccept()) {
        return jsonResponse(
          { ok: false, error: 'Too many WebSocket connections' },
          503,
          corsOrigins
        );
      }
      const queueFilter = path.startsWith('/ws/queues/') ? path.slice('/ws/queues/'.length) : null;
      const closed = new AbortController();
      const connectionSignal = AbortSignal.any([closed.signal, stopController.signal]);
      const upgraded = server.upgrade(req, {
        data: {
          id: uuid(),
          authenticated: true,
          queueFilter,
          subscriptions: null,
          closed,
          connectionSignal,
        },
      });
      return upgraded ? undefined : new Response('WebSocket upgrade failed', { status: 400 });
    }

    // SSE endpoint
    if (path === '/events' || path.startsWith('/events/')) {
      const denied = denyIfUnauth(req);
      if (denied) return denied;
      const queueFilter = path.startsWith('/events/queues/')
        ? path.slice('/events/queues/'.length)
        : null;
      const lastEventId = req.headers.get('Last-Event-ID') ?? undefined;
      const res = sseHandler.createResponse(queueFilter, getCorsOrigin(), lastEventId);
      if (res.status === 200) server.timeout?.(req, 0);
      return res;
    }

    // Prometheus metrics
    if (path === '/prometheus' && req.method === 'GET') {
      if (config.requireAuthForMetrics) {
        if (authTokens.size === 0) {
          return jsonResponse(
            { ok: false, error: 'Metrics authentication is enabled but no tokens are configured' },
            503,
            corsOrigins
          );
        }
        const denied = denyIfUnauth(req);
        if (denied) return denied;
      }
      return new Response(queueManager.getPrometheusMetrics(), {
        headers: {
          'Content-Type': 'text/plain; version=0.0.4; charset=utf-8',
          'Access-Control-Allow-Origin': getCorsOrigin(),
        },
      });
    }

    // Check authentication for other endpoints
    const authDenied = denyIfUnauth(req);
    if (authDenied) return authDenied;

    // HTTP is stateless (no clientId); orphaned jobs are recovered by stall detection.
    const connectionSignal = AbortSignal.any([req.signal, stopController.signal]);
    const ctx: HandlerContext = {
      queueManager,
      authTokens,
      authenticated: true,
      signal: AbortSignal.any([drainController.signal, connectionSignal]),
      drainSignal: drainController.signal,
      connectionSignal,
    };

    try {
      const res = await routeHttpRequest(req, path, ctx, corsOrigins);
      if (res.headers.get('Content-Type')?.startsWith('text/event-stream')) {
        server.timeout?.(req, 0);
      }
      return res;
    } catch (err) {
      if (err instanceof URIError) {
        return jsonResponse({ ok: false, error: 'Malformed URL encoding' }, 400, corsOrigins);
      }
      return jsonResponse({ ok: false, error: sanitizeServerError(err) }, 500, corsOrigins);
    }
  };

  const websocket = {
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
          ? AbortSignal.any([drainController.signal, ws.data.connectionSignal])
          : drainController.signal,
        drainSignal: drainController.signal,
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

  // Bind (validates the TLS files first). With TLS the listener is replaceable.
  const listener = createHttpListener(config, { fetch, websocket });

  return {
    /** The listener now accepting connections (replaced by each TLS reload). */
    get server(): Server<WsData> {
      return listener.server;
    },
    wsClients: wsHandler.getClients(),
    sseClients: sseHandler.getClients(),
    getWsClientCount: () => wsHandler.size,
    getSseClientCount: () => sseHandler.size,
    /** Shutdown drain: refuse new connections and pulls; open WebSockets stay served. */
    beginDrain(): void {
      drainController.abort();
      listener.stop();
    },
    stop(): void {
      stopController.abort();
      unsubscribe();
      wsHandler.stopBroadcasts();
      sseHandler.closeAll();
      listener.stop();
    },
    /** New pair for new handshakes; open requests and WebSockets stay on the old one. */
    prepareTlsReload(material: TlsMaterial): TlsListenerSwap {
      return listener.prepareTlsReload(material);
    },
  };
}

export type HttpServer = ReturnType<typeof createHttpServer>;
