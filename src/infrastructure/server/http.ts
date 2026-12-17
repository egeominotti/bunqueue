/** HTTP Server - REST API, SSE, and WebSocket support */

import type { Server } from 'bun';
import type { QueueManager } from '../../application/queueManager';
import type { HandlerContext } from './types';
import { uuid } from '../../shared/hash';
import type { JobEvent } from '../../domain/types/queue';
import { getRateLimiter, rateLimiterEnvConfig } from './rateLimiter';
import { SseHandler } from './sseHandler';
import { WsHandler, type WsData } from './wsHandler';
import { createHttpWebSocketHandlers } from './ws/httpWebSocket';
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
import {
  applyCorsHeaders,
  checkBrowserOrigin,
  normalizeCorsOrigins,
  resolveCorsHeaderValue,
  resolveTrustProxyHops,
} from './httpSecurity';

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
  /** Number of trusted reverse-proxy hops when reading X-Forwarded-For from the right (default 1). */
  trustProxyHops?: number;
  /** Current TCP client count, supplied by the TCP server when available. */
  getTcpConnectionCount?: () => number;
  /** Native TLS termination (https/wss). Protocol and routes are unchanged. */
  tls?: TlsServerOptions;
}

/** Create and start HTTP server */
export function createHttpServer(queueManager: QueueManager, config: HttpServerConfig) {
  rateLimiterEnvConfig(); // A malformed RATE_LIMIT_* fails startup, not every request.
  const authTokens = new Set(config.authTokens ?? []);
  const explicitCors = config.corsOrigins !== undefined;
  const corsOrigins = normalizeCorsOrigins(config.corsOrigins);
  const trustProxy = config.trustProxy ?? Bun.env.TRUST_PROXY === 'true';
  const trustProxyHops = resolveTrustProxyHops(config.trustProxyHops);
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

  const applyCors = (res: Response, reqOrigin: string | null): Response =>
    applyCorsHeaders(res, corsOrigins, reqOrigin);
  const withCors = async (
    r: Response | Promise<Response>,
    reqOrigin: string | null
  ): Promise<Response> => applyCorsHeaders(await r, corsOrigins, reqOrigin);

  const fetch = async (req: Request, server: Server<WsData>) => {
    const url = new URL(req.url);
    const path = url.pathname;
    const reqOrigin = req.headers.get('origin');

    // CORS preflight
    if (req.method === 'OPTIONS') {
      return corsResponse(corsOrigins, reqOrigin);
    }

    // Browser cross-origin defense (CSRF / CSWSH)
    const isWsUpgrade = path === '/ws' || path.startsWith('/ws/');
    const originDenied = checkBrowserOrigin(req, corsOrigins, explicitCors, isWsUpgrade);
    if (originDenied) return originDenied;

    // Health endpoints (no auth, no rate limit)
    if (path === '/health') {
      return withCors(
        healthEndpointDurable(
          queueManager,
          wsHandler.size,
          sseHandler.size,
          config.getTcpConnectionCount?.() ?? 0
        ),
        reqOrigin
      );
    }
    if (path === '/healthz' || path === '/live') {
      return withCors(new Response('OK', { status: 200 }), reqOrigin);
    }
    if (path === '/ready') {
      return applyCors(
        readinessEndpoint(queueManager, corsOrigins, drainController.signal.aborted),
        reqOrigin
      );
    }

    const denyIfUnauth = (request: Request): Response | null => {
      const denied = checkAuth(request, authTokens, corsOrigins);
      if (denied) {
        queueManager.emitDashboardEvent('auth:failed', { transport: 'http' });
        return applyCors(denied, reqOrigin);
      }
      return null;
    };

    // Rate limiting (authenticated settlement/heartbeat routes bypass to avoid lease expiry under SNAT)
    const clientIp = resolveClientIp(req, server, trustProxy, trustProxyHops);
    const settlementBypass =
      isHttpSettlementRoute(req.method, path) && checkAuth(req, authTokens, corsOrigins) === null;
    if (!settlementBypass && !getRateLimiter().isAllowed(clientIp)) {
      queueManager.emitDashboardEvent('ratelimit:hit', { clientId: clientIp });
      return jsonResponse({ ok: false, error: 'Rate limit exceeded' }, 429, corsOrigins, reqOrigin);
    }

    // Debug endpoints (rate-limited and require auth)
    if (path === '/gc' && req.method === 'POST') {
      const denied = denyIfUnauth(req);
      if (denied) return denied;
      return withCors(gcEndpoint(queueManager), reqOrigin);
    }
    if (path === '/heapstats' && req.method === 'GET') {
      const denied = denyIfUnauth(req);
      if (denied) return denied;
      return withCors(heapStatsEndpoint(queueManager), reqOrigin);
    }

    // WebSocket upgrade
    if (path === '/ws' || path.startsWith('/ws/')) {
      const denied = denyIfUnauth(req);
      if (denied) return denied;
      if (!wsHandler.canAccept()) {
        return jsonResponse(
          { ok: false, error: 'Too many WebSocket connections' },
          503,
          corsOrigins,
          reqOrigin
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
      const { allowOrigin } = resolveCorsHeaderValue(corsOrigins, reqOrigin);
      const res = sseHandler.createResponse(queueFilter, allowOrigin ?? '', lastEventId);
      if (res.status === 200) server.timeout?.(req, 0);
      return applyCors(res, reqOrigin);
    }

    // Prometheus metrics
    if (path === '/prometheus' && req.method === 'GET') {
      if (config.requireAuthForMetrics) {
        if (authTokens.size === 0) {
          return jsonResponse(
            { ok: false, error: 'Metrics authentication is enabled but no tokens are configured' },
            503,
            corsOrigins,
            reqOrigin
          );
        }
        const denied = denyIfUnauth(req);
        if (denied) return denied;
      }
      return applyCors(
        new Response(queueManager.getPrometheusMetrics(), {
          headers: { 'Content-Type': 'text/plain; version=0.0.4; charset=utf-8' },
        }),
        reqOrigin
      );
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
      return applyCors(res, reqOrigin);
    } catch (err) {
      if (err instanceof URIError) {
        return jsonResponse(
          { ok: false, error: 'Malformed URL encoding' },
          400,
          corsOrigins,
          reqOrigin
        );
      }
      return jsonResponse(
        { ok: false, error: sanitizeServerError(err) },
        500,
        corsOrigins,
        reqOrigin
      );
    }
  };

  const websocket = createHttpWebSocketHandlers({
    queueManager,
    authTokens,
    drainSignal: drainController.signal,
    wsHandler,
  });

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
