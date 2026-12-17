/**
 * HTTP & WebSocket browser-origin and CORS security guards.
 *
 * - Spec-compliant Access-Control-Allow-Origin matching with Vary: Origin
 * - Cross-origin Origin / Sec-Fetch-Site validation on /ws upgrades and mutating routes
 * - Browser CSRF Content-Type guard for JSON-body endpoints
 */

const MUTATING_METHODS = new Set(['POST', 'PUT', 'PATCH', 'DELETE']);
const ALWAYS_FORBIDDEN_BODY_TYPES = new Set([
  'application/x-www-form-urlencoded',
  'multipart/form-data',
]);

function normalizeOrigin(raw: string): string | null {
  const trimmed = raw.trim();
  if (!trimmed || trimmed === 'null') return null;
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') return null;
    return parsed.origin.toLowerCase();
  } catch {
    return null;
  }
}

function isSameOriginWithHost(origin: string, req: Request): boolean {
  const host = req.headers.get('host')?.trim().toLowerCase();
  if (!host) return false;
  try {
    const parsed = new URL(origin);
    return parsed.host.toLowerCase() === host;
  } catch {
    return false;
  }
}

/**
 * Resolve the Access-Control-Allow-Origin header value for a response.
 * When `requestOrigin` is provided, reflects the exact matched origin (with Vary: Origin)
 * instead of a spec-invalid comma-joined list, and omits the header when empty/unmatched.
 */
export function resolveCorsHeaderValue(
  corsOrigins: Set<string>,
  requestOrigin?: string | null
): { allowOrigin: string | null; varyOrigin: boolean } {
  if (corsOrigins.size === 0) return { allowOrigin: null, varyOrigin: false };
  if (corsOrigins.has('*')) return { allowOrigin: '*', varyOrigin: false };
  if (requestOrigin !== undefined) {
    if (!requestOrigin) return { allowOrigin: null, varyOrigin: true };
    const normalized = normalizeOrigin(requestOrigin);
    if (normalized) {
      for (const allowed of corsOrigins) {
        const normAllowed = normalizeOrigin(allowed);
        if (normAllowed && normAllowed === normalized) {
          return { allowOrigin: requestOrigin.trim(), varyOrigin: true };
        }
      }
    }
    return { allowOrigin: null, varyOrigin: true };
  }
  return { allowOrigin: Array.from(corsOrigins).join(', '), varyOrigin: false };
}

/** Check whether a browser Origin is permitted for a cross-origin WebSocket or mutating request. */
export function isAllowedBrowserOrigin(
  req: Request,
  corsOrigins: Set<string>,
  explicitWildcardAllowed: boolean
): boolean {
  const rawOrigin = req.headers.get('origin');
  const secFetchSite = req.headers.get('sec-fetch-site')?.trim().toLowerCase();

  if (rawOrigin === null) {
    if (secFetchSite === 'cross-site') {
      return explicitWildcardAllowed && corsOrigins.has('*');
    }
    return true;
  }

  const normalized = normalizeOrigin(rawOrigin);
  if (!normalized) return false;
  if (isSameOriginWithHost(normalized, req)) return true;
  if (explicitWildcardAllowed && corsOrigins.has('*')) return true;
  for (const allowed of corsOrigins) {
    const normAllowed = normalizeOrigin(allowed);
    if (normAllowed && normAllowed === normalized) return true;
  }
  return false;
}

/** Reject untrusted browser origins on /ws upgrades and mutating HTTP methods. */
export function checkBrowserOrigin(
  req: Request,
  corsOrigins: Set<string>,
  explicitWildcardAllowed: boolean,
  isWebSocketUpgrade: boolean
): Response | null {
  if (!isWebSocketUpgrade && !MUTATING_METHODS.has(req.method)) return null;
  if (isAllowedBrowserOrigin(req, corsOrigins, explicitWildcardAllowed)) return null;
  return new Response(JSON.stringify({ ok: false, error: 'Forbidden: origin not allowed' }), {
    status: 403,
    headers: { 'Content-Type': 'application/json' },
  });
}

/** Reject browser simple-request non-JSON Content-Type on non-empty JSON bodies. */
export function checkJsonContentType(req: Request, bodyText: string): Response | null {
  if (!bodyText || bodyText.trim() === '') return null;
  const rawCt = req.headers.get('content-type');
  if (!rawCt) return null;
  const mediaType = rawCt.split(';', 1)[0].trim().toLowerCase();
  if (!mediaType || mediaType === 'application/json' || mediaType.endsWith('+json')) return null;
  if (ALWAYS_FORBIDDEN_BODY_TYPES.has(mediaType)) {
    return new Response(
      JSON.stringify({ ok: false, error: 'Unsupported Media Type: expected application/json' }),
      { status: 415, headers: { 'Content-Type': 'application/json' } }
    );
  }
  const hasBrowserSignal =
    req.headers.has('origin') || req.headers.has('sec-fetch-site') || req.headers.has('referer');
  if (hasBrowserSignal) {
    return new Response(
      JSON.stringify({ ok: false, error: 'Unsupported Media Type: expected application/json' }),
      { status: 415, headers: { 'Content-Type': 'application/json' } }
    );
  }
  return null;
}

/** Resolve trusted reverse-proxy hop count from config or TRUST_PROXY_HOPS env var. */
export function resolveTrustProxyHops(configured: number | undefined): number {
  if (configured !== undefined) {
    return Number.isFinite(configured) && configured >= 1 ? Math.floor(configured) : 1;
  }
  const envHops = Number.parseInt(Bun.env.TRUST_PROXY_HOPS ?? '1', 10);
  return Number.isFinite(envHops) && envHops >= 1 ? envHops : 1;
}

/** Normalize configured CORS origins list into a trimmed Set. */
export function normalizeCorsOrigins(origins: string[] | undefined): Set<string> {
  return new Set((origins ?? ['*']).map((o) => o.trim()).filter(Boolean));
}

/** Apply spec-compliant Access-Control-Allow-Origin and Vary headers onto a Response. */
export function applyCorsHeaders(
  res: Response,
  corsOrigins: Set<string>,
  reqOrigin: string | null
): Response {
  const { allowOrigin, varyOrigin } = resolveCorsHeaderValue(corsOrigins, reqOrigin);
  if (allowOrigin !== null) res.headers.set('Access-Control-Allow-Origin', allowOrigin);
  else res.headers.delete('Access-Control-Allow-Origin');
  if (varyOrigin) {
    const existing = res.headers.get('Vary');
    if (!existing) {
      res.headers.set('Vary', 'Origin');
    } else if (!existing.split(',').some((v) => v.trim().toLowerCase() === 'origin')) {
      res.headers.set('Vary', `${existing}, Origin`);
    }
  }
  return res;
}
