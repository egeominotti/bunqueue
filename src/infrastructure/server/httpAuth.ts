/**
 * HTTP bearer-token authentication shared by the REST, WebSocket upgrade, SSE and
 * debug endpoints of the HTTP server.
 */

import { isBlankToken } from '../../config/auth';
import { constantTimeEqual } from '../../shared/hash';
import { jsonResponse } from './httpEndpoints';

/**
 * Validate auth token against valid tokens set, both sides trimmed (as the TCP `Auth`
 * command compares them). A missing header reads as `''`, so a blank presented or
 * configured token never matches, even if one reached the set (config validation
 * already refuses it): an empty token must not authenticate.
 */
const MAX_CLIENT_IP_LENGTH = 128;

function validateAuthToken(token: string, authTokens: Set<string>): boolean {
  if (isBlankToken(token)) return false;
  const presented = token.trim();
  let matched = false;
  for (const validToken of authTokens) {
    if (!isBlankToken(validToken) && constantTimeEqual(presented, validToken.trim())) {
      matched = true;
    }
  }
  return matched;
}

/** Check auth and return 401 response if invalid, or null if OK */
export function checkAuth(
  req: Request,
  authTokens: Set<string>,
  corsOrigins?: Set<string>
): Response | null {
  if (authTokens.size === 0) return null;
  const rawAuth = req.headers.get('Authorization') ?? '';
  const token = rawAuth.trim().replace(/^Bearer[ \t]+/i, '');
  if (!validateAuthToken(token, authTokens)) {
    return jsonResponse({ ok: false, error: 'Unauthorized' }, 401, corsOrigins);
  }
  return null;
}

/** Resolve client IP for rate limiting: peer socket address by default, proxy headers only if trusted. */
export function resolveClientIp(
  req: Request,
  server: { requestIP?: (request: Request) => { address: string } | null },
  trustProxy: boolean
): string {
  const xff = trustProxy ? (req.headers.get('x-forwarded-for')?.split(',')[0]?.trim() ?? '') : '';
  const realIp = trustProxy ? (req.headers.get('x-real-ip')?.trim() ?? '') : '';
  const peerIp = server.requestIP?.(req)?.address?.trim() ?? '';
  const resolved = xff || realIp || peerIp || 'unknown';
  return resolved.length > MAX_CLIENT_IP_LENGTH
    ? resolved.slice(0, MAX_CLIENT_IP_LENGTH)
    : resolved;
}
