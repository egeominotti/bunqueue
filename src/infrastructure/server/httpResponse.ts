import { resolveCorsHeaderValue } from './httpSecurity';

/** Build a JSON response with optional spec-compliant CORS headers. */
export function jsonResponse(
  data: unknown,
  status = 200,
  corsOrigins?: Set<string>,
  requestOrigin?: string | null
): Response {
  const headers: Record<string, string> = {
    'Content-Type': 'application/json',
  };

  if (corsOrigins) {
    const { allowOrigin, varyOrigin } = resolveCorsHeaderValue(corsOrigins, requestOrigin);
    if (allowOrigin !== null) headers['Access-Control-Allow-Origin'] = allowOrigin;
    if (varyOrigin) headers.Vary = 'Origin';
  }

  return new Response(JSON.stringify(data), { status, headers });
}
