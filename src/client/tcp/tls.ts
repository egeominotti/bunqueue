import { readFileSync } from 'node:fs';
import { isIP } from 'node:net';
import type { ClientTlsOptions } from './types';

interface TlsCipherSocket {
  readonly getCipher?: () => { readonly name?: string | null } | null;
}

export const stripBrackets = (host: string): string =>
  host.startsWith('[') && host.endsWith(']') ? host.slice(1, -1) : host;

export function buildClientTls(
  tls: boolean | ClientTlsOptions | undefined,
  host?: string
): true | Record<string, unknown> | undefined {
  if (!tls) return undefined;
  const bareHost = host ? stripBrackets(host) : host;
  const defaultServerName = bareHost && isIP(bareHost) === 0 ? bareHost : undefined;
  if (tls === true) return defaultServerName ? { serverName: defaultServerName } : true;
  const serverName = tls.servername ?? defaultServerName;
  const ca =
    tls.ca !== undefined ? tls.ca : tls.caFile !== undefined ? readFileSync(tls.caFile) : undefined;
  const cert =
    tls.cert !== undefined
      ? tls.cert
      : tls.certFile !== undefined
        ? readFileSync(tls.certFile)
        : undefined;
  const key =
    tls.key !== undefined
      ? tls.key
      : tls.keyFile !== undefined
        ? readFileSync(tls.keyFile)
        : undefined;
  return {
    ...(tls.rejectUnauthorized !== undefined && { rejectUnauthorized: tls.rejectUnauthorized }),
    ...(ca !== undefined && { ca }),
    ...(cert !== undefined && { cert }),
    ...(key !== undefined && { key }),
    ...(tls.passphrase !== undefined && { passphrase: tls.passphrase }),
    ...(serverName !== undefined && { serverName }),
  };
}

export function tlsRequiresVerification(tls: boolean | ClientTlsOptions | undefined): boolean {
  if (!tls) return false;
  if (tls === true) return true;
  return tls.rejectUnauthorized !== false;
}

const TLS_TRANSPORT_ERROR_CODES = new Set([
  'ECONNRESET',
  'EPROTO',
  'ETIMEDOUT',
  'EPIPE',
  'ECONNABORTED',
  'ERR_TLS_HANDSHAKE_TIMEOUT',
]);

/**
 * Distinguishes a failed TLS handshake (early TCP reset, plaintext non-TLS peer,
 * TLS alert, or unnegotiated cipher) from a completed TLS session whose only
 * warning is certificate/hostname verification under `rejectUnauthorized: false`.
 */
export function isTlsTransportFailure(
  socket: TlsCipherSocket,
  authorizationError: Error | null
): boolean {
  if (!authorizationError) return true;
  const code = (authorizationError as { code?: unknown }).code;
  if (
    typeof code === 'string' &&
    (TLS_TRANSPORT_ERROR_CODES.has(code) ||
      code.startsWith('ERR_SSL_') ||
      code.startsWith('ERR_SOCKET_'))
  ) {
    return true;
  }
  const getCipher = socket.getCipher;
  if (typeof getCipher !== 'function') return false;
  try {
    const cipher = getCipher.call(socket);
    return !cipher || typeof cipher.name !== 'string' || cipher.name.length === 0;
  } catch {
    return true;
  }
}
