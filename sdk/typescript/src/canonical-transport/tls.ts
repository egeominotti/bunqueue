/** TLS configuration helpers for the portable canonical TCP transport. */
import { readFileSync } from 'node:fs';
import { isIP } from 'node:net';
import type { ClientTlsOptions } from '../../../../src/client/tcp/types/tls.js';

export const stripBrackets = (host: string): string =>
  host.startsWith('[') && host.endsWith(']') ? host.slice(1, -1) : host;

const readPem = (inline: ClientTlsOptions['ca'], file?: string) =>
  inline !== undefined ? inline : file !== undefined ? readFileSync(file) : undefined;

export function buildClientTls(
  tls: boolean | ClientTlsOptions | undefined,
  host?: string
): true | Record<string, unknown> | undefined {
  if (!tls) return undefined;
  const bareHost = host ? stripBrackets(host) : undefined;
  const defaultServername = bareHost && isIP(bareHost) === 0 ? bareHost : undefined;
  if (tls === true) {
    return { minVersion: 'TLSv1.2', ...(defaultServername && { servername: defaultServername }) };
  }
  const servername = tls.servername ?? defaultServername;
  const rawMin = (tls as { minVersion?: unknown }).minVersion;
  const minVersion = typeof rawMin === 'string' ? rawMin : 'TLSv1.2';
  const ca = readPem(tls.ca, tls.caFile);
  const cert = readPem(tls.cert, tls.certFile);
  const key = readPem(tls.key, tls.keyFile);
  return {
    minVersion,
    ...(tls.rejectUnauthorized !== undefined && { rejectUnauthorized: tls.rejectUnauthorized }),
    ...(ca !== undefined && { ca }),
    ...(cert !== undefined && { cert }),
    ...(key !== undefined && { key }),
    ...(tls.passphrase !== undefined && { passphrase: tls.passphrase }),
    ...(servername !== undefined && { servername }),
  };
}

export function tlsRequiresVerification(tls: boolean | ClientTlsOptions | undefined): boolean {
  return !!tls && (tls === true || tls.rejectUnauthorized !== false);
}
