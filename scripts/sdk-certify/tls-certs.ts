import { execFileSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { connect, type AddressInfo, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer as createTlsServer, type TLSSocket } from 'node:tls';

export interface EphemeralCerts {
  readonly dir: string;
  readonly caCertPath: string;
  readonly caKeyPath: string;
  readonly caPem: string;
  readonly serverCertPath: string;
  readonly serverKeyPath: string;
  readonly serverCertPem: string;
  readonly serverKeyPem: string;
  readonly clientCertPath: string;
  readonly clientKeyPath: string;
  readonly clientCertPem: string;
  readonly clientKeyPem: string;
  readonly untrustedCaPem: string;
  readonly untrustedClientCertPem: string;
  readonly untrustedClientKeyPem: string;
  cleanup(): void;
}

export interface MtlsProxyHandle {
  readonly port: number;
  close(): Promise<void>;
}

function runOpenssl(cwd: string, args: readonly string[]): void {
  try {
    execFileSync('openssl', [...args], {
      cwd,
      stdio: ['ignore', 'pipe', 'pipe'],
      encoding: 'utf8',
    });
  } catch (error) {
    const stderr =
      typeof error === 'object' && error !== null && 'stderr' in error
        ? String((error as { stderr?: unknown }).stderr ?? '')
        : '';
    throw new Error(`openssl ${args[0] ?? ''} failed: ${stderr || String(error)}`, {
      cause: error,
    });
  }
}

function createCa(cwd: string, prefix: string, subject: string): void {
  runOpenssl(cwd, [
    'req',
    '-x509',
    '-newkey',
    'rsa:2048',
    '-keyout',
    `${prefix}.key`,
    '-out',
    `${prefix}.crt`,
    '-days',
    '1',
    '-nodes',
    '-subj',
    subject,
  ]);
}

function issueSignedCert(
  cwd: string,
  prefix: string,
  caPrefix: string,
  subject: string,
  extPath?: string
): void {
  runOpenssl(cwd, [
    'req',
    '-newkey',
    'rsa:2048',
    '-keyout',
    `${prefix}.key`,
    '-out',
    `${prefix}.csr`,
    '-nodes',
    '-subj',
    subject,
  ]);
  const signArgs = [
    'x509',
    '-req',
    '-in',
    `${prefix}.csr`,
    '-CA',
    `${caPrefix}.crt`,
    '-CAkey',
    `${caPrefix}.key`,
    '-CAcreateserial',
    '-out',
    `${prefix}.crt`,
    '-days',
    '1',
    ...(extPath ? ['-extfile', extPath, '-extensions', 'san'] : []),
  ];
  runOpenssl(cwd, signArgs);
}

export function generateEphemeralCerts(): EphemeralCerts {
  const dir = mkdtempSync(join(tmpdir(), 'bq-cert-tls-'));
  try {
    const extPath = join(dir, 'san.cnf');
    writeFileSync(
      extPath,
      '[req]\ndistinguished_name = dn\n[dn]\n[san]\nsubjectAltName = DNS:localhost,IP:127.0.0.1,IP:::1\n',
      'utf8'
    );
    createCa(dir, 'ca', '/CN=BunqueueCertCA');
    issueSignedCert(dir, 'server', 'ca', '/CN=localhost', extPath);
    issueSignedCert(dir, 'client', 'ca', '/CN=BunqueueCertClient');
    createCa(dir, 'untrusted-ca', '/CN=UntrustedCertCA');
    issueSignedCert(dir, 'untrusted-client', 'untrusted-ca', '/CN=UntrustedClient');

    const read = (file: string) => readFileSync(join(dir, file), 'utf8');
    return {
      dir,
      caCertPath: join(dir, 'ca.crt'),
      caKeyPath: join(dir, 'ca.key'),
      caPem: read('ca.crt'),
      serverCertPath: join(dir, 'server.crt'),
      serverKeyPath: join(dir, 'server.key'),
      serverCertPem: read('server.crt'),
      serverKeyPem: read('server.key'),
      clientCertPath: join(dir, 'client.crt'),
      clientKeyPath: join(dir, 'client.key'),
      clientCertPem: read('client.crt'),
      clientKeyPem: read('client.key'),
      untrustedCaPem: read('untrusted-ca.crt'),
      untrustedClientCertPem: read('untrusted-client.crt'),
      untrustedClientKeyPem: read('untrusted-client.key'),
      cleanup() {
        rmSync(dir, { recursive: true, force: true });
      },
    };
  } catch (error) {
    rmSync(dir, { recursive: true, force: true });
    throw error;
  }
}

export async function startMtlsProxyServer(
  targetPort: number,
  certs: EphemeralCerts,
  targetHost = '127.0.0.1'
): Promise<MtlsProxyHandle> {
  const activeSockets = new Set<Socket | TLSSocket>();
  const server = createTlsServer(
    {
      cert: certs.serverCertPem,
      key: certs.serverKeyPem,
      ca: certs.caPem,
      requestCert: true,
      rejectUnauthorized: true,
      minVersion: 'TLSv1.2',
    },
    (tlsSocket) => {
      activeSockets.add(tlsSocket);
      const upstream = connect({ host: targetHost, port: targetPort });
      activeSockets.add(upstream);
      const detach = () => {
        activeSockets.delete(tlsSocket);
        activeSockets.delete(upstream);
        if (!tlsSocket.destroyed) tlsSocket.destroy();
        if (!upstream.destroyed) upstream.destroy();
      };
      tlsSocket.pipe(upstream);
      upstream.pipe(tlsSocket);
      tlsSocket.on('error', detach);
      upstream.on('error', detach);
      tlsSocket.on('close', detach);
      upstream.on('close', detach);
    }
  );
  server.on('tlsClientError', () => {});
  server.on('error', () => {});

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address() as AddressInfo | null;
  if (!address || typeof address.port !== 'number') {
    server.close();
    throw new Error('Failed to obtain mTLS proxy listening port');
  }

  let closed = false;
  return {
    port: address.port,
    async close() {
      if (closed) return;
      closed = true;
      for (const socket of activeSockets) socket.destroy();
      activeSockets.clear();
      await new Promise<void>((resolveClose) => {
        server.close(() => resolveClose());
      });
    },
  };
}
