import { afterAll, describe, expect, test } from 'bun:test';
import { connect, createServer, type Socket } from 'node:net';
import { createServer as createTlsServer, createSecureContext } from 'node:tls';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { once } from 'node:events';
import { QueueManager } from '../src/application/queueManager';
import { decodeMessagePack as unpack, encodeMessagePack as pack } from '../src/shared/msgpack';
import { FrameParser } from '../src/infrastructure/server/protocol/frameParser';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { createConnection as nativeConnection } from '../src/client/tcp/transport';
import { getPoolKey } from '../src/client/tcp/poolKey';
import { Queue } from '../src/client/queue';
import { Worker } from '../src/client/worker';
import { FlowProducer } from '../src/client/flow';
import { QueueEvents } from '../src/client/events';
import { closeAllSharedPools } from '../src/client/tcpPool';
import { createConnection as portableConnection } from '../sdk/typescript/src/canonical-transport/transport';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

/** Forward raw bytes verbatim from a TLS/mTLS/UDS listener to a real bunqueue TCP broker. */
function pipeToBroker(client: Socket, upstreamPort: number, sockets: Set<Socket>): void {
  sockets.add(client);
  const upstream = connect({ host: '127.0.0.1', port: upstreamPort });
  sockets.add(upstream);
  const cleanup = () => {
    sockets.delete(client);
    sockets.delete(upstream);
    if (!client.destroyed) client.destroy();
    if (!upstream.destroyed) upstream.destroy();
  };
  client.on('error', cleanup);
  upstream.on('error', cleanup);
  client.on('close', cleanup);
  upstream.on('close', cleanup);
  client.pipe(upstream);
  upstream.pipe(client);
}

const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterAll(() => {
  closeAllSharedPools();
  for (const dir of tempDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function generateCaAndCerts() {
  const dir = makeTempDir('bq-wave1-tls-');
  const run = (args: string[]) => {
    const res = Bun.spawnSync(['openssl', ...args], { cwd: dir, stdout: 'pipe', stderr: 'pipe' });
    if (res.exitCode !== 0) throw new Error(`openssl failed: ${res.stderr.toString()}`);
  };
  const ext = join(dir, 'san.cnf');
  Bun.write(
    ext,
    [
      '[req]',
      'distinguished_name = dn',
      '[dn]',
      '[san]',
      'subjectAltName = DNS:localhost,DNS:sni.example.test,IP:127.0.0.1',
    ].join('\n')
  );
  // CA
  run([
    'req',
    '-x509',
    '-newkey',
    'rsa:2048',
    '-keyout',
    'ca.key',
    '-out',
    'ca.crt',
    '-days',
    '1',
    '-nodes',
    '-subj',
    '/CN=TestCA',
  ]);
  // Server cert signed by CA
  run([
    'req',
    '-newkey',
    'rsa:2048',
    '-keyout',
    'server.key',
    '-out',
    'server.csr',
    '-nodes',
    '-subj',
    '/CN=localhost',
  ]);
  run([
    'x509',
    '-req',
    '-in',
    'server.csr',
    '-CA',
    'ca.crt',
    '-CAkey',
    'ca.key',
    '-CAcreateserial',
    '-out',
    'server.crt',
    '-days',
    '1',
    '-extfile',
    ext,
    '-extensions',
    'san',
  ]);
  // Client cert signed by CA (for mTLS)
  run([
    'req',
    '-newkey',
    'rsa:2048',
    '-keyout',
    'client.key',
    '-out',
    'client.csr',
    '-nodes',
    '-subj',
    '/CN=TestClient',
  ]);
  run([
    'x509',
    '-req',
    '-in',
    'client.csr',
    '-CA',
    'ca.crt',
    '-CAkey',
    'ca.key',
    '-CAcreateserial',
    '-out',
    'client.crt',
    '-days',
    '1',
  ]);
  return {
    dir,
    caFile: join(dir, 'ca.crt'),
    serverCertFile: join(dir, 'server.crt'),
    serverKeyFile: join(dir, 'server.key'),
    clientCertFile: join(dir, 'client.crt'),
    clientKeyFile: join(dir, 'client.key'),
    caPem: readFileSync(join(dir, 'ca.crt'), 'utf8'),
    serverCertPem: readFileSync(join(dir, 'server.crt'), 'utf8'),
    serverKeyPem: readFileSync(join(dir, 'server.key'), 'utf8'),
    clientCertPem: readFileSync(join(dir, 'client.crt'), 'utf8'),
    clientKeyPem: readFileSync(join(dir, 'client.key'), 'utf8'),
  };
}

describe('transport hardening (W1-2, W1-3)', () => {
  test('portable transport uses resolved host:port in error description instead of undefined:undefined', async () => {
    const server = createServer();
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as { port: number }).port;
    server.close();
    await once(server, 'close');

    // Omit host so default 'localhost' is resolved
    await expect(
      portableConnection({ port }, 1000, {
        onData: () => {},
        onClose: () => {},
        onError: () => {},
      })
    ).rejects.toThrow(`localhost:${port}`);
  });

  test('portable transport enforces MAX_WRITE_QUEUE_BYTES before writing and destroys with an explicit Error', async () => {
    const qm = new QueueManager();
    const broker = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const proxy = new RealTcpFaultProxy({ upstreamPort: broker.server.port });

    let observedError: Error | undefined;
    let resolveClose!: () => void;
    const closed = new Promise<void>((res) => {
      resolveClose = res;
    });

    try {
      const conn = await portableConnection({ host: '127.0.0.1', port: proxy.port }, 2000, {
        onData: () => {},
        onClose: () => resolveClose(),
        onError: (err) => {
          observedError = err;
        },
      });
      // Single payload exceeding 64 MiB must be rejected BEFORE writing to socket
      const oversized = new Uint8Array(64 * 1024 * 1024 + 1024);
      conn.socket.write(oversized);
      await closed;
      expect(observedError).toBeInstanceOf(Error);
      expect(observedError?.message).toMatch(/write queue|overflow|exceeds/i);
      expect(proxy.commands.length).toBe(0);
    } finally {
      proxy.stop();
      broker.stop();
      qm.shutdown();
    }
  });
});

describe('full TLS, SNI, mTLS, and Unix socketPath support (W1-6)', () => {
  const certs = generateCaAndCerts();

  test.each([
    ['native', nativeConnection],
    ['portable', portableConnection],
  ] as const)(
    '%s supports inline ca, caFile, rejectUnauthorized:false, untrusted rejection, and SNI servername',
    async (_name, connect) => {
      const seenSni: string[] = [];
      const qm = new QueueManager();
      const broker = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
      const sockets = new Set<Socket>();
      const server = createTlsServer(
        {
          cert: certs.serverCertPem,
          key: certs.serverKeyPem,
          SNICallback: (servername, cb) => {
            seenSni.push(servername);
            cb(
              null,
              createSecureContext({
                cert: certs.serverCertPem,
                key: certs.serverKeyPem,
              })
            );
          },
        },
        (socket) => pipeToBroker(socket, broker.server.port, sockets)
      );
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');
      const port = (server.address() as { port: number }).port;

      const pingWith = async (tls: Parameters<typeof connect>[0]['tls']) => {
        let resolveFrame!: (msg: Record<string, unknown>) => void;
        const reply = new Promise<Record<string, unknown>>((res) => {
          resolveFrame = res;
        });
        const conn = await connect({ host: '127.0.0.1', port, tls }, 3000, {
          onData: (f) => resolveFrame(unpack(f)),
          onClose: () => {},
          onError: () => {},
        });
        try {
          conn.socket.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: 'p1' })));
          return await reply;
        } finally {
          conn.socket.end();
        }
      };

      const expectBrokerPong = (res: Record<string, unknown>, reqId: string) => {
        expect(res.ok).toBe(true);
        expect(res.reqId).toBe(reqId);
        expect((res.data as { pong?: boolean } | undefined)?.pong).toBe(true);
      };

      try {
        // 1. Untrusted rejected by default
        await expect(
          connect({ host: '127.0.0.1', port, tls: true }, 2000, {
            onData: () => {},
            onClose: () => {},
            onError: () => {},
          })
        ).rejects.toThrow();

        // 2. Inline CA string + explicit SNI servername
        expectBrokerPong(await pingWith({ ca: certs.caPem, servername: 'sni.example.test' }), 'p1');
        expect(seenSni).toContain('sni.example.test');

        // 3. Inline CA Buffer
        expectBrokerPong(await pingWith({ ca: Buffer.from(certs.caPem) }), 'p1');

        // 4. caFile
        expectBrokerPong(await pingWith({ caFile: certs.caFile }), 'p1');

        // 5. rejectUnauthorized: false
        expectBrokerPong(await pingWith({ rejectUnauthorized: false }), 'p1');
      } finally {
        for (const s of sockets) s.destroy();
        server.close();
        await once(server, 'close');
        broker.stop();
        qm.shutdown();
      }
    }
  );

  test.each([
    ['native', nativeConnection],
    ['portable', portableConnection],
  ] as const)('%s supports mTLS client cert/key (inline and file)', async (_name, connect) => {
    const qm = new QueueManager();
    const broker = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const sockets = new Set<Socket>();
    const server = createTlsServer(
      {
        cert: certs.serverCertPem,
        key: certs.serverKeyPem,
        ca: certs.caPem,
        requestCert: true,
        rejectUnauthorized: true,
      },
      (socket) => pipeToBroker(socket, broker.server.port, sockets)
    );
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as { port: number }).port;

    try {
      for (const tls of [
        { ca: certs.caPem, cert: certs.clientCertPem, key: certs.clientKeyPem },
        { caFile: certs.caFile, certFile: certs.clientCertFile, keyFile: certs.clientKeyFile },
      ]) {
        let resolveFrame!: (msg: Record<string, unknown>) => void;
        const reply = new Promise<Record<string, unknown>>((res) => {
          resolveFrame = res;
        });
        const conn = await connect({ host: '127.0.0.1', port, tls }, 3000, {
          onData: (f) => resolveFrame(unpack(f)),
          onClose: () => {},
          onError: () => {},
        });
        try {
          conn.socket.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: 'mtls' })));
          const res = await reply;
          expect(res.ok).toBe(true);
          expect(res.reqId).toBe('mtls');
          expect((res.data as { pong?: boolean } | undefined)?.pong).toBe(true);
        } finally {
          conn.socket.end();
        }
      }
    } finally {
      for (const s of sockets) s.destroy();
      server.close();
      await once(server, 'close');
      broker.stop();
      qm.shutdown();
    }
  });

  test.each([
    ['native', nativeConnection],
    ['portable', portableConnection],
  ] as const)('%s connects over real Unix domain socketPath', async (_name, connect) => {
    const dir = makeTempDir('bq-wave1-unix-');
    const socketPath = join(dir, 'broker.sock');
    const qm = new QueueManager();
    const broker = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const sockets = new Set<Socket>();
    const server = createServer((socket) => pipeToBroker(socket, broker.server.port, sockets));
    server.listen(socketPath);
    await once(server, 'listening');

    try {
      let resolveFrame!: (msg: Record<string, unknown>) => void;
      const reply = new Promise<Record<string, unknown>>((res) => {
        resolveFrame = res;
      });
      const conn = await connect({ socketPath }, 2000, {
        onData: (f) => resolveFrame(unpack(f)),
        onClose: () => {},
        onError: () => {},
      });
      try {
        conn.socket.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: 'u1' })));
        const res = await reply;
        expect(res.ok).toBe(true);
        expect(res.reqId).toBe('u1');
        expect((res.data as { pong?: boolean } | undefined)?.pong).toBe(true);
      } finally {
        conn.socket.end();
      }
    } finally {
      for (const s of sockets) s.destroy();
      server.close();
      await once(server, 'close');
      broker.stop();
      qm.shutdown();
    }
  });

  test('poolKey hashes inline PEM secrets and distinguishes TLS options and socketPath', () => {
    const secretKeyPem =
      '-----BEGIN PRIVATE KEY-----\nSUPER_SECRET_KEY_MATERIAL\n-----END PRIVATE KEY-----';
    const secretPass = 'top-secret-passphrase-123';
    const keyA = getPoolKey({
      host: '127.0.0.1',
      port: 6789,
      tls: {
        ca: certs.caPem,
        cert: certs.clientCertPem,
        key: secretKeyPem,
        passphrase: secretPass,
        servername: 'a.test',
      },
    });
    const keyB = getPoolKey({
      host: '127.0.0.1',
      port: 6789,
      tls: {
        ca: certs.caPem,
        cert: certs.clientCertPem,
        key: secretKeyPem,
        passphrase: secretPass,
        servername: 'b.test',
      },
    });
    expect(keyA).not.toContain('SUPER_SECRET_KEY_MATERIAL');
    expect(keyA).not.toContain(secretPass);
    expect(keyA).not.toBe(keyB);

    const unixA = getPoolKey({ socketPath: '/tmp/a.sock' });
    const unixB = getPoolKey({ socketPath: '/tmp/b.sock' });
    expect(unixA).not.toBe(unixB);
  });

  test('Queue, Worker, FlowProducer, and QueueEvents forward socketPath and reconnect/timeout options', () => {
    const conn = {
      socketPath: '/tmp/bq-forward-test.sock',
      connectTimeout: 1234,
      autoReconnect: false,
      maxReconnectAttempts: 2,
      reconnectDelay: 250,
      maxReconnectDelay: 4000,
      maxPingFailures: 7,
    };

    const q = new Queue('forward-q', { embedded: false, connection: { ...conn, poolSize: 1 } });
    const w = new Worker('forward-q', async () => {}, {
      embedded: false,
      autorun: false,
      connection: { ...conn, poolSize: 1 },
    });
    const f = new FlowProducer({ embedded: false, connection: { ...conn, poolSize: 1 } });
    const qe = new QueueEvents('forward-q', { embedded: false, connection: conn });
    qe.on('error', () => {});

    try {
      const qOpts = (q as unknown as { tcpPool: { options: Record<string, unknown> } }).tcpPool
        .options;
      const wOpts = (w as unknown as { tcp: { options: Record<string, unknown> } }).tcp.options;
      const fOpts = (f as unknown as { tcp: { options: Record<string, unknown> } }).tcp.options;
      const qeOpts = (
        qe as unknown as { subscription: { client: { options: Record<string, unknown> } } }
      ).subscription.client.options;

      for (const opts of [qOpts, wOpts, fOpts, qeOpts]) {
        expect(opts.socketPath).toBe(conn.socketPath);
        expect(opts.connectTimeout).toBe(1234);
        expect(opts.autoReconnect).toBe(false);
        expect(opts.maxReconnectAttempts).toBe(2);
        expect(opts.reconnectDelay).toBe(250);
        expect(opts.maxReconnectDelay).toBe(4000);
        expect(opts.maxPingFailures).toBe(7);
      }
    } finally {
      qe.close();
      void q.close();
      void w.close();
      void f.close();
    }
  });
});
