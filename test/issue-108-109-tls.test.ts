/**
 * Issue #108 — TLS: a `data` event delivered before `open` destructured a null
 * `socket.data`, the TypeError escalated to the process unhandledRejection
 * handler, and the whole server shut down (pre-auth remote DoS on the TLS port).
 * Fix: lazy, idempotent per-socket init shared by `open`/`data`; guarded
 * `close`/`drain`. This test hammers concurrent TLS connections that write a
 * frame the instant the socket opens (plus abrupt early-abort TLS peers) and
 * asserts (a) no unhandledRejection fires, and (b) the server still answers.
 *
 * Issue #109 — TLS: the TCP client never authenticated the server. Bun.connect
 * does not reject an unauthorized peer, so a wrong pinned CA (even with
 * rejectUnauthorized:true) still round-tripped — encryption-only, MITM-open.
 * Fix: enforce Bun's computed `authorizationError` in a `handshake` handler.
 * This test drives the real client `createConnection` across the CA matrix.
 */

import { describe, test, expect, beforeAll, afterAll } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { decodeMessagePack as unpack, encodeMessagePack as pack } from '../src/shared/msgpack';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createConnection } from '../src/client/tcp/connection';

let tlsPort: number;
let certDir: string;
let CERT: string;
let KEY: string;
let OTHER_CERT: string;
let qm: QueueManager;
let server: TcpServer;

function genCert(cert: string, key: string): void {
  const gen = Bun.spawnSync([
    'openssl',
    'req',
    '-x509',
    '-newkey',
    'rsa:2048',
    '-keyout',
    key,
    '-out',
    cert,
    '-days',
    '2',
    '-nodes',
    '-subj',
    '/CN=localhost',
    '-addext',
    'subjectAltName=DNS:localhost,IP:127.0.0.1',
  ]);
  if (gen.exitCode !== 0) throw new Error(`openssl failed: ${gen.stderr.toString()}`);
}

beforeAll(() => {
  certDir = mkdtempSync(join(tmpdir(), 'bq-tls-108-'));
  CERT = join(certDir, 'cert.pem');
  KEY = join(certDir, 'key.pem');
  OTHER_CERT = join(certDir, 'other-cert.pem');
  genCert(CERT, KEY);
  genCert(OTHER_CERT, join(certDir, 'other-key.pem'));

  qm = new QueueManager();
  server = createTcpServer(qm, {
    port: 0,
    hostname: '127.0.0.1',
    tls: { certFile: CERT, keyFile: KEY },
  });
  tlsPort = server.server.port;
});

afterAll(() => {
  server.stop();
  qm.shutdown();
  rmSync(certDir, { recursive: true, force: true });
});

async function rawTlsPing(
  rejectUnauthorized = false,
  reqId = 'r'
): Promise<Record<string, unknown> | null> {
  return new Promise((resolve) => {
    const parser = new FrameParser();
    let settled = false;
    const finish = (v: Record<string, unknown> | null, s?: { end: () => void }) => {
      if (settled) return;
      settled = true;
      clearTimeout(t);
      try {
        s?.end();
      } catch {
        /* closed */
      }
      resolve(v);
    };
    const t = setTimeout(() => finish(null), 3000);
    void (Bun.connect as (o: unknown) => Promise<unknown>)({
      hostname: '127.0.0.1',
      port: tlsPort,
      tls: { rejectUnauthorized },
      socket: {
        open(s: { write: (d: Uint8Array) => void }) {
          s.write(FrameParser.frame(pack({ cmd: 'Ping', reqId })));
        },
        data(s: { end: () => void }, d: Buffer) {
          for (const f of parser.addData(d)) {
            finish(unpack(f) as Record<string, unknown>, s);
            return;
          }
        },
        error() {
          finish(null);
        },
        connectError() {
          finish(null);
        },
      },
    }).catch(() => finish(null));
  });
}

describe('#108 TLS concurrent burst and early-close connections must not crash the server', () => {
  test('concurrent immediate-write TLS connections and abrupt pre-data closes produce zero unhandledRejections', async () => {
    const rejections: unknown[] = [];
    const onRejection = (reason: unknown) => {
      rejections.push(reason);
    };
    process.on('unhandledRejection', onRejection);

    try {
      // Launch concurrent TLS clients that immediately write Ping on open alongside
      // raw TCP peers that connect and disconnect immediately before completing TLS.
      const pings = Array.from({ length: 16 }, (_, i) => rawTlsPing(false, `burst-${i}`));
      const earlyAborts = Array.from({ length: 8 }, () =>
        Bun.connect({
          hostname: '127.0.0.1',
          port: tlsPort,
          socket: {
            open(sock) {
              sock.terminate();
            },
            data() {},
            close() {},
            error() {},
          },
        }).catch(() => undefined)
      );

      const [pingResults] = await Promise.all([Promise.all(pings), Promise.all(earlyAborts)]);
      await Bun.sleep(50);

      expect(rejections).toEqual([]);
      for (let i = 0; i < pingResults.length; i++) {
        expect(pingResults[i]?.ok).toBe(true);
        expect(pingResults[i]?.reqId).toBe(`burst-${i}`);
      }
    } finally {
      process.off('unhandledRejection', onRejection);
    }
  });

  test('server still answers cleanly after concurrent TLS burst', async () => {
    const resp = await rawTlsPing(false, 'after-burst');
    expect(resp?.ok).toBe(true);
    expect(resp?.reqId).toBe('after-burst');
  });
});

describe('#109 TLS client must authenticate the server certificate', () => {
  const connect = (tls: unknown) =>
    createConnection({ host: 'localhost', port: tlsPort, tls } as never, 3000, {
      onData: () => {},
      onClose: () => {},
      onError: () => {},
    });

  test('right pinned CA is accepted', async () => {
    const { cleanup } = await connect({ caFile: CERT, rejectUnauthorized: true });
    cleanup();
    expect(true).toBe(true);
  });

  test('WRONG pinned CA with rejectUnauthorized:true is REJECTED', async () => {
    await expect(connect({ caFile: OTHER_CERT, rejectUnauthorized: true })).rejects.toThrow(
      /TLS verification failed/
    );
  });

  test('no CA + rejectUnauthorized:true (system CAs) REJECTS a self-signed server', async () => {
    await expect(connect({ rejectUnauthorized: true })).rejects.toThrow(/TLS verification failed/);
  });

  test('tls:true (system CAs) REJECTS a self-signed server', async () => {
    await expect(connect(true)).rejects.toThrow(/TLS verification failed/);
  });

  // rejectUnauthorized:false accepting a self-signed server: the SDK round trips
  // over TLS in tls.test.ts.

  // Regression: because a registered `handshake` handler makes Bun fire `open`
  // BEFORE the TLS handshake, the connect timeout must stay armed until we
  // actually resolve — clearing it in `open` (as an earlier revision did) left
  // the handshake phase unbounded, so a peer that completes TCP but stalls TLS
  // negotiation hung the promise forever. Here a plain-TCP server accepts the
  // socket and never speaks TLS; the TLS client must reject within the timeout.
  test('a stalled TLS handshake rejects within connectTimeout (no hang)', async () => {
    const held: Array<{ end?: () => void }> = [];
    const muteServer = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        open(s: { end?: () => void }) {
          held.push(s);
        },
        data() {},
        close() {},
      },
    });
    try {
      const start = Date.now();
      await expect(
        createConnection(
          { host: '127.0.0.1', port: muteServer.port, tls: { rejectUnauthorized: false } } as never,
          600,
          { onData: () => {}, onClose: () => {}, onError: () => {} }
        )
      ).rejects.toThrow(/timeout/i);
      // Must reject promptly (near connectTimeout), not hang until the test dies.
      expect(Date.now() - start).toBeLessThan(3000);
    } finally {
      muteServer.stop(true);
    }
  });
});
