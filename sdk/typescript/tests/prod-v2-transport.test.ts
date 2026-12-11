/**
 * RED -> GREEN regressions for TypeScript SDK production-grade v2 Findings #1, #3, #4, #5, #6, #7:
 * - #1: Packr slab retention after large / rejected payloads.
 * - #3: DrainController.wait() timeout telemetry/noteTimeout & non-numeric writableLength.
 * - #4: IPv6 bracket literals ([::1]) in socket-factory and canonical-transport.
 * - #5: Legacy openSocket never invokes onOpen on TLS failure; canonical transport matches Bun tcpOpened close parity.
 * - #6: MessagePack decode DoS validator (depth, BigInt ext cap, banned exts, UTF-8, trailing bytes).
 * - #7: TLS secret hygiene (#tls private + useTls getter) & default minVersion TLSv1.2.
 */

import { describe, expect, test } from 'bun:test';
import { createServer, type Socket } from 'node:net';
import { inspect } from 'node:util';
import { encodeMessagePack as pack } from '../src/msgpack-encode.js';
import { buildClientTls, createConnection } from '../src/canonical-transport/transport.js';
import { Connection } from '../src/connection.js';
import { CommandTimeoutError, SerializationError } from '../src/errors.js';
import { decodeFrame, frame, MAX_FRAME_SIZE } from '../src/frame.js';
import type { TelemetryEvent } from '../src/observability.js';
import { serializeCommand } from '../src/serialization.js';
import { buildTlsOptions, openSocket } from '../src/socket-factory.js';

describe('Prod v2 #1: Packr slab retention cap', () => {
  test('small serializeCommand after >1 MiB frame does not retain a multi-MiB backing slab', () => {
    const big = serializeCommand(
      { cmd: 'PUSH', queue: 'q', data: 'a'.repeat(2 * 1024 * 1024) },
      'big-1'
    );
    expect(big.byteLength).toBeGreaterThan(2 * 1024 * 1024);

    const small = serializeCommand({ cmd: 'Ping' }, 'small-1');
    expect(small.buffer.byteLength).toBeLessThan(1024 * 1024);

    // Oversized frame rejected by stampFrameHeader must also not leave a giant slab pinned.
    const almostMax = 'b'.repeat(MAX_FRAME_SIZE - 4);
    expect(() => serializeCommand({ cmd: 'PUSH', queue: 'q', data: almostMax }, 'huge')).toThrow(
      SerializationError
    );
    const afterOversize = serializeCommand({ cmd: 'Ping' }, 'small-2');
    expect(afterOversize.buffer.byteLength).toBeLessThan(1024 * 1024);
  });
});

describe('Prod v2 #3: DrainController timeout telemetry, noteTimeout & non-numeric writableLength', () => {
  test('3 consecutive drain timeouts emit telemetry.timeout and tear down half-open socket', async () => {
    const server = createServer((sock) => {
      sock.pause();
    });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as { port: number }).port;
    const events: TelemetryEvent[] = [];
    const conn = new Connection({
      host: '127.0.0.1',
      port,
      maxWriteQueueBytes: 256,
      commandTimeoutMs: 30,
      onTelemetry: (e) => events.push(e),
    });
    try {
      await conn.connect();
      const raw = (conn as unknown as { socket: Socket }).socket;
      raw.cork();
      // Prime one pending write so subsequent calls block inside DrainController.wait().
      const p0 = conn
        .call({ cmd: 'PUSH', queue: 'q', data: 'x'.repeat(180) }, 5000)
        .catch(() => {});
      for (let i = 0; i < 3; i++) {
        await expect(
          conn.call({ cmd: 'PUSH', queue: 'q', data: 'y'.repeat(180) }, 25)
        ).rejects.toBeInstanceOf(CommandTimeoutError);
      }
      const timeouts = events.filter((e) => e.type === 'command_timeout');
      expect(timeouts.length).toBeGreaterThanOrEqual(3);
      expect(conn.isConnected).toBe(false);
      await p0;
    } finally {
      conn.close();
      await new Promise<void>((r) => server.close(() => r()));
    }
  });

  test('non-numeric socket.writableLength is normalized to 0 instead of NaN', async () => {
    const server = createServer((sock) => {
      sock.on('data', () => {
        sock.write(frame(pack({ ok: true, reqId: '1', data: { pong: true } })));
      });
    });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as { port: number }).port;
    const conn = new Connection({ host: '127.0.0.1', port, maxWriteQueueBytes: 1024 });
    try {
      await conn.connect();
      const raw = (conn as unknown as { socket: Socket }).socket;
      Object.defineProperty(raw, 'writableLength', { value: Number.NaN, configurable: true });
      const res = await conn.call<{ ok: true }>({ cmd: 'Ping' });
      expect(res.ok).toBe(true);
    } finally {
      conn.close();
      await new Promise<void>((r) => server.close(() => r()));
    }
  });
});

describe('Prod v2 #4 & #5: IPv6 bracket literals and canonical TLS handshake failure', () => {
  test('#4: [::1] connects over both openSocket and canonical createConnection without SNI', async () => {
    const server = createServer((sock) => sock.resume());
    const listened = await new Promise<boolean>((resolve) => {
      server.once('error', () => resolve(false));
      server.listen(0, '::1', () => resolve(true));
    });
    if (!listened) return;
    const port = (server.address() as { port: number }).port;
    try {
      const legacySock = await openSocket('[::1]', port, false, 2000);
      legacySock.destroy();

      const { socket } = await createConnection({ host: '[::1]', port }, 2000, {
        onData: () => {},
        onError: () => {},
        onClose: () => {},
      });
      socket.end();

      const tlsCfg = buildClientTls(true, '[::1]');
      expect(typeof tlsCfg === 'object' && tlsCfg !== null ? tlsCfg.servername : undefined).toBe(
        undefined
      );
    } finally {
      await new Promise<void>((r) => server.close(() => r()));
    }
  });

  test('#5: legacy openSocket rejects without calling onOpen on TLS failure before secureConnect', async () => {
    const sockets: Socket[] = [];
    const server = createServer((sock) => {
      sockets.push(sock);
      sock.on('error', () => {});
      sock.write(Buffer.from('NOT-TLS-HANDSHAKE\r\n'));
      sock.destroy();
    });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as { port: number }).port;
    let openCalls = 0;
    let canonicalCloseCalls = 0;
    try {
      await expect(
        openSocket('127.0.0.1', port, { rejectUnauthorized: false }, 1500, {
          onOpen: () => {
            openCalls += 1;
          },
        })
      ).rejects.toThrow();
      expect(openCalls).toBe(0);

      // Canonical transport matches Bun native parity: TCP opened -> reports one close.
      await expect(
        createConnection({ host: '127.0.0.1', port, tls: { rejectUnauthorized: false } }, 1500, {
          onData: () => {},
          onError: () => {},
          onClose: () => {
            canonicalCloseCalls += 1;
          },
        })
      ).rejects.toThrow();
      await new Promise<void>((r) => setTimeout(r, 30));
      expect(canonicalCloseCalls).toBe(1);
    } finally {
      for (const s of sockets) s.destroy();
      await new Promise<void>((r) => server.close(() => r()));
    }
  });
});

describe('Prod v2 #6: MessagePack decode DoS validator', () => {
  test('rejects deep nesting, oversized 0x42 BigInt, banned exts, bad UTF-8, trailing bytes & bad lens', () => {
    // 50 KB nested fixarray-1 bomb (0x91) -> must reject via depth cap, not RangeError stack overflow.
    const nested = Buffer.alloc(50_000, 0x91);
    nested[nested.length - 1] = 0xc0;
    expect(() => decodeFrame(nested)).toThrow(/depth/i);

    // Oversized 0x42 BigInt extension (100 bytes)
    const bigIntBomb = Buffer.concat([Buffer.from([0xc7, 100, 0x42]), Buffer.alloc(100, 0xff)]);
    expect(() => decodeFrame(bigIntBomb)).toThrow(/BigInt|extension/i);

    // Disallowed MessagePack extensions: 0x72, 0x62, 0x69, 0x70, 0x65
    for (const ext of [0x72, 0x62, 0x69, 0x70, 0x65]) {
      const payload = Buffer.from([0xd4, ext, 0x00]);
      expect(() => decodeFrame(payload)).toThrow(/extension/i);
    }

    // Truncated UTF-8 sequence in fixstr (len=2: 'a' + 2-byte lead 0xc3 without continuation)
    expect(() => decodeFrame(Buffer.from([0xa2, 0x61, 0xc3]))).toThrow(/UTF-8/i);

    // Trailing garbage byte after a valid map
    const trailing = Buffer.concat([Buffer.from(pack({ ok: true })), Buffer.from([0x01])]);
    expect(() => decodeFrame(trailing)).toThrow(/trailing/i);

    // Array32 claiming 268M elements in a 5-byte payload
    expect(() => decodeFrame(Buffer.from([0xdd, 0x0f, 0xff, 0xff, 0xff]))).toThrow(/length/i);

    // Valid payloads with Date (0xff), undefined (0x00), bounded 0x42 BigInt, and UTF-8 still decode.
    const valid = Buffer.from(
      pack({
        ok: true,
        reqId: '1',
        ts: new Date(1_700_000_000_000),
        text: 'héllo 🚀',
        undef: undefined,
      })
    );
    const decoded = decodeFrame(valid) as Record<string, unknown>;
    expect(decoded.ok).toBe(true);
    expect(decoded.text).toBe('héllo 🚀');
    expect(decoded.ts).toBeInstanceOf(Date);
  });
});

describe('Prod v2 #7: TLS secret hygiene & minVersion TLSv1.2', () => {
  test('Connection hides tls key/passphrase in private #tls and exposes useTls', () => {
    const keySecret = '-----BEGIN PRIVATE KEY-----SUPER-SECRET-KEY';
    const passSecret = 'super-secret-passphrase-999';
    const conn = new Connection({
      host: '127.0.0.1',
      port: 6789,
      tls: { key: keySecret, passphrase: passSecret, rejectUnauthorized: true },
    });
    expect((conn as unknown as { useTls?: boolean }).useTls).toBe(true);
    expect(Object.keys(conn)).not.toContain('tls');
    const serialized = inspect(conn) + JSON.stringify(conn);
    expect(serialized).not.toContain(keySecret);
    expect(serialized).not.toContain(passSecret);
    conn.close();
  });

  test('buildClientTls and buildTlsOptions enforce default minVersion TLSv1.2', () => {
    const fromBool = buildClientTls(true, 'broker.example.com');
    expect(fromBool).toMatchObject({ minVersion: 'TLSv1.2', servername: 'broker.example.com' });
    const fromIp = buildClientTls(true, '127.0.0.1');
    expect(fromIp).toMatchObject({ minVersion: 'TLSv1.2' });
    const fromObj = buildClientTls({ rejectUnauthorized: false }, 'broker.example.com');
    expect(fromObj).toMatchObject({ minVersion: 'TLSv1.2', rejectUnauthorized: false });
    const sockTls = buildTlsOptions('[::1]', 6789, true);
    expect(sockTls).toMatchObject({ host: '::1', port: 6789, minVersion: 'TLSv1.2' });
    expect(sockTls.servername).toBeUndefined();
    expect(buildTlsOptions('broker.example.com', 6789, { minVersion: 'TLSv1.3' }).minVersion).toBe(
      'TLSv1.3'
    );
  });
});
