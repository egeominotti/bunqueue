import { afterEach, describe, expect, test } from 'bun:test';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { createServer, Socket as NodeSocket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createConnection as portableCreateConnection } from '../sdk/typescript/src/canonical-transport/transport';
import { QueueManager } from '../src/application/queueManager';
import { Queue } from '../src/client/queue';
import { createConnection as nativeCreateConnection } from '../src/client/tcp/transport';
import { closeAllSharedPools } from '../src/client/tcpPool';
import { Worker } from '../src/client/worker';
import { FrameParser } from '../src/infrastructure/server/protocol/frameParser';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';
const pack = encodeMessagePack;
const unpack = decodeMessagePack;
import { validateMessagePackFrame } from '../src/shared/msgpackValidate';

const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  closeAllSharedPools();
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('Client TCP_NODELAY, portable cork/uncork batching, msgpack UTF-8 fast-path & lazy job.opts', () => {
  test('Test 1: native TcpTransport calls socket.setNoDelay(true) on connect (best-effort)', async () => {
    const sockets = new Set<NodeSocket>();
    const server = createServer((sock) => {
      sockets.add(sock);
      sock.on('close', () => sockets.delete(sock));
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as { port: number }).port;

    const setNoDelayCalls: unknown[][] = [];
    const patched: { current: { proto: Record<string, unknown>; orig: unknown } | null } = {
      current: null,
    };
    const origBunConnect = Bun.connect;

    (Bun as unknown as { connect: typeof Bun.connect }).connect = ((
      opts: Parameters<typeof Bun.connect>[0]
    ) => {
      const handlers = opts.socket;
      const origOpen = handlers.open;
      return origBunConnect({
        ...opts,
        socket: {
          ...handlers,
          open(sock) {
            if (!patched.current) {
              const proto = Object.getPrototypeOf(sock) as Record<string, unknown>;
              const orig = proto.setNoDelay;
              patched.current = { proto, orig };
              proto.setNoDelay = function (this: unknown, ...args: unknown[]) {
                setNoDelayCalls.push(args);
                if (typeof orig === 'function') {
                  return (orig as (...a: unknown[]) => unknown).apply(this, args);
                }
                return undefined;
              };
            }
            return origOpen?.call(this, sock);
          },
        },
      } as Parameters<typeof Bun.connect>[0]);
    }) as typeof Bun.connect;

    let conn: Awaited<ReturnType<typeof nativeCreateConnection>> | undefined;
    try {
      conn = await nativeCreateConnection({ host: '127.0.0.1', port }, 2000, {
        onData: () => {},
        onClose: () => {},
        onError: () => {},
      });
      expect(setNoDelayCalls).toEqual([[true]]);

      // Also verify best-effort catch if setNoDelay throws (e.g. unsupported socket family)
      if (patched.current) {
        patched.current.proto.setNoDelay = () => {
          throw new Error('ENOTSOCK / unsupported setNoDelay');
        };
      }
      const conn2 = await nativeCreateConnection({ host: '127.0.0.1', port }, 2000, {
        onData: () => {},
        onClose: () => {},
        onError: () => {},
      });
      conn2.socket.end();
    } finally {
      (Bun as unknown as { connect: typeof Bun.connect }).connect = origBunConnect;
      if (patched.current) {
        patched.current.proto.setNoDelay = patched.current.orig;
      }
      conn?.socket.end();
      for (const s of sockets) s.destroy();
      server.close();
      await once(server, 'close');
    }
  });

  test('Test 2: portable node:net transport coalesces burst writes per microtask via cork/uncork and handles mid-cork close safely', async () => {
    const receivedFrames: Array<Record<string, unknown>> = [];
    const sockets = new Set<NodeSocket>();
    let resolveEight!: () => void;
    const gotEight = new Promise<void>((r) => {
      resolveEight = r;
    });
    let resolveTen!: () => void;
    const gotTen = new Promise<void>((r) => {
      resolveTen = r;
    });

    const server = createServer((sock) => {
      sockets.add(sock);
      sock.on('close', () => sockets.delete(sock));
      const parser = new FrameParser();
      sock.on('data', (chunk) => {
        for (const frame of parser.addData(chunk as Buffer)) {
          receivedFrames.push(unpack(frame) as Record<string, unknown>);
          if (receivedFrames.length === 8) resolveEight();
          if (receivedFrames.length === 10) resolveTen();
        }
      });
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as { port: number }).port;

    const origCork = NodeSocket.prototype.cork;
    const origUncork = NodeSocket.prototype.uncork;
    let corkCount = 0;
    let uncorkCount = 0;
    NodeSocket.prototype.cork = function (this: NodeSocket) {
      corkCount++;
      return origCork.call(this);
    };
    NodeSocket.prototype.uncork = function (this: NodeSocket) {
      uncorkCount++;
      return origUncork.call(this);
    };

    try {
      const conn = await portableCreateConnection({ host: '127.0.0.1', port }, 2000, {
        onData: () => {},
        onClose: () => {},
        onError: () => {},
      });
      corkCount = 0;
      uncorkCount = 0;

      // Synchronous burst of 8 pipelined frames in a single turn
      for (let i = 0; i < 8; i++) {
        conn.socket.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: String(i) })));
      }
      expect(corkCount).toBe(1);
      expect(uncorkCount).toBe(0);

      await gotEight;
      expect(uncorkCount).toBe(1);
      expect(receivedFrames.map((f) => f.reqId)).toEqual(['0', '1', '2', '3', '4', '5', '6', '7']);

      // Second synchronous burst on a subsequent turn coalesces independently
      conn.socket.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: '8' })));
      conn.socket.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: '9' })));
      expect(corkCount).toBe(2);
      await gotTen;
      expect(uncorkCount).toBe(2);
      expect(receivedFrames.map((f) => f.reqId)).toEqual([
        '0',
        '1',
        '2',
        '3',
        '4',
        '5',
        '6',
        '7',
        '8',
        '9',
      ]);

      // Mid-cork close() before microtask flush must not throw or leave socket wedged
      conn.socket.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: 'after' })));
      conn.socket.end();
      await Promise.resolve();

      // Mid-cork write-queue overflow error must destroy cleanly without uncaught errors
      const errors: Error[] = [];
      let resolveClosed!: () => void;
      const closed = new Promise<void>((r) => {
        resolveClosed = r;
      });
      const conn2 = await portableCreateConnection({ host: '127.0.0.1', port }, 2000, {
        onData: () => {},
        onClose: () => resolveClosed(),
        onError: (err) => errors.push(err),
      });
      conn2.socket.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: 'small' })));
      conn2.socket.write(new Uint8Array(64 * 1024 * 1024 + 1024));
      await closed;
      expect(errors[0]?.message).toMatch(/write queue|overflow|exceeds/i);
    } finally {
      NodeSocket.prototype.cork = origCork;
      NodeSocket.prototype.uncork = origUncork;
      for (const s of sockets) s.destroy();
      server.close();
      await once(server, 'close');
    }
  });

  test('Test 3: validateMessagePackFrame accelerates ASCII and enforces UTF-8 validity while allowing msgpackr WTF-8 surrogates', () => {
    // Valid ASCII across all mod-4 alignments and fixstr / str8 / str16 / str32 boundaries
    for (const len of [0, 1, 2, 3, 4, 5, 7, 8, 15, 16, 31, 32, 63, 64, 255, 256, 1025, 65537]) {
      const str = 'a'.repeat(len);
      expect(() => validateMessagePackFrame(pack({ k: str }))).not.toThrow();
    }

    // Valid 2-byte, 3-byte, 4-byte UTF-8 and mixed multi-byte + long ASCII tail
    const validUtf8Samples = [
      'héllo café ñ ü ß',
      '你好世界 こんにちは 안녕하세요',
      '🚀🎉🔥🧪',
      `🚀${'x'.repeat(513)}你好${'y'.repeat(19)}é`,
    ];
    for (const sample of validUtf8Samples) {
      expect(() => validateMessagePackFrame(pack({ text: sample }))).not.toThrow();
    }

    // Helper to wrap raw string bytes in fixstr or str8 MessagePack header
    const wrapStr = (raw: number[]): Uint8Array => {
      if (raw.length <= 31) return new Uint8Array([0xa0 | raw.length, ...raw]);
      return new Uint8Array([0xd9, raw.length, ...raw]);
    };

    const malformedCases: Array<{ name: string; bytes: number[] }> = [
      { name: 'lone continuation 0x80 at start', bytes: [0x80] },
      {
        name: 'lone continuation 0xbf after 4-byte ASCII prefix',
        bytes: [0x61, 0x62, 0x63, 0x64, 0xbf],
      },
      { name: 'overlong 2-byte C0 80 (NUL)', bytes: [0xc0, 0x80] },
      { name: 'overlong 2-byte C1 BF', bytes: [0xc1, 0xbf] },
      { name: '2-byte lead with ASCII non-continuation', bytes: [0xc2, 0x61] },
      { name: 'overlong 3-byte E0 80 80', bytes: [0xe0, 0x80, 0x80] },
      { name: 'overlong 3-byte E0 9F BF', bytes: [0xe0, 0x9f, 0xbf] },
      { name: '3-byte ED with non-continuation b1 < 0x80', bytes: [0xed, 0x7f, 0x80] },
      { name: '3-byte ED with non-continuation b1 >= 0xc0', bytes: [0xed, 0xc0, 0x80] },
      { name: '3-byte ED surrogate with invalid b2', bytes: [0xed, 0xa0, 0x28] },
      { name: 'truncated 3-byte ED surrogate (2 bytes)', bytes: [0xed, 0xa0] },
      { name: '3-byte lead with invalid 2nd continuation', bytes: [0xe2, 0x82, 0x28] },
      { name: 'overlong 4-byte F0 80 80 80', bytes: [0xf0, 0x80, 0x80, 0x80] },
      { name: 'overlong 4-byte F0 8F BF BF', bytes: [0xf0, 0x8f, 0xbf, 0xbf] },
      { name: '> U+10FFFF F4 90 80 80', bytes: [0xf4, 0x90, 0x80, 0x80] },
      { name: 'invalid 4-byte lead F5 80 80 80', bytes: [0xf5, 0x80, 0x80, 0x80] },
      { name: 'invalid byte FF', bytes: [0xff] },
      { name: 'truncated 2-byte at end', bytes: [0x61, 0xc2] },
      { name: 'truncated 3-byte (1 byte) at end', bytes: [0x61, 0xe2] },
      { name: 'truncated 3-byte (2 bytes) at end', bytes: [0x61, 0xe2, 0x82] },
      { name: 'truncated 4-byte (3 bytes) at end', bytes: [0x61, 0xf0, 0x9f, 0x9a] },
    ];

    for (const { name, bytes } of malformedCases) {
      expect(() => validateMessagePackFrame(wrapStr(bytes)), name).toThrow(/UTF-8/);
      // Also test inside str8 (>31 bytes with ASCII prefix so 4-byte fast-path runs first)
      const withPrefix = [...new Array<number>(36).fill(0x61), ...bytes];
      expect(() => validateMessagePackFrame(wrapStr(withPrefix)), `${name} (str8)`).toThrow(
        /UTF-8/
      );
    }

    // WTF-8 3-byte surrogates emitted by msgpackr for lone UTF-16 code units must pass
    for (const sample of [
      '\uD800',
      '\uDFFF',
      '🚀'.slice(0, 1),
      '🚀'.slice(1),
      '\uDC00\uD800',
      `${'a'.repeat(64)}\uD800${'b'.repeat(64)}`,
    ]) {
      const encoded = encodeMessagePack({ s: sample, keep: 42 });
      expect(() => validateMessagePackFrame(encoded)).not.toThrow();
      const decoded = decodeMessagePack<{ s: string; keep: number }>(encoded);
      expect(decoded.keep).toBe(42);
      expect(typeof decoded.s).toBe('string');
    }
  });

  test('Test 3b: SQLite job data, job result, and DLQ rows with lone UTF-16 surrogates survive restart', async () => {
    const dir = makeTempDir('bq-msgpack-wtf8-sqlite-');
    const dbPath = join(dir, 'surrogate.db');
    const loneHigh = '🚀'.slice(0, 1);
    const loneLow = '\uDFFF';

    let waitingJobId = '';
    let completedJobId = '';
    let dlqJobId = '';

    const qm = new QueueManager({ dataPath: dbPath });
    try {
      const waitingJob = await qm.push('wtf8-q', {
        data: { broken: loneHigh, keep: 'job-data-intact' },
        durable: true,
      });
      waitingJobId = String(waitingJob.id);

      const doneJob = await qm.push('wtf8-res-q', {
        data: { kind: 'result-test' },
        durable: true,
      });
      completedJobId = String(doneJob.id);
      const pulledDone = await qm.pull('wtf8-res-q', 0);
      expect(pulledDone?.id).toBe(doneJob.id);
      await qm.ack(doneJob.id, { broken: '\uD800', keep: 'result-intact' });

      const failJob = await qm.push('wtf8-dlq-q', {
        data: { broken: loneLow, keep: 'dlq-intact' },
        durable: true,
        maxAttempts: 1,
      });
      dlqJobId = String(failJob.id);
      const pulledFail = await qm.pull('wtf8-dlq-q', 0);
      expect(pulledFail?.id).toBe(failJob.id);
      await qm.fail(failJob.id, `err-${loneHigh}`);
    } finally {
      qm.shutdown();
    }

    const reopened = new QueueManager({ dataPath: dbPath });
    try {
      const recoveredWaiting = await reopened.pull('wtf8-q', 0);
      expect(String(recoveredWaiting?.id)).toBe(waitingJobId);
      expect((recoveredWaiting?.data as { keep?: string })?.keep).toBe('job-data-intact');

      const recoveredResult = reopened.getResult(completedJobId as never) as {
        keep?: string;
      } | null;
      expect(recoveredResult).not.toBeNull();
      expect(recoveredResult?.keep).toBe('result-intact');

      const recoveredDlq = reopened.getDlq('wtf8-dlq-q');
      expect(recoveredDlq).toHaveLength(1);
      expect(String(recoveredDlq[0].id)).toBe(dlqJobId);
      expect((recoveredDlq[0].data as { keep?: string })?.keep).toBe('dlq-intact');
    } finally {
      reopened.shutdown();
    }
  });

  test('Test 4: TCP Worker job.opts is a lazy memoized 24-key own getter allowing mutation, and signal timeout/cancelJob work identically', async () => {
    const dir = makeTempDir('bq-client-lazy-opts-');
    const qm = new QueueManager({ dataPath: join(dir, 'test.db') });
    const tcpServer = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const port = tcpServer.server.port;
    const connection = { host: '127.0.0.1', port, poolSize: 1 };

    const queue = new Queue('lazy-opts-q', { embedded: false, connection });
    let worker: Worker | null = null;

    try {
      // 4a: Verify lazy own enumerable/configurable getter, 24-key materialization, memoization & mutation
      let descriptorBeforeRead: PropertyDescriptor | undefined;
      let keysBeforeRead: string[] = [];
      let sameIdentity = false;
      let keyCount = 0;
      let mutatedPriority = 0;
      let jsonPriority = 0;
      let observedWeight: number | undefined;
      let resolveOptsDone!: () => void;
      const optsDone = new Promise<void>((r) => {
        resolveOptsDone = r;
      });

      let resolveTimeoutAborted!: (aborted: boolean) => void;
      const timeoutAborted = new Promise<boolean>((r) => {
        resolveTimeoutAborted = r;
      });

      let resolveCancelStarted!: (jobId: string) => void;
      const cancelStarted = new Promise<string>((r) => {
        resolveCancelStarted = r;
      });
      let resolveCancelReason!: (reason: string) => void;
      const cancelReason = new Promise<string>((r) => {
        resolveCancelReason = r;
      });

      worker = new Worker(
        'lazy-opts-q',
        async (job, ctx) => {
          if (job.name === 'check-opts') {
            descriptorBeforeRead = Object.getOwnPropertyDescriptor(job, 'opts');
            keysBeforeRead = Object.keys(job);
            const first = job.opts;
            const second = job.opts;
            sameIdentity = first === second;
            keyCount = Object.keys(first).length;
            observedWeight = first.weight;
            first.priority = 99;
            mutatedPriority = job.opts.priority ?? 0;
            jsonPriority = job.toJSON().opts.priority ?? 0;
            resolveOptsDone();
            return 'ok';
          }
          if (job.name === 'check-timeout') {
            await new Promise<void>((resolve) => {
              const fallback = setTimeout(resolve, 2000);
              ctx?.signal.addEventListener(
                'abort',
                () => {
                  clearTimeout(fallback);
                  resolve();
                },
                { once: true }
              );
            });
            resolveTimeoutAborted(ctx?.signal.aborted ?? false);
            throw new Error('aborted by timeout');
          }
          if (job.name === 'check-cancel') {
            resolveCancelStarted(job.id);
            await new Promise<void>((resolve) => {
              const fallback = setTimeout(resolve, 2000);
              ctx?.signal.addEventListener(
                'abort',
                () => {
                  clearTimeout(fallback);
                  resolve();
                },
                { once: true }
              );
            });
            const reason = ctx?.signal.reason;
            resolveCancelReason(reason instanceof Error ? reason.message : String(reason));
            return 'cancelled';
          }
          return 'unknown';
        },
        { embedded: false, connection, heartbeatInterval: 0 }
      );

      await queue.add(
        'check-opts',
        { hello: 'world' },
        {
          priority: 7,
          attempts: 4,
          backoff: { type: 'exponential', delay: 200, maxDelay: 2000 },
          timeout: 5000,
          weight: 3,
          group: { id: 'g-1' },
          deduplication: { id: 'dedup-1', ttl: 10000 },
          removeOnComplete: true,
        }
      );

      await optsDone;
      expect(typeof descriptorBeforeRead?.get).toBe('function');
      expect(descriptorBeforeRead?.enumerable).toBe(true);
      expect(descriptorBeforeRead?.configurable).toBe(true);
      expect(keysBeforeRead).toContain('opts');
      expect(sameIdentity).toBe(true);
      expect(keyCount).toBe(24);
      expect(observedWeight).toBe(3);
      expect(mutatedPriority).toBe(99);
      expect(jsonPriority).toBe(99);

      // 4b: Verify timeout: 50 aborts processor signal
      await queue.add('check-timeout', {}, { timeout: 50, attempts: 1 });
      expect(await timeoutAborted).toBe(true);

      // 4c: Verify external worker.cancelJob(id, reason) aborts processor signal
      await queue.add('check-cancel', {}, { attempts: 1 });
      const cancelId = await cancelStarted;
      expect(worker.cancelJob(cancelId, 'manual-stop')).toBe(true);
      expect(await cancelReason).toBe('manual-stop');
    } finally {
      await worker?.close(true);
      await queue.close();
      closeAllSharedPools();
      tcpServer.stop();
      qm.shutdown();
    }
  });
});
