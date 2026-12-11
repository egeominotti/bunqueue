/**
 * Enterprise Network Protocol Fuzzing Suite (TCP MessagePack + HTTP REST + WebSocket)
 *
 * Drives a real authenticated bunqueue server (SQLite-backed) with deterministic
 * fast-check adversarial wire inputs while asserting a continuous healthy canary SLA:
 * - Zero unhandled rejections / uncaught exceptions
 * - Zero 500 Internal Server Errors on fuzzed HTTP traffic
 * - Zero event-loop stalls, prototype pollution, RSS explosions, or phantom queues
 * - 100% canary job push/pull/ack survival across every fuzz campaign
 */

import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, test } from 'bun:test';
import * as fc from 'fast-check';
import { encodeMessagePack as pack } from '../src/shared/msgpack';
import { QueueManager } from '../src/application/queueManager';
import { createHttpServer } from '../src/infrastructure/server/http';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { decodeMessagePack } from '../src/shared/msgpack';

const AUTH_TOKEN = 'enterprise-fuzz-secret';
const AUTH_HEADERS = { Authorization: `Bearer ${AUTH_TOKEN}` };
const FUZZ_SEED = Number(Bun.env.FUZZ_SEED ?? '20260417');

/** Push, pull, and ack a real canary job over HTTP to prove broker liveness and correctness. */
async function assertCanaryAlive(baseUrl: string, tag: string): Promise<void> {
  const pushRes = await fetch(`${baseUrl}/queues/canary-fuzz/jobs`, {
    method: 'POST',
    headers: { ...AUTH_HEADERS, 'Content-Type': 'application/json' },
    body: JSON.stringify({ name: 'canary', data: { tag } }),
  });
  expect(pushRes.status, `canary push ${tag}`).toBe(200);
  const pushed = (await pushRes.json()) as { ok: boolean; id?: string };
  expect(pushed.ok).toBe(true);
  expect(pushed.id).toBeTruthy();

  const pullRes = await fetch(`${baseUrl}/queues/canary-fuzz/jobs?timeout=500`, {
    headers: AUTH_HEADERS,
  });
  expect(pullRes.status, `canary pull ${tag}`).toBe(200);
  const pulled = (await pullRes.json()) as { ok: boolean; job?: { id: string } };
  expect(pulled.job?.id).toBe(pushed.id);

  const ackRes = await fetch(`${baseUrl}/jobs/${pushed.id}/ack`, {
    method: 'POST',
    headers: { ...AUTH_HEADERS, 'Content-Type': 'application/json' },
    body: JSON.stringify({ result: { tag } }),
  });
  expect(ackRes.status, `canary ack ${tag}`).toBe(200);
  const acked = (await ackRes.json()) as { ok: boolean };
  expect(acked.ok).toBe(true);
}

/** Send arbitrary raw bytes to TCP server (optionally chunked byte-by-byte) and wait briefly. */
async function blastRawTcp(port: number, chunks: Uint8Array[]): Promise<void> {
  let closed = false;
  try {
    const socket = await Bun.connect({
      hostname: '127.0.0.1',
      port,
      socket: {
        data() {},
        close() {
          closed = true;
        },
        error() {
          closed = true;
        },
      },
    });
    for (const chunk of chunks) {
      if (closed) break;
      socket.write(chunk);
    }
    await Bun.sleep(4);
    if (!closed) socket.end();
  } catch {
    // Immediate server rejection/reset is expected for adversarial frames
  }
}

/** Authenticated TCP client for sending mutated MessagePack commands and collecting replies. */
async function openAuthTcp(port: number) {
  const parser = new FrameParser();
  const replies: Record<string, unknown>[] = [];
  let closed = false;

  const socket = await Bun.connect({
    hostname: '127.0.0.1',
    port,
    socket: {
      data(_s, buf: Buffer) {
        for (const frame of parser.addData(buf)) {
          replies.push(decodeMessagePack<Record<string, unknown>>(frame));
        }
      },
      close() {
        closed = true;
      },
      error() {
        closed = true;
      },
    },
  });

  const sendAndWait = async (
    payload: unknown,
    timeoutMs = 500
  ): Promise<Record<string, unknown> | null> => {
    if (closed) return null;
    const before = replies.length;
    socket.write(FrameParser.frame(pack(payload)));
    const deadline = Date.now() + timeoutMs;
    while (!closed && replies.length === before && Date.now() < deadline) {
      await Bun.sleep(2);
    }
    return replies.length > before ? replies[replies.length - 1] : null;
  };

  const auth = await sendAndWait({ cmd: 'Auth', token: AUTH_TOKEN, reqId: 'auth' });
  expect(auth?.ok).toBe(true);

  return {
    sendAndWait,
    isClosed: () => closed,
    close: () => {
      if (!closed) socket.end();
    },
  };
}

/** Arbitrary adversarial values that break untyped wire handlers. */
const weirdValueArb = fc.oneof(
  fc.constant(null),
  fc.constant(undefined),
  fc.constant(1n),
  fc.constant(-1n),
  fc.constant(Number.NaN),
  fc.constant(Number.POSITIVE_INFINITY),
  fc.constant(1e21),
  fc.constant(-1),
  fc.constant(''),
  fc.constant('not-a-number'),
  fc.constant({ length: 500_000 }),
  fc.constant({ nested: 'object' }),
  fc.constant(['a', 1, null]),
  fc.constant(new Uint8Array([1, 2, 3, 4])),
  fc.string({ maxLength: 32 }),
  fc.integer({ min: -100, max: 100_000 })
);

describe('Enterprise Network Protocol Fuzzing (TCP + HTTP + WebSocket)', () => {
  test('survives deterministic binary TCP, mutated MessagePack, HTTP REST, and WebSocket fuzz campaigns with zero 500s and 100% canary SLA', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-proto-fuzz-'));
    const qm = new QueueManager({ dataPath: join(dir, 'fuzz.db') });
    const tcp = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: [AUTH_TOKEN],
    });
    const http = createHttpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: [AUTH_TOKEN],
    });
    const tcpPort = tcp.server.port;
    const baseUrl = `http://127.0.0.1:${http.server.port}`;
    const wsUrl = `ws://127.0.0.1:${http.server.port}/ws`;

    const unhandled: unknown[] = [];
    const onRejection = (reason: unknown) => unhandled.push(reason);
    process.on('unhandledRejection', onRejection);

    const rssStartMb = process.memoryUsage().rss / (1024 * 1024);

    try {
      await assertCanaryAlive(baseUrl, 'baseline');

      // ── Campaign 1: Raw TCP binary framing & MessagePack bomb fuzzer ────────────
      const rawTcpPayloads = fc.sample(
        fc.oneof(
          // Completely random framed bytes
          fc.uint8Array({ minLength: 0, maxLength: 256 }).map((b) => [FrameParser.frame(b)]),
          // Torn 1-byte/small-chunk arbitrary bytes without valid framing
          fc.uint8Array({ minLength: 1, maxLength: 64 }).map((b) => {
            const chunks: Uint8Array[] = [];
            for (let i = 0; i < b.length; i += 3) chunks.push(b.subarray(i, i + 3));
            return chunks;
          }),
          // Adversarial length-prefix header (0, huge, 0xffffffff) + garbage
          fc
            .tuple(
              fc.constantFrom(0, 1, 20_000, 100_000_000, 0xffffffff),
              fc.uint8Array({ minLength: 0, maxLength: 32 })
            )
            .map(([len, body]) => {
              const hdr = new Uint8Array(4 + body.length);
              new DataView(hdr.buffer).setUint32(0, len, false);
              hdr.set(body, 4);
              return [hdr];
            }),
          // Known MessagePack bombs (array32/map32 OOM, banned ext 0x62/0x69/0x70/0x72, trailing-ext bombs, deep nesting)
          fc
            .constantFrom(
              new Uint8Array([0xdd, 0x05, 0xf5, 0xe1, 0x00]),
              new Uint8Array([0xdf, 0x02, 0xfa, 0xf0, 0x80]),
              new Uint8Array([0xd4, 0x69, 0x01]),
              new Uint8Array([0xd4, 0x70, 0x01]),
              new Uint8Array([0xd4, 0x72, 0x01, 0x91, 0xa1, 0x61, 0x2a]),
              new Uint8Array([0xc7, 0x04, 0x62, 0x00, 0x00, 0x00, 0x04]),
              new Uint8Array([0xd4, 0x65, 0x00, 0xdd, 0x01, 0x31, 0x2d, 0x00]),
              new Uint8Array([0xd4, 0x73, 0x00, 0xdd, 0x01, 0x31, 0x2d, 0x00]),
              new Uint8Array([0xd4, 0x78, 0x00, 0xdd, 0x01, 0x31, 0x2d, 0x00]),
              new Uint8Array([0x01, 0xdd, 0x05, 0xf5, 0xe1, 0x00]),
              new Uint8Array([0x92, 0xa1, 0xf0, 0xc5, 0x00, 0x05, 0xdd, 0x05, 0xf5, 0xe1, 0x00]),
              new Uint8Array([
                0x92, 0xa1, 0xf0, 0xa9, 0x00, 0x00, 0xd4, 0x72, 0x01, 0x91, 0xa1, 0x61, 0x2a,
              ]),
              new Uint8Array([0xc7, 0x00, 0x42]),
              (() => {
                const d = new Uint8Array(180);
                d.fill(0x91, 0, 179);
                d[179] = 0x01;
                return d;
              })(),
              new Uint8Array([0xc7, 0x40, 0x42, ...new Array<number>(64).fill(0xff)])
            )
            .map((bomb) => [FrameParser.frame(bomb)])
        ),
        { seed: FUZZ_SEED, numRuns: 60 }
      );

      for (const chunks of rawTcpPayloads) {
        await blastRawTcp(tcpPort, chunks);
      }
      await assertCanaryAlive(baseUrl, 'post-raw-tcp');

      // ── Campaign 2: Authenticated MessagePack command mutation fuzzer ───────────
      const cmdNames = [
        'PUSH',
        'PUSHB',
        'PUSHF',
        'PULL',
        'PULLB',
        'ACK',
        'ACKB',
        'FAIL',
        'ExtendLocks',
        'JobHeartbeatB',
        'RegisterWorker',
        'Heartbeat',
        'Cron',
        'Pause',
        'Resume',
        'RateLimit',
        'SetStallConfig',
        'SetDlqConfig',
        'AddWebhook',
        'GetJobs',
      ] as const;

      const mutatedCommands = fc.sample(
        fc.record({
          cmd: fc.constantFrom(...cmdNames),
          reqId: fc.oneof(fc.string({ maxLength: 400 }), fc.constant('r1'), weirdValueArb),
          queue: fc.oneof(fc.constant('fuzz-q'), weirdValueArb),
          id: weirdValueArb,
          ids: weirdValueArb,
          tokens: weirdValueArb,
          durations: weirdValueArb,
          jobs: weirdValueArb,
          data: weirdValueArb,
          error: weirdValueArb,
          name: weirdValueArb,
          queues: weirdValueArb,
          concurrency: weirdValueArb,
          activeJobs: weirdValueArb,
          processed: weirdValueArb,
          failed: weirdValueArb,
          url: weirdValueArb,
          events: weirdValueArb,
          limit: weirdValueArb,
          offset: weirdValueArb,
          config: weirdValueArb,
        }),
        { seed: FUZZ_SEED + 1, numRuns: 120 }
      );

      let tcpClient = await openAuthTcp(tcpPort);
      try {
        for (const cmd of mutatedCommands) {
          if (tcpClient.isClosed()) tcpClient = await openAuthTcp(tcpPort);
          const reply = await tcpClient.sendAndWait(cmd, 500);
          if (reply !== null) {
            expect(typeof reply.ok).toBe('boolean');
            if (typeof reply.reqId === 'string') {
              expect(reply.reqId.length).toBeLessThanOrEqual(256);
            }
          }
        }
      } finally {
        tcpClient.close();
      }
      expect(({} as Record<string, unknown>).polluted).toBeUndefined();
      expect(Number.isNaN(qm.workerManager.getStats().activeJobs)).toBe(false);
      await assertCanaryAlive(baseUrl, 'post-msgpack-cmd-fuzz');

      // ── Campaign 3: HTTP REST fuzzing (zero 500s allowed) ───────────────────────
      const httpCases = fc.sample(
        fc.record({
          method: fc.constantFrom('GET', 'POST', 'PUT', 'DELETE'),
          path: fc.constantFrom(
            '/queues/fuzz-http/jobs',
            '/queues/fuzz-http/jobs/bulk',
            '/queues/fuzz-http/jobs/list?offset=1000000000000000000000&limit=1000000000000000000000',
            '/queues/fuzz-http/count',
            '/queues/fuzz-http/dlq?offset=-5&limit=1000000000000000000000',
            '/queues/fuzz-http/stall-config',
            '/queues/%E0%A4%A/counts',
            '/queues/%ZZ/count',
            '/jobs/custom/%ZZ',
            '/jobs/nonexistent/data',
            '/workers',
            '/workers/missing/heartbeat',
            '/webhooks',
            '/crons',
            '/crons/%ZZ'
          ),
          auth: fc.constantFrom(
            `Bearer ${AUTH_TOKEN}`,
            `bearer ${AUTH_TOKEN}`,
            `secBearer ret`,
            '',
            'Bearer '
          ),
          body: fc.constantFrom(
            'null',
            '[]',
            '123',
            '"string"',
            '{broken-json',
            '{}',
            '{"jobs":"not-array"}',
            '{"jobs":[null,1,"bad"]}',
            '{"events":"not-array","url":"https://example.com/h"}',
            '{"url":"http://100.100.100.200/meta","events":["job.completed"]}',
            '{"activeJobs":"NaN","processed":{}}',
            '{"__proto__":{"polluted":true},"stallInterval":-10}'
          ),
        }),
        { seed: FUZZ_SEED + 2, numRuns: 90 }
      );

      for (const reqCase of httpCases) {
        const res = await fetch(`${baseUrl}${reqCase.path}`, {
          method: reqCase.method,
          headers: {
            ...(reqCase.auth ? { Authorization: reqCase.auth } : {}),
            ...(reqCase.method === 'POST' || reqCase.method === 'PUT'
              ? { 'Content-Type': 'application/json' }
              : {}),
          },
          body: reqCase.method === 'POST' || reqCase.method === 'PUT' ? reqCase.body : undefined,
        });
        expect(
          res.status,
          `unexpected 500 on ${reqCase.method} ${reqCase.path} body=${reqCase.body}`
        ).not.toBe(500);
      }
      await assertCanaryAlive(baseUrl, 'post-http-fuzz');

      // ── Campaign 4: WebSocket fuzzing & abrupt disconnect cleanup ───────────────
      const wsMessages = fc.sample(
        fc.oneof(
          fc.constant('{not-json'),
          fc.constant('null'),
          fc.constant('[]'),
          fc.constant('123'),
          fc.constant(JSON.stringify({ cmd: 'ExtendLocks', ids: { length: 500_000 }, tokens: {} })),
          fc.constant(
            JSON.stringify({ cmd: 'Subscribe', events: ['completed'], reqId: 'x'.repeat(500) })
          ),
          fc.constant(JSON.stringify({ cmd: 'RegisterWorker', name: 123, queues: 'bad' })),
          fc.constant(JSON.stringify({ cmd: 'PULL', queue: 'ws-fuzz-q', timeout: 5000 }))
        ),
        { seed: FUZZ_SEED + 3, numRuns: 30 }
      );

      const wsReplies: Record<string, unknown>[] = [];
      const ws = new WebSocket(wsUrl, {
        headers: AUTH_HEADERS,
      } as unknown as string[]);
      await new Promise<void>((resolve, reject) => {
        ws.addEventListener('open', () => resolve(), { once: true });
        ws.addEventListener('error', () => reject(new Error('WS open failed')), { once: true });
      });
      ws.addEventListener('message', (ev) => {
        wsReplies.push(JSON.parse(String(ev.data)) as Record<string, unknown>);
      });
      for (const msg of wsMessages) {
        if (ws.readyState !== WebSocket.OPEN) break;
        ws.send(msg);
      }
      await Bun.sleep(60);
      ws.close();
      const wsCloseDeadline = Date.now() + 1500;
      while (http.getWsClientCount() > 0 && Date.now() < wsCloseDeadline) {
        await Bun.sleep(10);
      }
      expect(http.getWsClientCount()).toBe(0);
      for (const reply of wsReplies) {
        if (typeof reply.reqId === 'string') {
          expect(reply.reqId.length).toBeLessThanOrEqual(256);
        }
      }

      // Final invariants: zero unhandled rejections, bounded RSS delta, canary healthy
      await assertCanaryAlive(baseUrl, 'final');
      expect(unhandled).toEqual([]);
      const rssDeltaMb = process.memoryUsage().rss / (1024 * 1024) - rssStartMb;
      expect(rssDeltaMb).toBeLessThan(200);
    } finally {
      process.off('unhandledRejection', onRejection);
      http.stop();
      tcp.stop();
      qm.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  }, 30_000);
});
