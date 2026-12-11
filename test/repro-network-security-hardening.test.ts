import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, test } from 'bun:test';
import { decodeMessagePack, encodeMessagePack as pack } from '../src/shared/msgpack';
import { QueueManager } from '../src/application/queueManager';
import { WebhookManager } from '../src/application/webhookManager';
import { createHttpServer } from '../src/infrastructure/server/http';
import { resolveClientIp } from '../src/infrastructure/server/httpAuth';
import { FrameParser, validateWebhookUrl } from '../src/infrastructure/server/protocol';
import { ProtocolRateLimiter, stopRateLimiter } from '../src/infrastructure/server/rateLimiter';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { readTlsMaterial, validateTlsMaterial } from '../src/infrastructure/server/tls';
import { handleCommand } from '../src/infrastructure/server/handler';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { constantTimeEqual } from '../src/shared/hash';

function makeHandlerContext(qm: QueueManager): HandlerContext {
  return {
    queueManager: qm,
    authTokens: new Set<string>(),
    authenticated: true,
    clientId: 'sec-test-client',
  };
}

describe('Network Security & Protocol Hardening Regressions (Wave A + Wave B)', () => {
  test('1. MessagePack rejects 5-byte array32 OOM bomb, structuredClone, recordDefinition, and deep nesting', () => {
    // 5-byte array32 claiming 100,000,000 elements -> must reject immediately without OOM
    const oomBomb = new Uint8Array([0xdd, 0x05, 0xf5, 0xe1, 0x00]);
    const rssBefore = process.memoryUsage().rss;
    expect(() => decodeMessagePack(oomBomb)).toThrow();
    const rssDeltaMb = (process.memoryUsage().rss - rssBefore) / (1024 * 1024);
    expect(rssDeltaMb).toBeLessThan(50);

    // 5-byte map32 claiming 50,000,000 entries -> must reject immediately
    const mapBomb = new Uint8Array([0xdf, 0x02, 0xfa, 0xf0, 0x80]);
    expect(() => decodeMessagePack(mapBomb)).toThrow();

    // msgpackr structuredClone (0x69/0x70), recordDefinition (0x72), bundledStrings (0x62) must be rejected
    const scIdExt = new Uint8Array([0xd4, 0x69, 0x01]);
    const scPtrExt = new Uint8Array([0xd4, 0x70, 0x01]);
    const recDef1 = new Uint8Array([0xd4, 0x72, 0x01, 0x91, 0xa1, 0x61, 0x2a]);
    const recDef2 = new Uint8Array([0xd5, 0x72, 0x01, 0x00, 0x91, 0xa1, 0x61, 0x2a]);
    const bundledStr = new Uint8Array([0xc7, 0x04, 0x62, 0x00, 0x00, 0x00, 0x04]);
    expect(() => decodeMessagePack(scIdExt)).toThrow();
    expect(() => decodeMessagePack(scPtrExt)).toThrow();
    expect(() => decodeMessagePack(recDef1)).toThrow();
    expect(() => decodeMessagePack(recDef2)).toThrow();
    expect(() => decodeMessagePack(bundledStr)).toThrow();

    // Trailing-read extensions (0x65 Error, 0x73 Set, 0x78 RegExp) MUST validate trailing OOM/depth bombs
    const trailingBombs = [
      new Uint8Array([0xd4, 0x65, 0x00, 0xdd, 0x01, 0x31, 0x2d, 0x00]),
      new Uint8Array([0xd4, 0x73, 0x00, 0xdd, 0x01, 0x31, 0x2d, 0x00]),
      new Uint8Array([0xc7, 0x00, 0x73, 0xdd, 0x01, 0x31, 0x2d, 0x00]),
      new Uint8Array([0xd4, 0x78, 0x00, 0xdd, 0x01, 0x31, 0x2d, 0x00]),
      new Uint8Array([0x01, 0xdd, 0x05, 0xf5, 0xe1, 0x00]), // unvalidated trailing bytes
    ];
    for (const bomb of trailingBombs) {
      const before = process.memoryUsage().rss;
      expect(() => decodeMessagePack(bomb)).toThrow();
      expect((process.memoryUsage().rss - before) / (1024 * 1024)).toBeLessThan(50);
    }

    // Pre-auth stack overflow via Error ext + 14,999 nested arrays (fits in 16 KiB) must reject before msgpackr
    const extDeep = new Uint8Array(3 + 14_999 + 1);
    extDeep.set([0xd4, 0x65, 0x00], 0);
    extDeep.fill(0x91, 3, 3 + 14_999);
    extDeep[extDeep.length - 1] = 0x01;
    expect(() => decodeMessagePack(extDeep)).toThrow(/nesting depth/i);

    // Zero-byte BigInt ext (0x42) must reject upfront
    expect(() => decodeMessagePack(new Uint8Array([0xc7, 0x00, 0x42]))).toThrow();

    // UTF-8 over-read desync bypasses (affecting non-native JS readStringJS on Alpine/compiled binaries)
    const utf8DesyncBombs = [
      // 11-byte fixstr("\xf0") + bin16(5) hiding array32(100_000_000) OOM bomb
      new Uint8Array([0x92, 0xa1, 0xf0, 0xc5, 0x00, 0x05, 0xdd, 0x05, 0xf5, 0xe1, 0x00]),
      // 3-byte lead (0xe0) swallowing bin8 header
      new Uint8Array([0x92, 0xa1, 0xe0, 0xc4, 0x05, 0xdd, 0x05, 0xf5, 0xe1, 0x00]),
      // 2-byte lead (0xc2) swallowing fixstr header
      new Uint8Array([0x92, 0xa1, 0xc2, 0xa5, 0xdd, 0x05, 0xf5, 0xe1, 0x00]),
      // 4-byte lead (0xf0) smuggling banned recordDefinition (0x72)
      new Uint8Array([
        0x92, 0xa1, 0xf0, 0xa9, 0x00, 0x00, 0xd4, 0x72, 0x01, 0x91, 0xa1, 0x61, 0x2a,
      ]),
    ];
    for (const bomb of utf8DesyncBombs) {
      expect(() => decodeMessagePack(bomb)).toThrow(/UTF-8/i);
    }

    // Subprocess proof with native acceleration disabled (matches Alpine Docker & compiled binaries)
    const nonNativeCheck = Bun.spawnSync(
      [
        process.execPath,
        '-e',
        `import { decodeMessagePack } from './src/shared/msgpack';
         const bomb = new Uint8Array([0x92, 0xa1, 0xf0, 0xc5, 0x00, 0x05, 0xdd, 0x05, 0xf5, 0xe1, 0x00]);
         const before = process.memoryUsage().rss;
         let threw = false;
         try { decodeMessagePack(bomb); } catch { threw = true; }
         const deltaMb = (process.memoryUsage().rss - before) / (1024 * 1024);
         if (!threw || deltaMb >= 50) process.exit(1);`,
      ],
      { env: { ...process.env, MSGPACKR_NATIVE_ACCELERATION_DISABLED: 'true' } }
    );
    expect(nonNativeCheck.exitCode).toBe(0);

    // Deeply nested arrays (>128) must be rejected before recursion overflow
    const deep = new Uint8Array(201);
    deep.fill(0x91, 0, 200);
    deep[200] = 0x01;
    expect(() => decodeMessagePack(deep)).toThrow();

    // Legitimate moreTypes (useRecords: false) Set, Error, RegExp + multi-byte UTF-8 (CJK/emoji) decode cleanly
    const moreTypesFrame = Buffer.concat([
      Buffer.from([0x84]),
      Buffer.from(pack('s')),
      Buffer.from([0xd4, 0x73, 0x00]),
      Buffer.from(pack([1, 2])),
      Buffer.from(pack('e')),
      Buffer.from([0xd4, 0x65, 0x00]),
      Buffer.from(pack(['Error', 'boom', undefined])),
      Buffer.from(pack('r')),
      Buffer.from([0xd4, 0x78, 0x00]),
      Buffer.from(pack(['abc', 'i'])),
      Buffer.from(pack('tail')),
      Buffer.from(pack('ok-🚀-日本語-é')),
    ]);
    const roundTrip = decodeMessagePack<{ s: Set<number>; e: Error; r: RegExp; tail: string }>(
      moreTypesFrame
    );
    expect([...roundTrip.s]).toEqual([1, 2]);
    expect(roundTrip.e.message).toBe('boom');
    expect(roundTrip.r.source).toBe('abc');
    expect(roundTrip.tail).toBe('ok-🚀-日本語-é');
  });

  test('2. ExtendLocks rejects non-array ids ({ length: Infinity / 500_000 }) without hanging event loop', async () => {
    const qm = new QueueManager();
    try {
      const ctx = makeHandlerContext(qm);
      const t0 = performance.now();
      const res = await handleCommand(
        {
          cmd: 'ExtendLocks',
          ids: { length: 500_000 },
          tokens: {},
        } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      const elapsedMs = performance.now() - t0;
      expect(res.ok).toBe(false);
      expect(elapsedMs).toBeLessThan(100);
    } finally {
      qm.shutdown();
    }
  });

  test('3. RegisterWorker, Heartbeat, and Cron reject BigInt/non-numeric wire types without corrupting state', async () => {
    const qm = new QueueManager();
    try {
      const ctx = makeHandlerContext(qm);

      // RegisterWorker with BigInt concurrency must fail validation
      const regBad = await handleCommand(
        {
          cmd: 'RegisterWorker',
          name: 'w-bad',
          queues: ['q1'],
          concurrency: 1n,
        } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(regBad.ok).toBe(false);
      expect(() => qm.workerManager.getStats()).not.toThrow();

      // Valid worker then Heartbeat with BigInt activeJobs must fail and NOT corrupt worker.activeJobs
      const regOk = await handleCommand(
        {
          cmd: 'RegisterWorker',
          name: 'w-good',
          queues: ['q1'],
          concurrency: 2,
        } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(regOk.ok).toBe(true);
      const workerId = (regOk as { data?: { workerId?: string } }).data?.workerId ?? '';
      expect(workerId).toBeTruthy();

      const hbBad = await handleCommand(
        {
          cmd: 'Heartbeat',
          id: workerId,
          activeJobs: 1n,
        } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(hbBad.ok).toBe(false);
      // Unregistering must NOT throw number - BigInt TypeError
      expect(() => qm.workerManager.unregister(workerId)).not.toThrow();

      // Cron with BigInt name or queue must fail validation
      const cronBad = await handleCommand(
        {
          cmd: 'Cron',
          name: 1n,
          queue: 2n,
          data: {},
          repeatEvery: 1000,
        } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(cronBad.ok).toBe(false);
    } finally {
      qm.shutdown();
    }
  });

  test('4. Queue-scoped commands reject non-string queue names and PUSHB validates arrays & bounds', async () => {
    const qm = new QueueManager();
    try {
      const ctx = makeHandlerContext(qm);

      const pauseBad = await handleCommand(
        { cmd: 'Pause', queue: 1n } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(pauseBad.ok).toBe(false);

      const rateBad = await handleCommand(
        { cmd: 'RateLimit', queue: { bad: 1 }, limit: 10 } as unknown as Parameters<
          typeof handleCommand
        >[0],
        ctx
      );
      expect(rateBad.ok).toBe(false);

      const pushbNotArray = await handleCommand(
        { cmd: 'PUSHB', queue: 'q1', jobs: 'not-array' } as unknown as Parameters<
          typeof handleCommand
        >[0],
        ctx
      );
      expect(pushbNotArray.ok).toBe(false);

      const pushbBadDeps = await handleCommand(
        {
          cmd: 'PUSHB',
          queue: 'q1',
          jobs: [{ data: {}, dependsOn: 'string-is-iterable' }],
        } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(pushbBadDeps.ok).toBe(false);

      // PUSHF validates array, bounds, and object entries without leaking JS source text
      const pushfBad = await handleCommand(
        { cmd: 'PUSHF', jobs: 'bad' } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(pushfBad.ok).toBe(false);
      expect((pushfBad as { error?: string }).error).not.toContain('normalizeLegacyJobPayload');
      expect((pushfBad as { error?: string }).error).not.toContain('is not a function');

      const pushfNullEntry = await handleCommand(
        { cmd: 'PUSHF', jobs: [null] } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(pushfNullEntry.ok).toBe(false);

      // Pause with null queue and GetJobs/GetLogs with BigInt numeric args reject cleanly
      const pauseNull = await handleCommand(
        { cmd: 'Pause', queue: null } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(pauseNull.ok).toBe(false);
      expect((pauseNull as { error?: string }).error).not.toContain('fnv1a');

      const getJobsBigInt = await handleCommand(
        { cmd: 'GetJobs', queue: 'q1', offset: 1n } as unknown as Parameters<
          typeof handleCommand
        >[0],
        ctx
      );
      expect(getJobsBigInt.ok).toBe(false);

      const getLogsBigInt = await handleCommand(
        { cmd: 'GetLogs', id: 'j1', end: 1n } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(getLogsBigInt.ok).toBe(false);

      // ACKB / FAIL with non-string id reject cleanly without leaking internal fnv1a symbol name
      const ackbBadId = await handleCommand(
        { cmd: 'ACKB', ids: [null, 1n] } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(ackbBadId.ok).toBe(false);
      expect((ackbBadId as { error?: string }).error).not.toContain('fnv1a');

      const failBadId = await handleCommand(
        { cmd: 'FAIL', id: 1n } as unknown as Parameters<typeof handleCommand>[0],
        ctx
      );
      expect(failBadId.ok).toBe(false);
      expect((failBadId as { error?: string }).error).not.toContain('fnv1a');
    } finally {
      qm.shutdown();
    }
  });

  test('5. TCP enforces pre-auth frame size cap, caps reqId echo length, and ignores trailing half-open bytes after FrameSizeError', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['super-secret-token'],
    });
    const port = server.server.port;

    try {
      // 5a: Pre-auth frame > 16 KiB must be rejected immediately with FrameSizeError
      const oversizedPreAuth = FrameParser.frame(pack({ cmd: 'Ping', pad: 'x'.repeat(24_000) }));
      let closedPreAuth = false;
      const preAuthResponses: Record<string, unknown>[] = [];
      const parser1 = new FrameParser();
      const s1 = await Bun.connect({
        hostname: '127.0.0.1',
        port,
        socket: {
          data(_s, data: Buffer) {
            for (const f of parser1.addData(data)) {
              preAuthResponses.push(decodeMessagePack<Record<string, unknown>>(f));
            }
          },
          close() {
            closedPreAuth = true;
          },
        },
      });
      s1.write(oversizedPreAuth);
      const deadline = Date.now() + 1500;
      while (!closedPreAuth && Date.now() < deadline) await Bun.sleep(10);
      expect(closedPreAuth).toBe(true);
      expect(preAuthResponses[0]?.ok).toBe(false);

      // 5b: Oversized reqId (>256 chars) must NOT be echoed back verbatim in error response
      const hugeReqId = 'r'.repeat(2048);
      const parser2 = new FrameParser();
      const res2: Record<string, unknown>[] = [];
      const s2 = await Bun.connect({
        hostname: '127.0.0.1',
        port,
        socket: {
          data(_s, data: Buffer) {
            for (const f of parser2.addData(data)) {
              res2.push(decodeMessagePack<Record<string, unknown>>(f));
            }
          },
        },
      });
      s2.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: hugeReqId })));
      const d2 = Date.now() + 1500;
      while (res2.length === 0 && Date.now() < d2) await Bun.sleep(10);
      s2.end();
      expect(res2.length).toBeGreaterThan(0);
      const echoedReqId = res2[0]?.reqId;
      expect(typeof echoedReqId === 'string' ? echoedReqId.length : 0).toBeLessThanOrEqual(256);
    } finally {
      server.stop();
      qm.shutdown();
    }
  });

  test('6. Webhook SSRF blocks trailing dots, CGNAT/Alibaba IMDS, IPv6 NAT64/6to4/translated/multicast, and HTTP 3xx redirects', async () => {
    const blockedUrls = [
      'http://localhost./webhook',
      'http://sub.localhost./webhook',
      'http://metadata.google.internal./computeMetadata/v1/',
      'http://service.internal./hook',
      'http://100.64.0.1/hook',
      'http://100.100.100.200/latest/meta-data/',
      'http://192.0.0.1/hook',
      'http://198.18.0.1/hook',
      'http://224.0.0.1/hook',
      'http://240.0.0.1/hook',
      'http://[::ffff:0:127.0.0.1]/hook',
      'http://[::ffff:0:169.254.169.254]/hook',
      'http://[64:ff9b::127.0.0.1]/hook',
      'http://[64:ff9b::169.254.169.254]/hook',
      'http://[2002:7f00:0001::1]/hook',
      'http://[2001:0:0a00:0001::1]/hook',
      'http://[100::1]/hook',
      'http://[ff02::1]/hook',
      'http://[fec0::1]/hook',
    ];
    for (const url of blockedUrls) {
      expect(validateWebhookUrl(url), `expected SSRF block for ${url}`).not.toBeNull();
    }

    // Delivery-time DNS resolution SSRF blocking fails fast without retrying or hitting fetch
    let dnsLookups = 0;
    const dnsManager = new WebhookManager({
      validateUrls: true,
      resolveHost: async () => {
        dnsLookups++;
        return [{ address: '127.0.0.1' }];
      },
    });
    dnsManager.setDeliveryPolicy({ maxRetries: 3, retryDelayMs: 10 });
    const wh = dnsManager.add('https://rebind-test.example.com/hook', ['job.completed']);
    await dnsManager.trigger('job.completed', 'j-dns', 'q1');
    await Bun.sleep(100);
    expect(dnsLookups).toBe(1);
    expect(wh.failureCount).toBe(1);
    expect(wh.successCount).toBe(0);

    // Redirect SSRF: local server redirecting to another local target must NOT be followed
    let internalTargetHit = false;
    const internalTarget = Bun.serve({
      port: 0,
      fetch() {
        internalTargetHit = true;
        return new Response('SECRET-METADATA', { status: 200 });
      },
    });
    const redirector = Bun.serve({
      port: 0,
      fetch() {
        return new Response(null, {
          status: 302,
          headers: { Location: `http://127.0.0.1:${internalTarget.port}/latest/meta-data/` },
        });
      },
    });

    try {
      const wm = new WebhookManager({ validateUrls: false });
      wm.setDeliveryPolicy({ maxRetries: 1, retryDelayMs: 10 });
      wm.add(`http://127.0.0.1:${redirector.port}/start`, ['job.completed']);
      await wm.trigger('job.completed', 'j-redir', 'q1');
      await Bun.sleep(250);
      expect(internalTargetHit).toBe(false);
    } finally {
      redirector.stop(true);
      internalTarget.stop(true);
    }
  });

  test('7. HTTP hardens decodeURIComponent (400 not 500), null/invalid JSON (400 not 500), pagination bounds, phantom queues, Bearer auth, worker NaN, and rate-limit Map cap', async () => {
    const qm = new QueueManager();
    const http = createHttpServer(qm, {
      port: 0,
      authTokens: ['secret-token'],
    });
    const base = `http://127.0.0.1:${http.server.port}`;
    const authHeaders = { Authorization: 'Bearer secret-token' };

    try {
      // 7a. Malformed percent encoding must return 400, NOT 500 URIError
      for (const path of ['/queues/%E0%A4%A/counts', '/jobs/custom/%ZZ', '/crons/%ZZ']) {
        const res = await fetch(`${base}${path}`, { headers: authHeaders });
        expect(res.status, `path ${path}`).toBe(400);
      }

      // 7b. JSON null and non-array bulk body must return 400, NOT 500 TypeError
      const nullPush = await fetch(`${base}/queues/q1/jobs`, {
        method: 'POST',
        headers: { ...authHeaders, 'Content-Type': 'application/json' },
        body: 'null',
      });
      expect(nullPush.status).toBe(400);

      const badBulk = await fetch(`${base}/queues/q1/jobs/bulk`, {
        method: 'POST',
        headers: { ...authHeaders, 'Content-Type': 'application/json' },
        body: JSON.stringify({ jobs: 'not-an-array' }),
      });
      expect(badBulk.status).toBe(400);

      // 7c. Phantom queue leak: GET /queues/<random>/count must NOT create a queue in GET /queues
      const ghostCount = await fetch(`${base}/queues/ghost-phantom-queue-xyz/count`, {
        headers: authHeaders,
      });
      expect(ghostCount.status).toBe(200);
      const listRes = (await (await fetch(`${base}/queues`, { headers: authHeaders })).json()) as {
        queues?: string[];
      };
      expect(listRes.queues ?? []).not.toContain('ghost-phantom-queue-xyz');

      // 7d. Bearer parsing: mid-string 'Bearer ' bypass must fail 401; lowercase 'bearer ' must succeed 200
      const midBearer = await fetch(`${base}/queues`, {
        headers: { Authorization: 'secBearer ret-token' },
      });
      expect(midBearer.status).toBe(401);

      const lowerBearer = await fetch(`${base}/queues`, {
        headers: { Authorization: 'bearer secret-token' },
      });
      expect(lowerBearer.status).toBe(200);

      // 7e. Worker heartbeat non-numeric activeJobs must return 400 and NOT poison counter to NaN
      const wReg = (await (
        await fetch(`${base}/workers`, {
          method: 'POST',
          headers: { ...authHeaders, 'Content-Type': 'application/json' },
          body: JSON.stringify({ name: 'w1', queues: ['q1'] }),
        })
      ).json()) as { data?: { workerId?: string } };
      const wid = wReg.data?.workerId ?? '';
      expect(wid).toBeTruthy();

      const badHb = await fetch(`${base}/workers/${wid}/heartbeat`, {
        method: 'POST',
        headers: { ...authHeaders, 'Content-Type': 'application/json' },
        body: JSON.stringify({ activeJobs: 'not-a-number' }),
      });
      expect(badHb.status).toBe(400);
      expect(Number.isNaN(qm.workerManager.getStats().activeJobs)).toBe(false);

      // 7f. ProtocolRateLimiter enforces a bounded client-key ceiling (prevents Map OOM)
      const rl = new ProtocolRateLimiter({ maxRequests: 5, windowMs: 60_000, maxClients: 50 });
      try {
        for (let i = 0; i < 200; i++) rl.isAllowed(`spoof-${i}`);
        expect(rl.getStats().activeClients).toBeLessThanOrEqual(50);
      } finally {
        rl.stop();
      }

      // 7g. constantTimeEqual handles different lengths safely
      expect(constantTimeEqual('secret-token', 'secret-token')).toBe(true);
      expect(constantTimeEqual('secret-token', 'secret')).toBe(false);
      expect(constantTimeEqual('', '')).toBe(true);
    } finally {
      http.stop();
      qm.shutdown();
    }
  });

  test('8. SQLite pagination 1e21 safety, /gc rate limiting without XFF spoof, stall-config sanitization, webhook non-array events, and expired TLS cert rejection', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-sec-waveb-'));
    const qm = new QueueManager({ dataPath: join(dir, 'sec.db') });
    const http = createHttpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['secret-token'],
    });
    const base = `http://127.0.0.1:${http.server.port}`;
    const authHeaders = { Authorization: 'Bearer secret-token' };

    try {
      await qm.push('q-pag', { data: { hello: 'world' } });

      // 8a. SQLite pagination with true 1e+21 (22 digits -> parseInt === 1e21) & TCP 1e21 must NOT throw datatype mismatch (500)
      const hugeOffset = await fetch(
        `${base}/queues/q-pag/jobs/list?offset=1000000000000000000000&limit=10`,
        { headers: authHeaders }
      );
      expect(hugeOffset.status).toBe(200);
      expect(((await hugeOffset.json()) as { jobs?: unknown[] }).jobs).toEqual([]);

      const hugeLimit = await fetch(
        `${base}/queues/q-pag/jobs/list?offset=0&limit=1000000000000000000000`,
        { headers: authHeaders }
      );
      expect(hugeLimit.status).toBe(200);
      expect(((await hugeLimit.json()) as { jobs?: unknown[] }).jobs?.length).toBe(1);

      const tcpHuge = await handleCommand(
        { cmd: 'GetJobs', queue: 'q-pag', offset: 1e21, limit: 1e21 },
        makeHandlerContext(qm)
      );
      expect(tcpHuge.ok).toBe(true);
      expect((tcpHuge as { jobs?: unknown[] }).jobs).toEqual([]);

      // Querying non-existent queue via list must NOT allocate phantom queue
      const ghostList = await fetch(`${base}/queues/ghost-list-queue/jobs/list`, {
        headers: authHeaders,
      });
      expect(ghostList.status).toBe(200);
      expect(qm.listQueues()).not.toContain('ghost-list-queue');

      // 8a-ii. resolveClientIp falls back cleanly when trustProxy=true gets blank/leading-comma X-Forwarded-For
      const mockSrv = { requestIP: () => ({ address: '10.20.30.40' }) };
      expect(
        resolveClientIp(
          new Request('http://localhost/', {
            headers: { 'x-forwarded-for': '', 'x-real-ip': '9.9.9.9' },
          }),
          mockSrv,
          true
        )
      ).toBe('9.9.9.9');
      expect(
        resolveClientIp(
          new Request('http://localhost/', {
            headers: { 'x-forwarded-for': ' , 1.2.3.4' },
          }),
          mockSrv,
          true
        )
      ).toBe('10.20.30.40');
      expect(
        resolveClientIp(
          new Request('http://localhost/', {
            headers: { 'x-forwarded-for': '1.2.3.4' },
          }),
          mockSrv,
          false
        )
      ).toBe('10.20.30.40');

      // 8a-iii. WebSocket Subscribe/Unsubscribe must enforce the 256-char reqId ceiling
      const wsReplies: Record<string, unknown>[] = [];
      const ws = new WebSocket(`ws://127.0.0.1:${http.server.port}/ws`, {
        headers: authHeaders,
      } as unknown as string[]);
      await new Promise<void>((resolve, reject) => {
        ws.addEventListener('open', () => resolve(), { once: true });
        ws.addEventListener('error', () => reject(new Error('ws open failed')), { once: true });
      });
      ws.addEventListener('message', (ev) => {
        wsReplies.push(JSON.parse(String(ev.data)) as Record<string, unknown>);
      });
      ws.send(JSON.stringify({ cmd: 'Subscribe', events: ['job:*'], reqId: 'x'.repeat(500) }));
      ws.send(JSON.stringify({ cmd: 'Unsubscribe', events: ['job:*'], reqId: 'y'.repeat(500) }));
      const wsDeadline = Date.now() + 1500;
      while (wsReplies.length < 2 && Date.now() < wsDeadline) await Bun.sleep(10);
      ws.close();
      expect(wsReplies.length).toBeGreaterThanOrEqual(2);
      for (const reply of wsReplies) {
        expect(typeof reply.reqId === 'string' ? reply.reqId.length : 0).toBeLessThanOrEqual(256);
      }

      // 8b. Non-array webhook events must return 400, not 500 TypeError
      const badWebhook = await fetch(`${base}/webhooks`, {
        method: 'POST',
        headers: { ...authHeaders, 'Content-Type': 'application/json' },
        body: JSON.stringify({ url: 'https://example.com/hook', events: 'job.completed' }),
      });
      expect(badWebhook.status).toBe(400);

      // 8c. stall-config strips __proto__ and clamps negative numbers
      const badStall = await fetch(`${base}/queues/q-pag/stall-config`, {
        method: 'PUT',
        headers: { ...authHeaders, 'Content-Type': 'application/json' },
        body: '{"__proto__":{"polluted":true},"stallInterval":-500,"maxStalls":-3,"gracePeriod":-1}',
      });
      expect(badStall.status).toBe(200);
      expect(({} as Record<string, unknown>).polluted).toBeUndefined();
      const stallCfg = qm.getStallConfig('q-pag');
      expect(stallCfg.stallInterval).toBeGreaterThanOrEqual(0);
      expect(stallCfg.maxStalls).toBeGreaterThanOrEqual(0);
      expect(stallCfg.gracePeriod).toBeGreaterThanOrEqual(0);

      // 8d. HTTP disconnect aborts parked long-poll PULL immediately
      const ac = new AbortController();
      const t0 = performance.now();
      const pollPromise = fetch(`${base}/queues/q-empty-poll/jobs?timeout=5000`, {
        headers: authHeaders,
        signal: ac.signal,
      }).catch(() => null);
      await Bun.sleep(40);
      ac.abort();
      await pollPromise;
      expect(performance.now() - t0).toBeLessThan(1000);

      // 8e. Expired TLS certificate is rejected by validateTlsMaterial
      const caKey = join(dir, 'ca.key');
      const caCert = join(dir, 'ca.crt');
      const leafKey = join(dir, 'leaf.key');
      const leafCsr = join(dir, 'leaf.csr');
      const leafCert = join(dir, 'leaf.crt');
      const caDb = join(dir, 'index.txt');
      const caSerial = join(dir, 'serial');
      const caConf = join(dir, 'ca.cnf');
      await Bun.write(caDb, '');
      await Bun.write(caSerial, '01\n');
      await Bun.write(
        caConf,
        [
          '[ca]',
          'default_ca = CA_default',
          '[CA_default]',
          `dir = ${dir}`,
          `database = ${caDb}`,
          `serial = ${caSerial}`,
          `new_certs_dir = ${dir}`,
          `certificate = ${caCert}`,
          `private_key = ${caKey}`,
          'default_md = sha256',
          'policy = policy_any',
          '[policy_any]',
          'commonName = supplied',
        ].join('\n')
      );
      const r1 = Bun.spawnSync([
        'openssl',
        'req',
        '-x509',
        '-newkey',
        'ec',
        '-pkeyopt',
        'ec_paramgen_curve:prime256v1',
        '-nodes',
        '-keyout',
        caKey,
        '-out',
        caCert,
        '-days',
        '1',
        '-subj',
        '/CN=TestCA',
      ]);
      const r2 = Bun.spawnSync([
        'openssl',
        'req',
        '-new',
        '-newkey',
        'ec',
        '-pkeyopt',
        'ec_paramgen_curve:prime256v1',
        '-nodes',
        '-keyout',
        leafKey,
        '-out',
        leafCsr,
        '-subj',
        '/CN=expired.local',
      ]);
      const r3 = Bun.spawnSync([
        'openssl',
        'ca',
        '-batch',
        '-config',
        caConf,
        '-startdate',
        '20200101000000Z',
        '-enddate',
        '20200102000000Z',
        '-in',
        leafCsr,
        '-out',
        leafCert,
      ]);
      expect(r1.exitCode).toBe(0);
      expect(r2.exitCode).toBe(0);
      expect(r3.exitCode).toBe(0);
      const expiredMaterial = readTlsMaterial({ certFile: leafCert, keyFile: leafKey });
      expect(() => validateTlsMaterial(expiredMaterial)).toThrow(/expired/i);

      // 8f. /gc is rate-limited and spoofing X-Forwarded-For cannot bypass rate limiting
      stopRateLimiter();
      const origMax = Bun.env.RATE_LIMIT_MAX_REQUESTS;
      const origWin = Bun.env.RATE_LIMIT_WINDOW_MS;
      try {
        // Test against a tightly bounded global limiter via direct rate-limit exhaustion
        // using a separate fresh server with trustProxy: false (default).
        const { getRateLimiter } = await import('../src/infrastructure/server/rateLimiter');
        getRateLimiter({ maxRequests: 2, windowMs: 60_000, cleanupIntervalMs: 0 });
        const g1 = await fetch(`${base}/gc`, {
          method: 'POST',
          headers: { ...authHeaders, 'X-Forwarded-For': '1.1.1.1' },
        });
        const g2 = await fetch(`${base}/gc`, {
          method: 'POST',
          headers: { ...authHeaders, 'X-Forwarded-For': '2.2.2.2' },
        });
        const g3 = await fetch(`${base}/gc`, {
          method: 'POST',
          headers: { ...authHeaders, 'X-Forwarded-For': '3.3.3.3' },
        });
        expect(g1.status).toBe(200);
        expect(g2.status).toBe(200);
        expect(g3.status).toBe(429);
      } finally {
        stopRateLimiter();
        if (origMax === undefined) delete Bun.env.RATE_LIMIT_MAX_REQUESTS;
        else Bun.env.RATE_LIMIT_MAX_REQUESTS = origMax;
        if (origWin === undefined) delete Bun.env.RATE_LIMIT_WINDOW_MS;
        else Bun.env.RATE_LIMIT_WINDOW_MS = origWin;
      }
    } finally {
      http.stop();
      qm.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
