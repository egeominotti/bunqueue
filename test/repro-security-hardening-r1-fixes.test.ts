/**
 * Security hardening regression suite — Skeptic R1 fixes & coverage gaps.
 * Zero mocks: exercises real TCP/HTTP/WS servers, SQLite DBs, Cloud agents, and MCP handlers.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { chmodSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { assertSafeHopUrl, downloadText } from '../src/cli/commands/updateDownload';
import { loadConfigFile } from '../src/config/loader';
import { WorkflowStore } from '../src/client/workflow/store';
import { handleCommand as handleCloudCommand } from '../src/infrastructure/cloud/commandHandler';
import { HttpSender } from '../src/infrastructure/cloud/httpSender';
import { WsSender } from '../src/infrastructure/cloud/wsSender';
import { createHttpServer } from '../src/infrastructure/server/http';
import { resolveClientIp } from '../src/infrastructure/server/httpAuth';
import { applyCorsHeaders, resolveTrustProxyHops } from '../src/infrastructure/server/httpSecurity';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { HttpHandlerRegistry } from '../src/mcp/httpHandler';
import { encodeFramedMessagePack, decodeMessagePack } from '../src/shared/msgpack';
import { pinnedSsrfRequest, SsrfBlockedError } from '../src/shared/ssrfFetch';
import { startMcp } from './mcp-harness';

const cleanups: Array<() => Promise<void> | void> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()?.();
});

async function hmacSha256Hex(secret: string, data: Uint8Array<ArrayBuffer>): Promise<string> {
  const key = await crypto.subtle.importKey(
    'raw',
    new TextEncoder().encode(secret),
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    ['sign']
  );
  const sig = await crypto.subtle.sign('HMAC', key, data);
  return Buffer.from(sig).toString('hex');
}

describe('Security Hardening R1 Fixes & Coverage Gaps', () => {
  test('S1: TCP split-chunk pipelined client survives past idleTimeoutMs while 0-frame slowloris drip is terminated', async () => {
    const qm = new QueueManager();
    const tcp = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      idleTimeoutMs: 220,
    });
    cleanups.push(() => {
      tcp.stop();
      qm.shutdown();
    });

    // 1. Healthy pipelined client whose chunks always end mid-frame (2 bytes of next Ping)
    const pingFrame = encodeFramedMessagePack({ cmd: 'Ping', reqId: 'p' });
    let healthyReplies = 0;
    let healthyClosed = false;
    let buf = Buffer.alloc(0);

    const healthy = await Bun.connect({
      hostname: '127.0.0.1',
      port: tcp.server.port,
      socket: {
        data(_s, chunk) {
          buf = Buffer.concat([buf, Buffer.from(chunk)]);
          while (buf.length >= 4) {
            const len = buf.readUInt32BE(0);
            if (buf.length < 4 + len) break;
            const decoded = decodeMessagePack<{ ok: boolean }>(buf.subarray(4, 4 + len));
            if (decoded.ok) healthyReplies++;
            buf = buf.subarray(4 + len);
          }
        },
        close() {
          healthyClosed = true;
        },
      },
    });
    cleanups.push(() => {
      healthy.end();
    });

    // First send: complete frame + 2-byte prefix of next frame
    healthy.write(Buffer.concat([Buffer.from(pingFrame), Buffer.from(pingFrame.subarray(0, 2))]));
    for (let i = 0; i < 6; i++) {
      await Bun.sleep(60); // 6 * 60 = 360ms > 220ms idleTimeoutMs
      healthy.write(
        Buffer.concat([Buffer.from(pingFrame.subarray(2)), Buffer.from(pingFrame.subarray(0, 2))])
      );
    }
    healthy.write(Buffer.from(pingFrame.subarray(2)));
    await Bun.sleep(80);
    expect(healthyClosed).toBe(false);
    expect(healthyReplies).toBeGreaterThanOrEqual(7);

    // 2. Slowloris attacker dripping 1 byte every 60ms without ever completing a frame -> killed
    let slowClosed = false;
    const slow = await Bun.connect({
      hostname: '127.0.0.1',
      port: tcp.server.port,
      socket: {
        data() {},
        close() {
          slowClosed = true;
        },
      },
    });
    cleanups.push(() => {
      slow.end();
    });
    // Header announcing 100-byte payload, then 1-byte drips
    const header = Buffer.alloc(4);
    header.writeUInt32BE(100, 0);
    slow.write(header);
    for (let i = 0; i < 8 && !slowClosed; i++) {
      await Bun.sleep(60);
      if (!slowClosed) slow.write(Buffer.from([0x01]));
    }
    expect(slowClosed).toBe(true);

    // 3. Oversized FrameSizeError triggers close even if client never closes its write half
    let oversizeClosed = false;
    const oversize = await Bun.connect({
      hostname: '127.0.0.1',
      port: tcp.server.port,
      socket: {
        data() {},
        close() {
          oversizeClosed = true;
        },
      },
    });
    cleanups.push(() => {
      oversize.end();
    });
    const huge = Buffer.alloc(8);
    huge.writeUInt32BE(128 * 1024 * 1024, 0);
    oversize.write(huge);
    const deadline = Date.now() + 1500;
    while (!oversizeClosed && Date.now() < deadline) await Bun.sleep(25);
    expect(oversizeClosed).toBe(true);
  }, 15_000);

  test('S2 + M5: pinnedSsrfRequest supports IPv6 literals, avoids IP SNI error, pins DNS once, and guards bad userinfo & MCP headers', async () => {
    // 1. Live IPv6 [::1] request succeeds when validateUrls=false (brackets stripped for hostname)
    const v6Server = Bun.serve({
      hostname: '::1',
      port: 0,
      fetch(req) {
        return Response.json({ ok: true, contentLength: req.headers.get('content-length') });
      },
    });
    cleanups.push(() => v6Server.stop(true));

    const v6Res = await pinnedSsrfRequest({
      url: `http://[::1]:${v6Server.port}/v6`,
      method: 'POST',
      headers: { 'CONTENT-LENGTH': '9' },
      body: '{"a":123}',
      timeoutMs: 3000,
      validateUrls: false,
      maxResponseBytes: 4096,
    });
    expect(v6Res.status).toBe(200);
    expect(JSON.parse(v6Res.bodyText)).toEqual({ ok: true, contentLength: '9' });

    // 2. https://<ip-literal> does NOT throw ERR_INVALID_ARG_VALUE (RFC 6066 forbids IP SNI)
    let httpsIpErr: Error | null = null;
    try {
      await pinnedSsrfRequest({
        url: 'https://127.0.0.1:1/test',
        method: 'GET',
        timeoutMs: 500,
        validateUrls: false,
        maxResponseBytes: 1024,
      });
    } catch (err) {
      httpsIpErr = err as Error;
    }
    expect(httpsIpErr).not.toBeNull();
    expect(httpsIpErr?.message).not.toContain('ServerName to an IP address');
    expect((httpsIpErr as NodeJS.ErrnoException)?.code).not.toBe('ERR_INVALID_ARG_VALUE');

    // 3. DNS resolution is pinned once (never falls back to ENOTFOUND on unresolvable hostname)
    let resolveCalls = 0;
    let pinErr: Error | null = null;
    try {
      await pinnedSsrfRequest({
        url: 'http://rebind-check.invalid:9/hook',
        method: 'GET',
        timeoutMs: 150,
        validateUrls: true,
        resolveHost: async () => {
          resolveCalls++;
          return [{ address: '93.184.216.34' }];
        },
        maxResponseBytes: 1024,
      });
    } catch (err) {
      pinErr = err as Error;
    }
    expect(resolveCalls).toBe(1);
    expect(pinErr).not.toBeInstanceOf(SsrfBlockedError);
    expect(pinErr?.message).not.toContain('ENOTFOUND');

    // 4. Malformed %ZZ userinfo throws SsrfBlockedError (not raw URIError)
    await expect(
      pinnedSsrfRequest({
        url: `http://user%ZZ:pass@[::1]:${v6Server.port}/v6`,
        method: 'GET',
        timeoutMs: 2000,
        validateUrls: false,
        maxResponseBytes: 1024,
      })
    ).rejects.toBeInstanceOf(SsrfBlockedError);

    // 5. MCP HttpHandlerRegistry blocks forbidden/non-RFC7230 headers, enforces 1 MiB body cap, and bunqueue_get_jobs caps span <= 1000
    const registry = new HttpHandlerRegistry(undefined, { validateUrls: false });
    cleanups.push(() => registry.shutdown());
    expect(() =>
      registry.register('h-host', {
        url: `http://[::1]:${v6Server.port}/v6`,
        method: 'GET',
        headers: { Host: '169.254.169.254' },
      })
    ).toThrow(/Forbidden HTTP header name/);
    expect(() =>
      registry.register('h-te', {
        url: `http://[::1]:${v6Server.port}/v6`,
        method: 'GET',
        headers: { 'Transfer-Encoding': 'chunked' },
      })
    ).toThrow(/Forbidden HTTP header name/);
    expect(() =>
      registry.register('h-bad', {
        url: `http://[::1]:${v6Server.port}/v6`,
        method: 'GET',
        headers: { 'X-Bad Header': 'val' },
      })
    ).toThrow(/Invalid HTTP header name/);
    expect(() =>
      registry.register('h-crlf', {
        url: `http://[::1]:${v6Server.port}/v6`,
        method: 'GET',
        headers: { 'X-Ok': 'good\r\nInjected: 1' },
      })
    ).toThrow(/Invalid HTTP header value/);

    // Response body > maxResponseBytes rejected
    const bigServer = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch: () => new Response('A'.repeat(4096)),
    });
    cleanups.push(() => bigServer.stop(true));
    await expect(
      pinnedSsrfRequest({
        url: `http://127.0.0.1:${bigServer.port}/big`,
        method: 'GET',
        timeoutMs: 2000,
        validateUrls: false,
        maxResponseBytes: 1024,
      })
    ).rejects.toThrow(/exceeds maximum allowed size/);

    // MCP bunqueue_get_jobs caps pagination span <= 1000
    const mcp = await startMcp({ mode: 'embedded' });
    cleanups.push(() => mcp.close());
    const jobsRes = await mcp.call('bunqueue_get_jobs', {
      queue: 'span-cap-q',
      start: 0,
      end: 999_999,
    });
    expect(jobsRes.isError).toBe(false);
    expect(jobsRes.json.count).toBe(0);
  });

  test('M4 + M8 + M9 + M11 + M12: Cloud X-Signature & X-Signature-V2 digests, WS zstd bomb cap, camelKeys proto filter, promoteAll & webhook:add validation', async () => {
    // 1. Real HTTP ingest verifying both X-Signature (v1 compat) and X-Signature-V2 (timestamp-bound)
    const secret = 'cloud-test-signing-secret-123';
    let capturedHeaders: Headers | null = null;
    let capturedRawBody: Uint8Array<ArrayBuffer> | null = null;
    const ingest = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      async fetch(req) {
        capturedHeaders = req.headers;
        capturedRawBody = new Uint8Array(await req.arrayBuffer());
        return Response.json({ ok: true });
      },
    });
    cleanups.push(() => ingest.stop(true));

    const sender = new HttpSender({
      url: `http://127.0.0.1:${ingest.port}`,
      apiKey: 'bq_test',
      signingSecret: secret,
      instanceId: 'inst-1',
      instanceName: 'node-1',
      intervalMs: 15_000,
      includeJobData: true,
      redactFields: [],
      eventFilter: [],
      useWebSocket: false,
      useHttp: true,
      remoteCommands: false,
      bufferSize: 10,
      circuitBreakerThreshold: 5,
      circuitBreakerResetMs: 60_000,
      dataPath: null,
    });
    await sender.send({ instanceId: 'inst-1', timestamp: Date.now() } as never);
    expect(capturedHeaders).not.toBeNull();
    expect(capturedRawBody).not.toBeNull();

    const ts = capturedHeaders!.get('x-timestamp')!;
    const expectedV1 = await hmacSha256Hex(secret, capturedRawBody!);
    const prefix = new TextEncoder().encode(`${ts}.`);
    const v2Input = new Uint8Array(prefix.byteLength + capturedRawBody!.byteLength);
    v2Input.set(prefix, 0);
    v2Input.set(capturedRawBody!, prefix.byteLength);
    const expectedV2 = await hmacSha256Hex(secret, v2Input);

    expect(capturedHeaders!.get('x-signature')).toBe(expectedV1);
    expect(capturedHeaders!.get('x-signature-v2')).toBe(expectedV2);
    expect(expectedV2).not.toBe(expectedV1);

    // 2. Real WS server sending 18 MiB zstd bomb is rejected without dispatching command
    const zstdBomb = await Bun.zstdCompress(new Uint8Array(18 * 1024 * 1024));
    let bombCommands = 0;
    const wsServer = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch(req, server) {
        if (server.upgrade(req)) return undefined;
        return new Response('ok');
      },
      websocket: {
        open(ws) {
          ws.send(zstdBomb);
        },
        message() {},
      },
    });
    cleanups.push(() => wsServer.stop(true));

    const wsSender = new WsSender(
      {
        url: `http://127.0.0.1:${wsServer.port}`,
        apiKey: 'bq_test',
        signingSecret: null,
        instanceId: 'inst-1',
        instanceName: 'node-1',
        intervalMs: 15_000,
        includeJobData: true,
        redactFields: [],
        eventFilter: [],
        useWebSocket: true,
        useHttp: false,
        remoteCommands: true,
        bufferSize: 10,
        circuitBreakerThreshold: 5,
        circuitBreakerResetMs: 60_000,
        dataPath: null,
      },
      'inst-1'
    );
    cleanups.push(() => wsSender.stop());
    wsSender.setCommandHandler(() => {
      bombCommands++;
    });
    wsSender.connect();
    await Bun.sleep(250);
    expect(bombCommands).toBe(0);

    // 3. Cloud remote command validation: webhook:add, stallConfig booleans, promoteAll clamp
    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());
    const badEventRes = await handleCloudCommand(qm, {
      id: 'w1',
      type: 'command',
      action: 'webhook:add',
      url: 'https://example.com/hook',
      events: ['not.an.event'],
    });
    expect(badEventRes.success).toBe(false);

    const badQueueRes = await handleCloudCommand(qm, {
      id: 'w2',
      type: 'command',
      action: 'webhook:add',
      url: 'https://example.com/hook',
      events: ['job.completed'],
      queue: '../bad/queue',
    });
    expect(badQueueRes.success).toBe(false);

    const badSecretRes = await handleCloudCommand(qm, {
      id: 'w3',
      type: 'command',
      action: 'webhook:add',
      url: 'https://example.com/hook',
      events: ['job.completed'],
      secret: 'x'.repeat(2048),
    });
    expect(badSecretRes.success).toBe(false);

    const stallRes = await handleCloudCommand(qm, {
      id: 's1',
      type: 'command',
      action: 'queue:stallConfig',
      queue: 'cloud-q',
      config: { enabled: { evil: true }, stallInterval: -50, __proto__: { polluted: true } },
    });
    expect(stallRes.success).toBe(true);
    expect((stallRes.data as { stallConfig: Record<string, unknown> }).stallConfig).toEqual({
      stallInterval: 0,
    });
    expect(
      Object.hasOwn(
        (stallRes.data as { stallConfig: Record<string, unknown> }).stallConfig,
        '__proto__'
      )
    ).toBe(false);

    // queue:promoteAll clamps huge limits safely without throwing
    const promoteRes = await handleCloudCommand(qm, {
      id: 'p1',
      type: 'command',
      action: 'queue:promoteAll',
      queue: 'cloud-q',
      limit: 1_000_000_000,
    });
    expect(promoteRes.success).toBe(true);
    expect((promoteRes.data as { promoted: number }).promoted).toBe(0);
  });

  test('M6 + M7 + M9 + M10: HTTP 415 Content-Type, Sec-Fetch-Site cross-site 403, NaN trustProxyHops, Vary preservation', async () => {
    const qm = new QueueManager();
    const http = createHttpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      corsOrigins: ['https://app.example', 'https://admin.example'],
    });
    cleanups.push(() => {
      http.stop();
      qm.shutdown();
    });
    const base = `http://127.0.0.1:${http.server.port}`;

    // Allowed Origin + form-urlencoded body -> 415 Unsupported Media Type
    const formRes = await fetch(`${base}/queues/ct-q/jobs`, {
      method: 'POST',
      headers: {
        Origin: 'https://app.example',
        'Content-Type': 'application/x-www-form-urlencoded',
      },
      body: '{"name":"x"}',
    });
    expect(formRes.status).toBe(415);

    // Allowed Origin + text/plain body -> 415 Unsupported Media Type
    const textRes = await fetch(`${base}/queues/ct-q/jobs`, {
      method: 'POST',
      headers: { Origin: 'https://app.example', 'Content-Type': 'text/plain' },
      body: '{"name":"x"}',
    });
    expect(textRes.status).toBe(415);

    // Sec-Fetch-Site: cross-site without Origin -> 403 Forbidden
    const fetchSiteRes = await fetch(`${base}/queues/ct-q/jobs`, {
      method: 'POST',
      headers: { 'Sec-Fetch-Site': 'cross-site', 'Content-Type': 'application/json' },
      body: '{"name":"x"}',
    });
    expect(fetchSiteRes.status).toBe(403);

    // trustProxyHops NaN clamps cleanly to 1 instead of collapsing to 'unknown'
    expect(resolveTrustProxyHops(Number.NaN)).toBe(1);
    expect(resolveTrustProxyHops(0)).toBe(1);
    const xffReq = new Request('http://127.0.0.1/stats', {
      headers: { 'x-forwarded-for': '9.9.9.9, 198.51.100.42' },
    });
    expect(
      resolveClientIp(xffReq, { requestIP: () => ({ address: '10.0.0.1' }) }, true, Number.NaN)
    ).toBe('198.51.100.42');

    // applyCorsHeaders preserves pre-existing Vary tokens
    const preRes = new Response('ok', { headers: { Vary: 'Accept-Encoding' } });
    applyCorsHeaders(preRes, new Set(['https://app.example']), 'https://app.example');
    expect(preRes.headers.get('Vary')).toBe('Accept-Encoding, Origin');
  });

  test('M9: Config auto-discovery rejects symlink/world-writable files, updater pins GitHub redirects & text cap, SignalCoordinator rejects __proto__', async () => {
    // 1. Config loader auto-discovery rejects symlinked and world-writable CWD config
    const origCwd = process.cwd();
    const dir = mkdtempSync(join(tmpdir(), 'bq-sec-cfg-'));
    cleanups.push(() => {
      process.chdir(origCwd);
      rmSync(dir, { recursive: true, force: true });
    });

    const target = join(dir, 'real.js');
    writeFileSync(target, 'export default {};\n', 'utf8');
    symlinkSync(target, join(dir, 'bunqueue.config.js'));
    process.chdir(dir);
    await expect(loadConfigFile()).rejects.toThrow(/regular file/);

    rmSync(join(dir, 'bunqueue.config.js'));
    const wwPath = join(dir, 'bunqueue.config.js');
    writeFileSync(wwPath, 'export default {};\n', 'utf8');
    chmodSync(wwPath, 0o666);
    await expect(loadConfigFile()).rejects.toThrow(/world-writable/);
    process.chdir(origCwd);

    // 2. Updater redirect host pinning and 1 MiB text download cap
    expect(() =>
      assertSafeHopUrl('https://evil.example/releases/v2.10.1.tar.gz', false, true)
    ).toThrow(/unpinned host/);
    expect(() => assertSafeHopUrl('http://github.com/egeominotti/bunqueue', false, true)).toThrow(
      /HTTPS required/
    );
    expect(() =>
      assertSafeHopUrl('https://objects.githubusercontent.com/asset', false, true)
    ).not.toThrow();

    const oversizedTextServer = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch: () => new Response('X'.repeat(1024 * 1024 + 64)),
    });
    cleanups.push(() => oversizedTextServer.stop(true));
    await expect(
      downloadText(`http://127.0.0.1:${oversizedTextServer.port}/SHA256SUMS`, 3000)
    ).rejects.toThrow(/exceeds maximum allowed size/);

    // 3. Direct WorkflowStore.recordSignal (-> SignalCoordinator.record) rejects '__proto__'
    const wfDir = mkdtempSync(join(tmpdir(), 'bq-sec-wf-'));
    cleanups.push(() => rmSync(wfDir, { recursive: true, force: true }));
    const wfStore = new WorkflowStore(join(wfDir, 'wf.db'));
    cleanups.push(() => wfStore.close());
    expect(() => wfStore.recordSignal('exec-1', '__proto__', { ok: true })).toThrow(/__proto__/);
  });
});
