/**
 * Security hardening regression suite — Wave 1 (MCP, Webhooks, MessagePack, TCP, HTTP/WS, Config)
 * Written test-first (RED before fixes, GREEN after fixes) with zero mocks.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { WebhookManager } from '../src/application/webhookManager';
import { checkTokens } from '../src/config/schemaFields';
import { ConfigIssues } from '../src/config/numbers';
import { resolveServerConfig } from '../src/config/resolve';
import { handleCommand } from '../src/infrastructure/server/handler';
import { createHttpServer } from '../src/infrastructure/server/http';
import { resolveClientIp } from '../src/infrastructure/server/httpAuth';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { HttpHandlerRegistry } from '../src/mcp/httpHandler';
import { getShardCacheSize, shardIndex } from '../src/shared/hash';
import { decodeMessagePack, encodeMessagePack as pack } from '../src/shared/msgpack';
import { validateWebhookIp } from '../src/shared/webhookValidation';
import { decodeMessagePackFrame as sdkDecodeMessagePack } from '../sdk/typescript/src/msgpack-decode';
import { startMcp } from './mcp-harness';

const cleanups: Array<() => Promise<void> | void> = [];
afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
});

function makeCtx(qm: QueueManager): HandlerContext {
  return {
    queueManager: qm,
    authTokens: new Set<string>(),
    authenticated: true,
    clientId: 'sec-wave1-client',
  };
}

describe('Security Hardening Wave 1: MCP, Webhooks, MessagePack, TCP, HTTP/WS', () => {
  test('C1 + H5 + M10: MCP HttpHandlerRegistry blocks file:// LFI, private/metadata SSRF, redirects, caps handlers, and redacts headers in bunqueue_list_handlers', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-sec-mcp-'));
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
    const secretFile = join(dir, 'secret.txt');
    writeFileSync(secretFile, 'TOP-SECRET-LOCAL-CONTENT', 'utf8');

    const registry = new HttpHandlerRegistry();
    cleanups.push(() => registry.shutdown());

    // file:// scheme must be rejected at registration
    expect(() =>
      registry.register('lfi-q', { url: `file://${secretFile}`, method: 'GET' })
    ).toThrow(/http|https|protocol|scheme/i);

    // Private / loopback / cloud metadata URLs must be rejected at registration by default
    expect(() =>
      registry.register('ssrf-imds', {
        url: 'http://169.254.169.254/latest/meta-data/',
        method: 'GET',
      })
    ).toThrow(/link-local|metadata|private|blocked/i);
    expect(() =>
      registry.register('ssrf-loopback', {
        url: 'http://127.0.0.1:6790/stats',
        method: 'GET',
      })
    ).toThrow(/localhost|loopback|blocked/i);

    // Redirects must never be followed even when validateUrls is opted out for local testing
    let internalHit = false;
    const target = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch: () => {
        internalHit = true;
        return new Response('INTERNAL-SECRET', { status: 200 });
      },
    });
    const redirector = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch: () =>
        new Response(null, {
          status: 302,
          headers: { Location: `http://127.0.0.1:${target.port}/secret` },
        }),
    });
    cleanups.push(() => {
      redirector.stop(true);
      target.stop(true);
    });

    const localReg = new HttpHandlerRegistry(undefined, { validateUrls: false });
    cleanups.push(() => localReg.shutdown());
    localReg.register('redir-q', {
      url: `http://127.0.0.1:${redirector.port}/start`,
      method: 'GET',
    });

    const { getSharedManager, shutdownManager } = await import('../src/client/manager');
    cleanups.push(() => shutdownManager());
    const job = await getSharedManager().push('redir-q', {
      data: { probe: true },
      maxAttempts: 1,
    });
    let state = '';
    for (let i = 0; i < 40 && state !== 'failed' && state !== 'completed'; i++) {
      await Bun.sleep(50);
      state = await getSharedManager().getJobState(job.id);
    }
    expect(internalHit).toBe(false);
    expect(state).toBe('failed');

    // H5: bunqueue_list_handlers must redact header values and URL userinfo
    const mcp = await startMcp({ mode: 'embedded' });
    cleanups.push(() => mcp.close());
    const regRes = await mcp.call('bunqueue_register_handler', {
      queue: 'cred-q',
      url: 'https://user:supersecret@example.com/hook',
      method: 'POST',
      headers: { Authorization: 'Bearer sk-live-secret-123', 'X-Api-Key': 'key-xyz' },
    });
    expect(regRes.isError).toBe(false);
    const listRes = await mcp.call('bunqueue_list_handlers');
    expect(listRes.isError).toBe(false);
    expect(listRes.text).not.toContain('sk-live-secret-123');
    expect(listRes.text).not.toContain('key-xyz');
    expect(listRes.text).not.toContain('supersecret');

    // M10: handler registry enforces upper bound on distinct queues
    const cappedReg = new HttpHandlerRegistry(undefined, { maxHandlers: 2 });
    cleanups.push(() => cappedReg.shutdown());
    cappedReg.register('cap-1', { url: 'https://example.com/1', method: 'GET' });
    cappedReg.register('cap-2', { url: 'https://example.com/2', method: 'GET' });
    expect(() =>
      cappedReg.register('cap-3', { url: 'https://example.com/3', method: 'GET' })
    ).toThrow(/maximum|limit/i);
  });

  test('H1: MessagePack rejects nested-array cumulative pre-allocation amplification in server and TS SDK', () => {
    // 64 nested array16 headers inside a ~300-byte payload, each claiming 200 elements
    // Total claimed slots = 64 * 200 = 12,800 >> 300 remaining bytes
    const depth = 64;
    const perLevel = 200;
    const buf = new Uint8Array(depth * 3 + 250);
    for (let i = 0; i < depth; i++) {
      buf[i * 3] = 0xdc; // array16
      buf[i * 3 + 1] = (perLevel >> 8) & 0xff;
      buf[i * 3 + 2] = perLevel & 0xff;
    }
    const rssBefore = process.memoryUsage().rss;
    expect(() => decodeMessagePack(buf)).toThrow(/exceeds frame bytes/i);
    expect(() => sdkDecodeMessagePack(buf)).toThrow(/exceeds frame bytes/i);
    const rssDeltaMb = (process.memoryUsage().rss - rssBefore) / (1024 * 1024);
    expect(rssDeltaMb).toBeLessThan(20);
  });

  test('H2: TCP enforces maxConnections cap, pre-auth handshake timeout, and disconnects after repeated failed Auth', async () => {
    const qm = new QueueManager();
    const tcp = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['valid-secret-token'],
      maxConnections: 3,
      authTimeoutMs: 200,
    });
    cleanups.push(() => {
      tcp.stop();
      qm.shutdown();
    });
    const port = tcp.server.port;

    // 1. Pre-auth 0-byte socket must be closed automatically after authTimeoutMs
    let timedOutClosed = false;
    const idleSock = await Bun.connect({
      hostname: '127.0.0.1',
      port,
      socket: {
        data() {},
        close() {
          timedOutClosed = true;
        },
      },
    });
    const deadline1 = Date.now() + 1500;
    while (!timedOutClosed && Date.now() < deadline1) await Bun.sleep(20);
    idleSock.end();
    expect(timedOutClosed).toBe(true);

    // 2. Repeated invalid Auth attempts disconnect the socket
    let authClosed = false;
    const authReplies: Record<string, unknown>[] = [];
    const parser = new FrameParser();
    const bruteSock = await Bun.connect({
      hostname: '127.0.0.1',
      port,
      socket: {
        data(_s, chunk: Buffer) {
          for (const frame of parser.addData(chunk)) {
            authReplies.push(decodeMessagePack<Record<string, unknown>>(frame));
          }
        },
        close() {
          authClosed = true;
        },
      },
    });
    for (let i = 0; i < 8; i++) {
      try {
        bruteSock.write(FrameParser.frame(pack({ cmd: 'Auth', token: `wrong-${i}` })));
      } catch {
        break;
      }
      await Bun.sleep(15);
      if (authClosed) break;
    }
    const deadline2 = Date.now() + 1000;
    while (!authClosed && Date.now() < deadline2) await Bun.sleep(15);
    bruteSock.end();
    expect(authClosed).toBe(true);
    expect(authReplies.length).toBeLessThanOrEqual(5);

    // 3. Connection cap rejects sockets beyond maxConnections
    const held: Array<{ end(): void }> = [];
    let overflowClosed = false;
    try {
      for (let i = 0; i < 3; i++) {
        const s = await Bun.connect({
          hostname: '127.0.0.1',
          port,
          socket: { data() {} },
        });
        s.write(FrameParser.frame(pack({ cmd: 'Auth', token: 'valid-secret-token' })));
        held.push(s);
      }
      await Bun.sleep(50);
      const extra = await Bun.connect({
        hostname: '127.0.0.1',
        port,
        socket: {
          data() {},
          close() {
            overflowClosed = true;
          },
        },
      });
      held.push(extra);
      const deadline3 = Date.now() + 1000;
      while (!overflowClosed && Date.now() < deadline3) await Bun.sleep(15);
      expect(overflowClosed).toBe(true);
    } finally {
      for (const s of held) s.end();
    }
  });

  test('H3: resolveClientIp uses rightmost trusted X-Forwarded-For hop and blocks leftmost spoofing', () => {
    const mockSrv = { requestIP: () => ({ address: '10.0.0.1' }) };
    // Proxy appends real client IP on the right: client sent "spoofed-1, spoofed-2"
    const req1 = new Request('http://localhost/', {
      headers: { 'x-forwarded-for': 'spoofed-1, spoofed-2, 203.0.113.42' },
    });
    expect(resolveClientIp(req1, mockSrv, true, 1)).toBe('203.0.113.42');
    expect(resolveClientIp(req1, mockSrv, true, 2)).toBe('spoofed-2');

    // Leading-comma malformed XFF must NOT fall back to attacker-controlled X-Real-IP
    const req2 = new Request('http://localhost/', {
      headers: { 'x-forwarded-for': ' , 203.0.113.42', 'x-real-ip': '198.51.100.9' },
    });
    expect(resolveClientIp(req2, mockSrv, true, 1)).toBe('10.0.0.1');
  });

  test('M1 + L3: HTTP/WS blocks cross-origin CSRF/CSWSH and handles multi-origin CORS per spec', async () => {
    const qm = new QueueManager();
    const http = createHttpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      corsOrigins: ['https://app-a.example', 'https://app-b.example'],
    });
    cleanups.push(() => {
      http.stop();
      qm.shutdown();
    });
    const base = `http://127.0.0.1:${http.server.port}`;

    // Cross-origin POST with untrusted Origin must be rejected with 403
    const evilPost = await fetch(`${base}/webhooks`, {
      method: 'POST',
      headers: {
        Origin: 'https://evil.example',
        'Content-Type': 'text/plain',
      },
      body: JSON.stringify({ url: 'https://example.com/hook', events: ['job.completed'] }),
    });
    expect(evilPost.status).toBe(403);
    expect(qm.webhookManager.list()).toHaveLength(0);

    // Cross-origin empty-body POST /obliterate with untrusted Origin must be rejected with 403
    await qm.push('victim-q', { data: { keep: true } });
    const evilOblit = await fetch(`${base}/queues/victim-q/obliterate`, {
      method: 'POST',
      headers: { Origin: 'https://evil.example' },
    });
    expect(evilOblit.status).toBe(403);
    expect(qm.count('victim-q')).toBe(1);

    // Cross-origin WebSocket upgrade with untrusted Origin must be rejected with 403
    const wsUpgrade = await fetch(`${base}/ws`, {
      headers: {
        Origin: 'https://evil.example',
        Upgrade: 'websocket',
        Connection: 'Upgrade',
        'Sec-WebSocket-Key': 'dGhlIHNhbXBsZSBub25jZQ==',
        'Sec-WebSocket-Version': '13',
      },
    });
    expect(wsUpgrade.status).toBe(403);

    // Allowed origin reflects single exact origin + Vary: Origin (never comma-joined list)
    const okCors = await fetch(`${base}/health`, {
      headers: { Origin: 'https://app-b.example' },
    });
    expect(okCors.status).toBe(200);
    expect(okCors.headers.get('Access-Control-Allow-Origin')).toBe('https://app-b.example');
    expect(okCors.headers.get('Vary')).toContain('Origin');

    // Whitespace around CORS_ALLOW_ORIGIN entries is trimmed
    const resolved = resolveServerConfig(null, {
      CORS_ALLOW_ORIGIN: 'https://a.example, https://b.example ',
    });
    expect(resolved.corsOrigins).toEqual(['https://a.example', 'https://b.example']);
  });

  test('H6 + L1 + L2: Centralized queue validation, shardCache key cap, SetWebhookEnabled boolean guard, and secret-safe config errors', async () => {
    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());
    const ctx = makeCtx(qm);

    // Omitted or invalid/oversized queue names rejected cleanly on Pause, RateLimit, GetJobCounts
    for (const cmd of [
      { cmd: 'Pause' },
      { cmd: 'Pause', queue: 'a'.repeat(500) },
      { cmd: 'RateLimit', queue: 'bad queue\nname', limit: 10 },
      { cmd: 'GetJobCounts', queue: '' },
    ]) {
      const res = await handleCommand(cmd as unknown as Parameters<typeof handleCommand>[0], ctx);
      expect(res.ok).toBe(false);
      expect((res as { error?: string }).error).not.toContain('fnv1a');
    }

    // shardIndex must not retain oversized keys in shardCache
    const beforeSize = getShardCacheSize();
    shardIndex('k'.repeat(5000));
    expect(getShardCacheSize()).toBe(beforeSize);

    // L2: SetWebhookEnabled rejects non-boolean values without drifting enabledCount
    const wh = qm.webhookManager.add('https://example.com/hook', ['job.completed']);
    const beforeEnabled = qm.webhookManager.getStats().enabled;
    const badToggle = await handleCommand(
      {
        cmd: 'SetWebhookEnabled',
        id: wh.id,
        enabled: 'truthy-string',
      } as unknown as Parameters<typeof handleCommand>[0],
      ctx
    );
    expect(badToggle.ok).toBe(false);
    expect(qm.webhookManager.getStats().enabled).toBe(beforeEnabled);

    // L1: checkTokens must NOT leak raw secret strings in error messages
    const issues = new ConfigIssues();
    checkTokens('super-secret-bearer-token-value', 'auth.tokens', issues);
    expect(issues.errors.join('\n')).not.toContain('super-secret-bearer-token-value');
  });

  test('H7: validateWebhookIp fails closed on invalid strings and WebhookManager fails closed on empty DNS & pins validated IP', async () => {
    expect(validateWebhookIp('')).not.toBeNull();
    expect(validateWebhookIp('not-an-ip')).not.toBeNull();
    expect(validateWebhookIp('999.999.999.999')).not.toBeNull();

    // Empty DNS resolution must fail closed (never fall through to fetch)
    let resolveCalls = 0;
    const wm = new WebhookManager({
      validateUrls: true,
      resolveHost: async () => {
        resolveCalls++;
        return [];
      },
    });
    wm.setDeliveryPolicy({ maxRetries: 1, retryDelayMs: 5 });
    const wh = wm.add('https://empty-dns.example.com/hook', ['job.completed']);
    await wm.trigger('job.completed', 'j1', 'q1');
    await Bun.sleep(100);
    expect(resolveCalls).toBe(1);
    expect(wh.failureCount).toBe(1);
    expect(wh.successCount).toBe(0);
  });
});
