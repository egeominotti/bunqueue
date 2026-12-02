import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { TopTcpClient } from '../src/cli/top/client';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { encodeMessagePack } from '../src/shared/msgpack';

let qm: QueueManager | null = null;
let server: TcpServer | null = null;
let client: TopTcpClient | null = null;

afterEach(() => {
  client?.close();
  client = null;
  server?.stop();
  server = null;
  qm?.shutdown();
  qm = null;
});

function startBroker(authTokens?: string[]) {
  qm = new QueueManager();
  server = createTcpServer(qm, {
    hostname: '127.0.0.1',
    port: 0,
    ...(authTokens ? { authTokens } : {}),
  });
  return { qm, server, port: server.server.port };
}

async function moveJobToDlq(manager: QueueManager, queue: string, error: string, data: unknown) {
  const job = await manager.push(queue, { data, maxAttempts: 1 });
  const pulled = await manager.pull(queue);
  expect(pulled?.id).toBe(job.id);
  await manager.fail(job.id, error);
  return job.id;
}

describe('bunqueue top: persistent TCP client against live broker', () => {
  test('authenticates, fetches overview/queues/workers/crons, and reads queue detail + limits', async () => {
    const { qm: manager, port } = startBroker(['top-secret']);
    await manager.push('billing', { data: { amount: 100 }, priority: 5 });
    await manager.push('emails', { data: { to: 'a@b.com' }, delay: 60_000 });
    manager.setRateLimit('billing', 50);
    manager.setConcurrency('billing', 10);
    manager.workerManager.register('worker-1', ['billing', 'emails']);
    manager.addCron({ name: 'nightly-sync', queue: 'billing', data: {}, schedule: '0 0 * * *' });

    client = new TopTcpClient({ host: '127.0.0.1', port, token: 'top-secret' });
    const [snapshot, detail] = await Promise.all([
      client.fetchSnapshot(),
      client.fetchQueueDetail('billing'),
    ]);

    expect(snapshot.connected).toBe(true);
    expect(snapshot.serverVersion).toBeTruthy();
    expect(snapshot.queues.map((q) => q.name).sort()).toEqual(['billing', 'emails']);
    expect(snapshot.workers.total).toBe(1);
    expect(snapshot.workers.list[0].name).toBe('worker-1');
    expect(snapshot.crons).toHaveLength(1);
    expect(snapshot.crons[0].name).toBe('nightly-sync');

    expect(detail.name).toBe('billing');
    expect(detail.counts.waiting + detail.counts.prioritized).toBe(1);
    expect(detail.limits?.rateLimit).toBe(50);
    expect(detail.limits?.concurrencyLimit).toBe(10);
  });

  test('fails cleanly when server auth token is rejected', async () => {
    const { port } = startBroker(['expected-token']);
    client = new TopTcpClient({ host: '127.0.0.1', port, token: 'wrong-token' });
    await expect(client.fetchSnapshot()).rejects.toThrow(/Authentication failed/i);
  });

  test('fetches newest tail of DLQ, clusters errors, toggles pause, and retries canary vs all', async () => {
    const { qm: manager, port } = startBroker();
    // Seed 2 old errors, then 4 newer Stripe 429s + 2 schema errors.
    await moveJobToDlq(manager, 'billing', 'LegacyOldError: stale', {});
    await moveJobToDlq(manager, 'billing', 'LegacyOldError: stale', {});
    const recentIds: string[] = [];
    for (let i = 0; i < 4; i++) {
      recentIds.push(
        String(
          await moveJobToDlq(
            manager,
            'billing',
            `StripeRateLimitError: 429 Too Many Requests req_abc0000${i}`,
            { i }
          )
        )
      );
    }
    for (let i = 0; i < 2; i++) {
      await moveJobToDlq(
        manager,
        'billing',
        `TypeError: expected integer at $.amount (Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig)`,
        { amount: '49,90' }
      );
    }

    client = new TopTcpClient({ host: '127.0.0.1', port });

    // Limit 6 should fetch the newest 6 (4 Stripe + 2 TypeError), NOT the 2 oldest LegacyOldError rows.
    const triage = await client.fetchDlqTriage('billing', 6);
    expect(triage.totalInDlq).toBe(8);
    expect(triage.analyzed).toBe(6);
    expect(triage.clusters).toHaveLength(2);
    expect(triage.clusters[0].count).toBe(4);
    expect(triage.clusters[0].normalizedError).toContain('StripeRateLimitError');
    expect(triage.clusters[1].count).toBe(2);
    expect(triage.clusters[1].normalizedError).not.toContain('eyJhbGciOiJIUzI1NiJ9');

    // Empty DLQ on a queue with no failures
    const empty = await client.fetchDlqTriage('clean-queue', 50);
    expect(empty.totalInDlq).toBe(0);
    expect(empty.clusters).toEqual([]);

    // Pause / resume toggle
    await client.togglePause('billing', true);
    expect(manager.isPaused('billing')).toBe(true);
    await client.togglePause('billing', false);
    expect(manager.isPaused('billing')).toBe(false);

    // Canary single-job retry leaves the other 7 in DLQ
    const canaryRetried = await client.retryDlqJob('billing', recentIds[0]);
    expect(canaryRetried).toBe(1);
    expect(manager.getDlqStats('billing').total).toBe(7);

    // Retry all remaining DLQ jobs
    const allRetried = await client.retryDlqAll('billing');
    expect(allRetried).toBe(7);
    expect(manager.getDlqStats('billing').total).toBe(0);
  });

  test('executes live queue/job/webhook/cron controls and redacts sensitive job payloads', async () => {
    const { qm: manager, port } = startBroker();
    manager.addCron({ name: 'temp-cron', queue: 'ops', data: {}, schedule: '0 * * * *' });
    const wh = manager.webhookManager.add(
      'https://user:pass@hooks.example.com/ev',
      ['job.failed'],
      'ops'
    );

    client = new TopTcpClient({ host: '127.0.0.1', port });

    // Rate limit & concurrency set/clear
    await client.setRateLimit('ops', 25);
    await client.setConcurrency('ops', 5);
    let detail = await client.fetchQueueDetail('ops');
    expect(detail.limits?.rateLimit).toBe(25);
    expect(detail.limits?.concurrencyLimit).toBe(5);
    await client.setRateLimit('ops', null);
    await client.setConcurrency('ops', null);
    detail = await client.fetchQueueDetail('ops');
    expect(detail.limits?.rateLimit).toBeNull();
    expect(detail.limits?.concurrencyLimit).toBeNull();

    // Quick push + job detail with redaction + logs + cancel
    const pushedId = await client.pushJob('ops', { apiKey: 'sk_live_secret1234', item: 'ok' });
    expect(pushedId.length).toBeGreaterThan(0);
    manager.addLog(pushedId as never, 'Processing started', 'info');
    const jobDetail = await client.fetchJobDetail(pushedId);
    expect(jobDetail.id).toBe(pushedId);
    expect(jobDetail.dataPreview).toContain('[REDACTED]');
    expect(jobDetail.dataPreview).not.toContain('sk_live_secret1234');
    expect(jobDetail.logs.some((l) => l.message.includes('Processing started'))).toBe(true);
    await client.cancelJob(pushedId);

    // Delayed job promote + discard to DLQ + drain
    const delayed = await manager.push('ops', { data: { d: 1 }, delay: 60_000 });
    await client.promoteJob(String(delayed.id));
    const toDiscard = await manager.push('ops', { data: { d: 2 } });
    await client.discardJob(String(toDiscard.id));
    expect(manager.getDlqStats('ops').total).toBe(1);
    const drained = await client.drainQueue('ops');
    expect(drained).toBeGreaterThanOrEqual(1);

    // Purge DLQ (includes discarded job + explicit failure)
    await moveJobToDlq(manager, 'ops', 'FatalError', {});
    expect(await client.purgeDlq('ops')).toBe(2);
    expect(manager.getDlqStats('ops').total).toBe(0);

    // Webhooks: credentials scrubbed in snapshot, toggle enabled, remove
    const snap = await client.fetchSnapshot();
    expect(snap.webhooks).toHaveLength(1);
    expect(snap.webhooks[0].url).not.toContain('user:pass');
    await client.toggleWebhook(wh.id, false);
    expect((await client.fetchSnapshot()).webhooks[0].enabled).toBe(false);
    await client.removeWebhook(wh.id);
    expect((await client.fetchSnapshot()).webhooks).toHaveLength(0);

    // Cron delete & compactMemory
    await client.deleteCron('temp-cron');
    expect((await client.fetchSnapshot()).crons).toHaveLength(0);
    await client.compactMemory();
  });

  test('reconnects transparently after broker restart on the same port', async () => {
    const { port } = startBroker();
    client = new TopTcpClient({ host: '127.0.0.1', port });
    const first = await client.fetchSnapshot();
    expect(first.connected).toBe(true);

    // Restart server on the same port
    server?.stop();
    qm?.shutdown();
    qm = new QueueManager();
    await qm.push('after-restart', { data: { ok: true } });
    server = createTcpServer(qm, { hostname: '127.0.0.1', port });

    // First call after drop may fail or reconnect; ensure subsequent snapshot succeeds cleanly.
    let recovered = false;
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        const snap = await client.fetchSnapshot();
        if (snap.queues.some((q) => q.name === 'after-restart')) {
          recovered = true;
          break;
        }
      } catch {
        // Retry once after disconnect notice
      }
    }
    expect(recovered).toBe(true);
  });

  test('rejects promptly on malformed MessagePack frame without deadlocking client', async () => {
    let replyBad = true;
    const rawServer = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        data(sock) {
          if (replyBad) {
            replyBad = false;
            sock.write(FrameParser.frame(new Uint8Array([0xc1, 0xc1, 0xc1])));
          } else {
            sock.write(FrameParser.frame(encodeMessagePack({ ok: true, version: '2.9.99' })));
          }
        },
      },
    });
    try {
      client = new TopTcpClient({
        host: '127.0.0.1',
        port: rawServer.port,
        commandTimeoutMs: 1500,
      });
      const started = Date.now();
      await expect(client.fetchSnapshot()).rejects.toThrow(/Invalid msgpack/i);
      // Must fail immediately on decode error, not wait for the 1500ms command timeout.
      expect(Date.now() - started).toBeLessThan(800);
    } finally {
      rawServer.stop(true);
    }
  });

  test('propagates transport disconnect during optional ListWebhooks call instead of swallowing it', async () => {
    let calls = 0;
    const rawServer = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        data(sock) {
          calls += 1;
          if (calls === 1) {
            sock.write(FrameParser.frame(encodeMessagePack({ ok: true, version: '2.9.99' })));
          } else if (calls === 2) {
            sock.write(FrameParser.frame(encodeMessagePack({ ok: true, data: {} })));
          } else if (calls === 3) {
            sock.write(FrameParser.frame(encodeMessagePack({ ok: true, data: { queues: [] } })));
          } else {
            // Drop TCP connection mid-flight during optional ListWebhooks
            sock.end();
          }
        },
      },
    });
    try {
      client = new TopTcpClient({
        host: '127.0.0.1',
        port: rawServer.port,
        commandTimeoutMs: 1000,
      });
      await expect(client.fetchSnapshot()).rejects.toThrow(/closed|disconnect|timeout/i);
    } finally {
      rawServer.stop(true);
    }
  });

  test('scrubs sensitive query-string secrets from webhook URLs while preserving safe params', async () => {
    const { qm: manager, port } = startBroker();
    manager.webhookManager.add(
      'https://admin:hunter2@hooks.example.com/ev?token=tok_secret_999&api_key=sk_live_123456789&env=prod',
      ['job.failed'],
      'ops'
    );
    client = new TopTcpClient({ host: '127.0.0.1', port });
    const snap = await client.fetchSnapshot();
    expect(snap.webhooks).toHaveLength(1);
    const url = snap.webhooks[0].url;
    expect(url).not.toContain('admin');
    expect(url).not.toContain('hunter2');
    expect(url).not.toContain('tok_secret_999');
    expect(url).not.toContain('sk_live_123456789');
    expect(url).toContain('env=prod');
  });

  test('closes socket cleanly if client.close() is invoked while connection is opening', async () => {
    let serverReceivedBytes = 0;
    const rawServer = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        data(_sock, data) {
          serverReceivedBytes += data.byteLength;
        },
      },
    });
    try {
      client = new TopTcpClient({
        host: '127.0.0.1',
        port: rawServer.port,
        token: 'secret',
        commandTimeoutMs: 500,
      });
      const pending = client.fetchSnapshot();
      client.close();
      await expect(pending).rejects.toThrow(/Client closed/i);
      await Bun.sleep(20);
      expect(serverReceivedBytes).toBe(0);
    } finally {
      rawServer.stop(true);
    }
  });

  test('rejects cleanly on non-object MessagePack reply (null) and drops socket without TypeError', async () => {
    const rawServer = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        data(sock) {
          sock.write(FrameParser.frame(encodeMessagePack(null)));
        },
      },
    });
    try {
      client = new TopTcpClient({
        host: '127.0.0.1',
        port: rawServer.port,
        commandTimeoutMs: 1000,
      });
      await expect(client.fetchSnapshot()).rejects.toThrow(/Invalid response object/i);
    } finally {
      rawServer.stop(true);
    }
  });
});
