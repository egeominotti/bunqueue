/**
 * Act 5: HTTP REST, Prometheus, Dashboard, 20-client SSE (1.2s silent TTFT),
 * 10-client WebSocket, HMAC-SHA256 Webhook verification, Native TLS + live
 * zero-drop certificate rotation, QueueEvents/QueueEventsProducer, and Edge Forwarder.
 */
import { createHmac } from 'node:crypto';
import { join } from 'node:path';
import { QueueManager } from '../../src/application/queueManager';
import { createHttpServer } from '../../src/infrastructure/server/http';
import { createTcpServer } from '../../src/infrastructure/server/tcp';
import { runAct5TlsAndEdge } from './act5-tls-edge';
import { assert, type OmegaContext, waitFor } from './harness';

function generateSelfSignedCert(keyPath: string, certPath: string, failures: string[]): void {
  const proc = Bun.spawnSync([
    'openssl',
    'req',
    '-x509',
    '-newkey',
    'rsa:2048',
    '-nodes',
    '-keyout',
    keyPath,
    '-out',
    certPath,
    '-days',
    '1',
    '-subj',
    '/CN=localhost',
    '-addext',
    'subjectAltName=IP:127.0.0.1,DNS:localhost',
  ]);
  assert(
    proc.exitCode === 0,
    `openssl cert generation failed: ${proc.stderr.toString()}`,
    failures
  );
}

export async function runAct5Transports(ctx: OmegaContext): Promise<Record<string, unknown>> {
  const dbPath = join(ctx.workDir, 'act5-transports.sqlite');
  const qm = new QueueManager({ dataPath: dbPath, validateWebhookUrls: false });

  const key1 = join(ctx.workDir, 'k1.pem');
  const cert1 = join(ctx.workDir, 'c1.pem');
  const key2 = join(ctx.workDir, 'k2.pem');
  const cert2 = join(ctx.workDir, 'c2.pem');
  generateSelfSignedCert(key1, cert1, ctx.failures);
  generateSelfSignedCert(key2, cert2, ctx.failures);

  const tcpSrv = createTcpServer(qm, {
    port: 0,
    hostname: '127.0.0.1',
    authTokens: ['omega-act5-tok'],
    tls: { certFile: cert1, keyFile: key1 },
  });
  const httpSrv = createHttpServer(qm, {
    port: 0,
    hostname: '127.0.0.1',
    authTokens: ['omega-act5-tok'],
  });
  const authHdr = { Authorization: 'Bearer omega-act5-tok' };
  const httpPort = httpSrv.server.port!;
  const tcpPort = tcpSrv.server.port;
  const httpBase = `http://127.0.0.1:${httpPort}`;

  const whSecret = 'omega-hmac-secret-key';
  let webhookVerified = false;
  const whSrv = Bun.serve({
    port: 0,
    hostname: '127.0.0.1',
    async fetch(req) {
      const body = await req.text();
      const sig = req.headers.get('x-webhook-signature') || '';
      const expected = createHmac('sha256', whSecret).update(body).digest('hex');
      if (sig === expected && body.includes('completed')) webhookVerified = true;
      return new Response('ok');
    },
  });

  const wsClients: WebSocket[] = [];
  try {
    qm.webhookManager.add(
      `http://127.0.0.1:${whSrv.port}/hook`,
      ['job.completed'],
      'omega-http',
      whSecret
    );

    for (let i = 0; i < 10; i++) {
      const r = await fetch(`${httpBase}/queues/omega-http/jobs`, {
        method: 'POST',
        headers: { ...authHdr, 'Content-Type': 'application/json' },
        body: JSON.stringify({ name: `rest-${i}`, data: { i } }),
      });
      assert(r.ok, `REST POST failed: ${r.status}`, ctx.failures);
    }
    const listDesc = (await (
      await fetch(`${httpBase}/queues/omega-http/jobs/list?state=waiting&asc=false&limit=5`, {
        headers: authHdr,
      })
    ).json()) as { jobs: Array<{ data: { i: number } }> };
    assert(
      listDesc.jobs.length === 5,
      `HTTP list asc=false expected 5, got ${listDesc.jobs.length}`,
      ctx.failures
    );
    const descOrder = listDesc.jobs.map((j) => j.data.i);
    for (let idx = 1; idx < descOrder.length; idx++) {
      assert(
        descOrder[idx] < descOrder[idx - 1],
        `HTTP list asc=false not strictly descending: ${descOrder.join(',')}`,
        ctx.failures
      );
    }
    const promText = await (await fetch(`${httpBase}/prometheus`, { headers: authHdr })).text();
    assert(
      promText.includes('bunqueue_jobs_waiting'),
      'Prometheus missing bunqueue_jobs_waiting',
      ctx.failures
    );
    const dashRes = await fetch(`${httpBase}/dashboard`, { headers: authHdr });
    assert(dashRes.ok, `Dashboard endpoint failed: ${dashRes.status}`, ctx.failures);

    // 20 concurrent SSE clients on /jobs/:id/stream with 1.2s silent TTFT + 40 chunks = 800 frames
    const streamJob = await qm.push('omega-sse', { name: 'llm', data: { prompt: 'hi' } });
    const pulledSse = await qm.pullWithLock('omega-sse', 'sse-w', 0, 30_000);
    assert(
      pulledSse.job && String(pulledSse.job.id) === String(streamJob.id),
      'pull SSE job failed',
      ctx.failures
    );
    let sseChunksReceived = 0;
    const sseClients = Array.from({ length: 20 }, async () => {
      const r = await fetch(`${httpBase}/jobs/${streamJob.id}/stream`, {
        headers: authHdr,
        signal: AbortSignal.timeout(10_000),
      });
      assert(r.ok && r.body, `SSE failed: ${r.status}`, ctx.failures);
      const reader = r.body.getReader();
      const dec = new TextDecoder();
      let buf = '';
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        buf += dec.decode(value, { stream: true });
        let idx: number;
        while ((idx = buf.indexOf('\n\n')) !== -1) {
          const frame = buf.slice(0, idx);
          buf = buf.slice(idx + 2);
          if (frame.includes('event: chunk')) sseChunksReceived++;
          if (frame.includes('event: eof')) return;
        }
      }
    });
    await Bun.sleep(1200);
    for (let c = 0; c < 40; c++) {
      qm.streamJobChunk(streamJob.id, { tok: c }, 'chunk', pulledSse.token!);
    }
    await qm.ack(streamJob.id, { done: true }, pulledSse.token!);
    await Promise.all(sseClients);
    assert(
      sseChunksReceived === 20 * 40,
      `SSE chunks expected 800, got ${sseChunksReceived}`,
      ctx.failures
    );

    // 10 WebSocket clients + HMAC Webhook trigger
    let wsReceived = 0;
    const openedWs = await Promise.all(
      Array.from(
        { length: 10 },
        () =>
          new Promise<WebSocket>((resolve, reject) => {
            const ws = new WebSocket(`ws://127.0.0.1:${httpPort}/ws/queues/omega-http`, {
              headers: authHdr,
            } as unknown as string[]);
            ws.onopen = () => resolve(ws);
            ws.onerror = () => reject(new Error('ws open failed'));
            ws.onmessage = () => {
              wsReceived++;
            };
          })
      )
    );
    wsClients.push(...openedWs);
    const pulledHttp = await qm.pullWithLock('omega-http', 'w-http', 0, 30_000);
    await qm.ack(pulledHttp.job!.id, { ok: 1 }, pulledHttp.token!);
    await waitFor(
      () => wsReceived >= 10 && webhookVerified,
      5_000,
      'WS fanout + HMAC webhook',
      ctx.failures
    );

    const tlsEdge = await runAct5TlsAndEdge(ctx, tcpSrv, tcpPort, cert1, cert2, key2);
    return {
      status: 'PASS',
      restListAscFalseOrder: descOrder,
      prometheusOk: true,
      dashboardOk: true,
      sse20ClientsFrames: sseChunksReceived,
      ws10ClientsReceived: wsReceived,
      hmacSha256WebhookVerified: webhookVerified,
      tlsJobsAcrossCertRotation: tlsEdge.tlsDone,
      tlsHotReloadMs: tlsEdge.rotMs,
      edgeForwarded: tlsEdge.fwdCount,
      edgeCentralWaiting: tlsEdge.centralWaiting,
    };
  } finally {
    for (const ws of wsClients) {
      try {
        ws.close();
      } catch {
        // Already closed.
      }
    }
    whSrv.stop(true);
    httpSrv.stop();
    tcpSrv.stop();
    qm.shutdown();
  }
}
