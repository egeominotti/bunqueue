import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { QueueManager } from '../src/application/queueManager';
import { shutdownManager } from '../src/client/manager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { TcpBackend } from '../src/mcp/adapter';
import { HttpHandlerRegistry } from '../src/mcp/httpHandler';
import { setupTools } from '../src/mcp/toolSetup';
import { startMcp } from './mcp-harness';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

async function startProxiedMcp(
  targetCmd: string,
  corruptReply: (reply: Record<string, unknown>) => Record<string, unknown>
) {
  shutdownManager();
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-mcp-uncertain-'));
  const qm = new QueueManager({ dataPath: join(dir, 'broker.db') });
  const tcp = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const pendingReqIds = new Set<unknown>();
  let corruptedCount = 0;
  const proxy = new RealTcpFaultProxy({
    upstreamPort: tcp.server.port,
    onRequest: (cmd, req) => {
      if (cmd === targetCmd && req.reqId !== undefined) pendingReqIds.add(req.reqId);
      return 'forward';
    },
    onResponse: (res) => {
      if (res.reqId !== undefined && pendingReqIds.delete(res.reqId)) {
        corruptedCount++;
        return { reply: corruptReply(res) };
      }
      return 'forward';
    },
  });
  const backend = new TcpBackend({ host: '127.0.0.1', port: proxy.port });
  await backend.connect();
  const handlers = new HttpHandlerRegistry({ host: '127.0.0.1', port: proxy.port });
  const server = new McpServer({ name: 'bunqueue-mcp', version: 'test' });
  setupTools(server, backend, handlers, { env: {}, decision: null });
  const client = new Client({ name: 'test-client', version: '1.0.0' });
  const [serverSide, clientSide] = InMemoryTransport.createLinkedPair();
  await server.connect(serverSide);
  await client.connect(clientSide);

  return {
    backend,
    client,
    corruptedCount: () => corruptedCount,
    close: async () => {
      await client.close();
      await server.close();
      handlers.shutdown();
      backend.shutdown();
      proxy.stop();
      tcp.stop();
      qm.shutdown();
      rmSync(dir, { recursive: true, force: true });
      shutdownManager();
    },
  };
}

test('an invalid broker reply after PUSH preserves the admitted job and reports uncertainty', async () => {
  const m = await startProxiedMcp('PUSH', (res) => ({ ok: true, reqId: res.reqId }));
  try {
    const result = await m.client.callTool({
      name: 'bunqueue_add_job',
      arguments: { queue: 'uncertain-push', name: 'task', data: {} },
    });
    expect(m.corruptedCount()).toBe(1);
    expect((await m.backend.getJobCounts('uncertain-push')).waiting).toBe(1);
    expect(result.isError).toBe(true);
    const envelope = result.structuredContent as {
      outcome: string;
      error: { code: string; retryable: boolean; outcomeUncertain?: boolean };
      suggestedAction: string;
    };
    expect(envelope.outcome).toBe('error');
    expect(envelope.error.code).not.toBe('invalid_input');
    expect(envelope.error.retryable).toBe(false);
    expect(envelope.error.outcomeUncertain).toBe(true);
    expect(envelope.suggestedAction).toContain('reconcile');
  } finally {
    await m.close();
  }
});

test('a dispatcher refusal before loading a write tool reports definite non-execution', async () => {
  const m = await startMcp({ env: { BUNQUEUE_MCP_TOOLSETS: 'dynamic' } });
  try {
    const result = await m.client.callTool({
      name: 'bunqueue_call_tool',
      arguments: {
        name: 'bunqueue_add_job',
        arguments: { queue: 'not-dispatched', name: 'task', data: {} },
      },
    });
    expect((await m.backend.getJobCounts('not-dispatched')).waiting).toBe(0);
    expect(result.isError).toBe(true);
    const envelope = result.structuredContent as {
      error: { retryable: boolean; outcomeUncertain?: boolean };
    };
    expect(envelope.error.retryable).toBe(false);
    expect(envelope.error.outcomeUncertain).not.toBe(true);
  } finally {
    await m.close();
  }
});

for (const operation of ['bulk', 'webhook', 'worker'] as const) {
  test(`malformed ${operation} replies after a real write require reconciliation`, async () => {
    const config =
      operation === 'bulk'
        ? {
            cmd: 'PUSHB',
            corrupt: (res: Record<string, unknown>) => ({ ok: true, reqId: res.reqId }),
            name: 'bunqueue_add_jobs_bulk',
            args: { queue: 'uncertain-bulk', jobs: [{ name: 'task', data: {} }] },
          }
        : operation === 'webhook'
          ? {
              cmd: 'AddWebhook',
              corrupt: (res: Record<string, unknown>) => ({
                ok: true,
                data: {},
                reqId: res.reqId,
              }),
              name: 'bunqueue_add_webhook',
              args: { url: 'https://example.com/unused', events: ['job.completed'] },
            }
          : {
              cmd: 'RegisterWorker',
              corrupt: (res: Record<string, unknown>) => ({
                ok: true,
                data: {},
                reqId: res.reqId,
              }),
              name: 'bunqueue_register_worker',
              args: { name: 'uncertain-worker', queues: ['uncertain-worker'] },
            };

    const m = await startProxiedMcp(config.cmd, config.corrupt);
    try {
      const result = await m.client.callTool({ name: config.name, arguments: config.args });
      expect(m.corruptedCount()).toBe(1);
      if (operation === 'bulk')
        expect((await m.backend.getJobCounts('uncertain-bulk')).waiting).toBe(1);
      else if (operation === 'webhook') expect(await m.backend.listWebhooks()).toHaveLength(1);
      else expect(await m.backend.listWorkers()).toHaveLength(1);
      expect(result.isError).toBe(true);
      expect(result.structuredContent).toMatchObject({
        outcome: 'error',
        error: { retryable: false, outcomeUncertain: true },
        suggestedAction: expect.stringContaining('reconcile'),
      });
      expect((result.structuredContent as { error: { code: string } }).error.code).not.toBe(
        'invalid_input'
      );
    } finally {
      await m.close();
    }
  });
}

for (const mode of ['embedded', 'tcp'] as const) {
  test(`registered heartbeat, lock and handler tools advertise boolean results (${mode})`, async () => {
    const m = await startMcp({ mode });
    try {
      const { tools } = await m.client.listTools();
      const calls = [
        { name: 'bunqueue_worker_heartbeat', args: { workerId: 'missing-worker' } },
        { name: 'bunqueue_job_heartbeat', args: { jobId: 'missing-job' } },
        {
          name: 'bunqueue_extend_lock',
          args: { jobId: 'missing-job', token: 'missing-token', duration: 1000 },
        },
        { name: 'bunqueue_unregister_handler', args: { queue: 'missing-handler' } },
      ];
      for (const call of calls) {
        const tool = tools.find((candidate) => candidate.name === call.name);
        expect(tool).toBeDefined();
        const schema = tool?.outputSchema as {
          type: 'object';
          properties: { data: { anyOf: Array<{ properties?: { success?: { type?: string } } }> } };
        };
        expect(schema.properties.data.anyOf[0].properties?.success?.type).toBe('boolean');
        const result = await m.client.callTool({ name: call.name, arguments: call.args });
        expect(result.structuredContent).toMatchObject({
          outcome: 'not_applied',
          data: { success: false },
        });
      }
    } finally {
      await m.close();
    }
  });
}

test('dynamic argument rejection and unknown targets carry definite non-execution', async () => {
  const m = await startMcp({ env: { BUNQUEUE_MCP_TOOLSETS: 'dynamic,jobs' } });
  try {
    for (const args of [
      { name: 'bunqueue_add_job', arguments: { queue: 'dispatch-invalid' } },
      { name: 'bunqueue_missing_tool', arguments: {} },
    ]) {
      const result = await m.client.callTool({ name: 'bunqueue_call_tool', arguments: args });
      expect(result.isError).toBe(true);
      expect(result.structuredContent).toMatchObject({
        outcome: 'error',
        error: { retryable: false, outcomeUncertain: false },
      });
    }
    expect((await m.backend.getJobCounts('dispatch-invalid')).waiting).toBe(0);
  } finally {
    await m.close();
  }
});
