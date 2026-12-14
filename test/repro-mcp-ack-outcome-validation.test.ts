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
import { TcpBackend, type McpBackend } from '../src/mcp/adapter';
import { HttpHandlerRegistry } from '../src/mcp/httpHandler';
import { setupTools } from '../src/mcp/toolSetup';
import type { FailJobOptions } from '../src/mcp/types/adapter';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const malformedSingles = [
  null,
  [],
  { applied: false, reason: 'unsupported' },
  { applied: false },
  { applied: true },
];
const malformedBatches = [
  null,
  [],
  { ignoredIds: ['other-job'] },
  { ignoredIndices: 'bad' },
  { ignoredIndices: [-1] },
  { ignoredIndices: [0.5] },
  { ignoredIndices: [1] },
  { ignoredIndices: [0, 0, 0] },
  { ignoredIndices: [0], ignoredIds: [] },
  { ignoredIndices: [0], ignoredIds: ['other-job'] },
];

async function startProxiedMcp(operation: 'ACK' | 'FAIL' | 'ACKB', corruptedData: unknown) {
  shutdownManager();
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-mcp-ack-val-'));
  const qm = new QueueManager({ dataPath: join(dir, 'broker.db') });
  const tcp = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const pendingReqIds = new Set<unknown>();
  let corruptedCount = 0;
  const proxy = new RealTcpFaultProxy({
    upstreamPort: tcp.server.port,
    onRequest: (cmd, req) => {
      if (cmd === operation && req.reqId !== undefined) pendingReqIds.add(req.reqId);
      return 'forward';
    },
    onResponse: (res) => {
      if (res.reqId !== undefined && pendingReqIds.delete(res.reqId)) {
        corruptedCount++;
        return { reply: { ...res, data: corruptedData } };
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

for (const operation of ['ACK', 'FAIL', 'ACKB'] as const) {
  const payloads = operation === 'ACKB' ? malformedBatches : malformedSingles;
  for (const [index, payload] of payloads.entries()) {
    test(`TCP ${operation}: malformed outcome ${index} cannot claim an applied or ignored result`, async () => {
      const mcp = await startProxiedMcp(operation, payload);
      try {
        const queue = `audit-invalid-${operation}-${index}`;
        const { jobId } = await mcp.backend.addJob(queue, 'effect', {});
        await mcp.backend.pullJob(queue);
        const result = await mcp.client.callTool({
          name:
            operation === 'ACKB'
              ? 'bunqueue_ack_job_batch'
              : operation === 'ACK'
                ? 'bunqueue_ack_job'
                : 'bunqueue_fail_job',
          arguments: operation === 'ACKB' ? { jobIds: [jobId] } : { jobId, unrecoverable: true },
        });
        expect(mcp.corruptedCount()).toBe(1);
        expect(await mcp.backend.getJobState(jobId)).toBe(
          operation === 'FAIL' ? 'failed' : 'completed'
        );
        expect(result.isError).toBe(true);
        expect(result.structuredContent).toMatchObject({
          outcome: 'error',
          error: { outcomeUncertain: true, retryable: false },
        });
      } finally {
        await mcp.close();
      }
    });
  }
}

class VoidConsumptionTcpBackend extends TcpBackend {
  override async ackJob(id: string, result?: unknown, token?: string): Promise<void> {
    await super.ackJob(id, result, token);
  }

  override async ackJobBatch(ids: string[], tokens?: string[]): Promise<void> {
    await super.ackJobBatch(ids, tokens);
  }

  override async failJob(id: string, error?: string, options?: FailJobOptions): Promise<void> {
    await super.failJob(id, error, options);
  }
}

test('legacy adapters with explicit Promise<void> consumption methods remain compatible', async () => {
  shutdownManager();
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-mcp-void-adapter-'));
  const qm = new QueueManager({ dataPath: join(dir, 'broker.db') });
  const tcp = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const voidBackend = new VoidConsumptionTcpBackend({ host: '127.0.0.1', port: tcp.server.port });
  await voidBackend.connect();
  const backend: McpBackend = voidBackend;
  const handlers = new HttpHandlerRegistry({ host: '127.0.0.1', port: tcp.server.port });
  const server = new McpServer({ name: 'bunqueue-mcp', version: 'test' });
  setupTools(server, backend, handlers, { env: {}, decision: null });
  const client = new Client({ name: 'test-client', version: '1.0.0' });
  const [serverSide, clientSide] = InMemoryTransport.createLinkedPair();
  await server.connect(serverSide);
  await client.connect(clientSide);
  try {
    const queue = 'audit-legacy-adapter';
    for (const name of ['bunqueue_ack_job', 'bunqueue_ack_job_batch', 'bunqueue_fail_job']) {
      const { jobId } = await backend.addJob(queue, 'effect', {});
      await backend.pullJob(queue);
      const batch = name === 'bunqueue_ack_job_batch';
      const result = await client.callTool({
        name,
        arguments: batch ? { jobIds: [jobId] } : { jobId, unrecoverable: true },
      });
      expect(result.structuredContent).toEqual({
        outcome: 'success',
        data: batch ? { success: true, count: 1 } : { success: true, jobId },
      });
      expect(await backend.getJobState(jobId)).toBe(
        name === 'bunqueue_fail_job' ? 'failed' : 'completed'
      );
    }
  } finally {
    await client.close();
    await server.close();
    handlers.shutdown();
    backend.shutdown();
    tcp.stop();
    qm.shutdown();
    rmSync(dir, { recursive: true, force: true });
    shutdownManager();
  }
});
