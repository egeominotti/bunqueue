/**
 * Regression test: MCP Streamable HTTP multi-session memory & Zod v4 schema sharing.
 *
 * Verifies that:
 * 1. `resultSchemaShape`, `jobOptionsShape`, and `cronOptionsShape` return cached,
 *    referentially identical schema shapes across repeated calls.
 * 2. `createMcpServer` shares a single `AjvJsonSchemaValidator` and shared immutable
 *    Zod input/output schema instances across concurrent sessions without rebuilding
 *    thousands of Zod v4 trees per session.
 * 3. `tools/list` input/output JSON schemas across all 79 core tools (+ 3 workflow tools)
 *    and per-session `dynamic` toolset state remain 100% intact and isolated across
 *    concurrent Streamable HTTP sessions, and `createHostGuard` preserves all
 *    DNS-rebinding rejections with fast-path valid Host lookups.
 */

import { afterEach, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { ElicitRequestSchema } from '@modelcontextprotocol/sdk/types.js';
import type { RegisteredTool } from '@modelcontextprotocol/sdk/server/mcp.js';
import { applyConfirmGuard } from '../src/mcp/confirmGuard';
import { QueueManager } from '../src/application/queueManager';
import { closeAllSharedPools, shutdownManager } from '../src/client';
import { WorkflowStore } from '../src/client/workflow/store';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { EmbeddedBackend, TcpBackend } from '../src/mcp/adapter';
import { HttpHandlerRegistry } from '../src/mcp/httpHandler';
import { createHostGuard } from '../src/mcp/httpSecurity';
import { startHttpTransport } from '../src/mcp/httpTransport';
import { resultSchemaShape } from '../src/mcp/resultSchemas';
import { createMcpServer } from '../src/mcp/serverFactory';
import { TOOL_POLICIES } from '../src/mcp/toolPolicy';
import { resolveToolSettings } from '../src/mcp/toolSetup';
import { cronOptionsShape } from '../src/mcp/tools/cronOptions';
import { jobOptionsShape } from '../src/mcp/tools/schemas';

setDefaultTimeout(20_000);

const cleanups: Array<() => unknown> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()?.();
  closeAllSharedPools();
  shutdownManager();
});

interface InternalRegisteredTool {
  inputSchema?: unknown;
  outputSchema?: unknown;
  enabled: boolean;
}

function getValidator(server: ReturnType<typeof createMcpServer>): unknown {
  return (server.server as unknown as { _jsonSchemaValidator?: unknown })._jsonSchemaValidator;
}

function getRegisteredTools(
  server: ReturnType<typeof createMcpServer>
): Record<string, InternalRegisteredTool> {
  return (server as unknown as { _registeredTools: Record<string, InternalRegisteredTool> })
    ._registeredTools;
}

async function connectHttpClient(url: string) {
  const transport = new StreamableHTTPClientTransport(new URL(url));
  const client = new Client({ name: 'schema-sharing-test', version: '1.0.0' });
  await client.connect(transport);
  cleanups.push(() => client.close());
  return { client, transport };
}

describe('MCP Streamable HTTP schema & validator sharing', () => {
  test('caches resultSchemaShape and shared input option shapes across repeated calls', () => {
    const allToolNames = [
      ...Object.keys(TOOL_POLICIES),
      'bunqueue_enable_toolsets',
      'bunqueue_call_tool',
      'bunqueue_find_tools',
    ];
    expect(allToolNames.length).toBe(85);

    for (const name of allToolNames) {
      const first = resultSchemaShape(name);
      const second = resultSchemaShape(name);
      expect(first).toBe(second);
    }

    expect(jobOptionsShape()).toBe(jobOptionsShape());
    expect(cronOptionsShape()).toBe(cronOptionsShape());
  });

  test('shares one jsonSchemaValidator and immutable Zod schemas across 25 McpServer sessions', async () => {
    const backend = new EmbeddedBackend();
    const handlers = new HttpHandlerRegistry();
    cleanups.push(() => {
      handlers.shutdown();
      backend.shutdown();
    });
    const settings = resolveToolSettings(backend, { env: {} });

    // Warm up one server first so module-level caches are populated before measuring 25 sessions.
    const warmup = createMcpServer(backend, handlers, { settings });
    cleanups.push(() => warmup.close());

    Bun.gc(true);
    const heapBefore = process.memoryUsage().heapUsed;

    const servers = Array.from({ length: 25 }, () =>
      createMcpServer(backend, handlers, { settings })
    );
    cleanups.push(async () => {
      await Promise.all(servers.map((s) => s.close()));
    });

    Bun.gc(true);
    const heapDeltaMiB = (process.memoryUsage().heapUsed - heapBefore) / (1024 * 1024);

    const firstValidator = getValidator(servers[0]);
    expect(firstValidator).toBeDefined();
    const firstTools = getRegisteredTools(servers[0]);
    const toolNames = Object.keys(firstTools);
    expect(toolNames).toHaveLength(79);

    for (let i = 1; i < servers.length; i++) {
      expect(getValidator(servers[i])).toBe(firstValidator);
      const tools = getRegisteredTools(servers[i]);
      for (const name of toolNames) {
        expect(tools[name].inputSchema).toBeDefined();
        expect(tools[name].outputSchema).toBeDefined();
        expect(tools[name].inputSchema).toBe(firstTools[name].inputSchema);
        expect(tools[name].outputSchema).toBe(firstTools[name].outputSchema);
      }
    }

    // Before caching, 25 McpServer instances retained ~180 MiB of JS heap; shared schemas keep it well under 25 MiB.
    expect(heapDeltaMiB).toBeLessThan(25);
  });

  test('preserves input/output schemas for all 82 tools and isolates dynamic toolsets across HTTP sessions', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bunqueue-mcp-schema-share-'));
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));

    const qm = new QueueManager({ dataPath: join(dir, 'broker.db') });
    const tcp = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    cleanups.push(() => {
      tcp.stop();
      qm.shutdown();
    });

    const wfPath = join(dir, 'workflow.db');
    new WorkflowStore(wfPath).close();

    const backend = new TcpBackend({ host: '127.0.0.1', port: tcp.server.port });
    await backend.connect();
    const handlers = new HttpHandlerRegistry({ host: '127.0.0.1', port: tcp.server.port });
    cleanups.push(() => {
      handlers.shutdown();
      backend.shutdown();
    });

    // 1. Full 82-tool catalog (79 core + 3 workflow tools) over Streamable HTTP
    const fullSettings = resolveToolSettings(backend, {
      env: { BUNQUEUE_MCP_WORKFLOW_DB: wfPath },
    });
    const fullHttp = startHttpTransport({
      host: '127.0.0.1',
      port: 0,
      stopGraceMs: 1_000,
      createServer: () => createMcpServer(backend, handlers, { settings: fullSettings }),
    });
    cleanups.push(() => fullHttp.close());

    const [fullA, fullB] = await Promise.all([
      connectHttpClient(fullHttp.url),
      connectHttpClient(fullHttp.url),
    ]);
    const listA = await fullA.client.listTools();
    const listB = await fullB.client.listTools();
    expect(listA.tools).toHaveLength(82);
    expect(listB.tools).toEqual(listA.tools);

    for (const tool of listA.tools) {
      expect(tool.inputSchema.type).toBe('object');
      expect(tool.outputSchema?.type).toBe('object');
      const outProps = (tool.outputSchema as { properties?: Record<string, { enum?: string[] }> })
        .properties;
      expect(outProps?.outcome?.enum).toEqual([
        'success',
        'not_applied',
        'confirmation_required',
        'error',
      ]);
      expect(outProps?.data).toBeDefined();
      expect(outProps?.error).toBeDefined();
      expect(outProps?.suggestedAction).toBeDefined();
    }

    const addJobTool = listA.tools.find((t) => t.name === 'bunqueue_add_job');
    const addProps = (addJobTool?.inputSchema as { properties?: Record<string, unknown> })
      .properties;
    expect(addProps).toHaveProperty('queue');
    expect(addProps).toHaveProperty('name');
    expect(addProps).toHaveProperty('data');
    expect(addProps).toHaveProperty('deduplication');
    expect(addProps).toHaveProperty('backoff');
    expect(addProps).toHaveProperty('tags');
    expect(addProps).not.toHaveProperty('confirm');

    const added = await fullA.client.callTool({
      name: 'bunqueue_add_job',
      arguments: { queue: 'shared-q', name: 'email', data: { userId: 42 } },
    });
    expect(added.isError).not.toBe(true);
    expect(added.structuredContent).toMatchObject({
      outcome: 'success',
      data: { jobId: expect.any(String) },
    });

    const counts = await fullB.client.callTool({
      name: 'bunqueue_get_job_counts',
      arguments: { queue: 'shared-q' },
    });
    expect(counts.structuredContent).toMatchObject({
      outcome: 'success',
      data: { queue: 'shared-q', waiting: 1 },
    });

    // 2. Concurrent dynamic + destructive-confirm HTTP sessions must stay isolated
    const dynamicSettings = resolveToolSettings(backend, {
      env: {
        BUNQUEUE_MCP_WORKFLOW_DB: wfPath,
        BUNQUEUE_MCP_TOOLSETS: 'dynamic',
        BUNQUEUE_MCP_CONFIRM: 'destructive',
      },
    });
    const dynamicHttp = startHttpTransport({
      host: '127.0.0.1',
      port: 0,
      stopGraceMs: 1_000,
      createServer: () => createMcpServer(backend, handlers, { settings: dynamicSettings }),
    });
    cleanups.push(() => dynamicHttp.close());

    const [dynA, dynB] = await Promise.all([
      connectHttpClient(dynamicHttp.url),
      connectHttpClient(dynamicHttp.url),
    ]);
    const initialCatalog = ['bunqueue_call_tool', 'bunqueue_enable_toolsets'];
    expect((await dynA.client.listTools()).tools.map((t) => t.name).sort()).toEqual(initialCatalog);
    expect((await dynB.client.listTools()).tools.map((t) => t.name).sort()).toEqual(initialCatalog);

    const enabled = await dynA.client.callTool({
      name: 'bunqueue_enable_toolsets',
      arguments: { toolsets: ['jobs', 'queues'] },
    });
    expect(enabled.isError).not.toBe(true);

    const dynATools = (await dynA.client.listTools()).tools;
    expect(dynATools.map((t) => t.name)).toContain('bunqueue_add_job');
    expect(dynATools.map((t) => t.name)).toContain('bunqueue_obliterate_queue');

    // Guarded tool in confirm mode carries `confirm`, while non-guarded shared schema is untouched
    const guardedObliterate = dynATools.find((t) => t.name === 'bunqueue_obliterate_queue');
    expect(
      (guardedObliterate?.inputSchema as { properties?: Record<string, unknown> }).properties
    ).toHaveProperty('confirm');
    const unguardedAdd = dynATools.find((t) => t.name === 'bunqueue_add_job');
    expect(
      (unguardedAdd?.inputSchema as { properties?: Record<string, unknown> }).properties
    ).not.toHaveProperty('confirm');

    // Session B must NOT see session A's enabled toolsets or be able to dispatch them
    expect((await dynB.client.listTools()).tools.map((t) => t.name).sort()).toEqual(initialCatalog);
    const blockedOnB = await dynB.client.callTool({
      name: 'bunqueue_call_tool',
      arguments: {
        name: 'bunqueue_add_job',
        arguments: { queue: 'shared-q', name: 'sneak', data: {} },
      },
    });
    expect(blockedOnB.isError).toBe(true);
    expect(blockedOnB.structuredContent).toMatchObject({
      outcome: 'error',
      error: { code: 'rejected_transition' },
    });
  });

  test('createHostGuard fast-paths exact allowed Host headers while rejecting DNS rebinding', () => {
    const guard = createHostGuard({
      host: '127.0.0.1',
      port: 6791,
      allowedHosts: ['mcp.example.com', 'proxy.example.com:8443'],
      allowedOrigins: ['https://app.example.com'],
    });
    const req = (host: string | null, origin?: string) => {
      const headers = new Headers();
      if (host !== null) headers.set('host', host);
      if (origin !== undefined) headers.set('origin', origin);
      return new Request('http://127.0.0.1:6791/mcp', { method: 'POST', headers });
    };

    expect(guard(req('127.0.0.1:6791'))).toBeNull();
    expect(guard(req('localhost:6791'))).toBeNull();
    expect(guard(req('[::1]:6791'))).toBeNull();
    expect(guard(req('  LOCALHOST:6791  '))).toBeNull();
    expect(guard(req('mcp.example.com'))).toBeNull();
    expect(guard(req('MCP.example.com:443'))).toBeNull();
    expect(guard(req('proxy.example.com:8443'))).toBeNull();
    expect(guard(req('127.0.0.1:6791', 'http://127.0.0.1:6791'))).toBeNull();
    expect(guard(req('127.0.0.1:6791', 'https://app.example.com'))).toBeNull();

    expect(guard(req(null))?.status).toBe(403);
    expect(guard(req(''))?.status).toBe(403);
    expect(guard(req('evil.example:6791'))?.status).toBe(403);
    expect(guard(req('127.0.0.1:6791.evil.example'))?.status).toBe(403);
    expect(guard(req('127.0.0.1:6792'))?.status).toBe(403);
    expect(guard(req('proxy.example.com:8444'))?.status).toBe(403);
    expect(guard(req('127.0.0.1:6791', 'http://evil.example'))?.status).toBe(403);
  });

  test('repeated confirmation elicitations keep shared Ajv._cache bounded and guardedSchemaCache isolates distinct base schemas', async () => {
    const backend = new EmbeddedBackend();
    const handlers = new HttpHandlerRegistry();
    cleanups.push(() => {
      handlers.shutdown();
      backend.shutdown();
    });
    const settings = resolveToolSettings(backend, {
      env: { BUNQUEUE_MCP_CONFIRM: 'destructive' },
    });

    const server = createMcpServer(backend, handlers, { settings });
    const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
    const client = new Client(
      { name: 'elicit-cache-test', version: '1.0.0' },
      { capabilities: { elicitation: { form: {} } } }
    );
    client.setRequestHandler(ElicitRequestSchema, async () => ({
      action: 'accept' as const,
      content: { confirm: true },
    }));
    await Promise.all([server.connect(serverTransport), client.connect(clientTransport)]);
    cleanups.push(async () => {
      await client.close();
      await server.close();
    });

    const validator = getValidator(server) as { _ajv: { _cache: Map<unknown, unknown> } };
    expect(validator._ajv._cache).toBeInstanceOf(Map);

    // First elicitation compiles the hoisted schema at most once.
    const first = await client.callTool({
      name: 'bunqueue_drain_queue',
      arguments: { queue: 'elicit-q-0' },
    });
    expect(first.isError).not.toBe(true);
    const cacheSizeAfterFirst = validator._ajv._cache.size;

    // 10 more confirmation elicitations must reuse the exact same cached Ajv validator.
    for (let i = 1; i <= 10; i++) {
      const res = await client.callTool({
        name: 'bunqueue_drain_queue',
        arguments: { queue: `elicit-q-${i}` },
      });
      expect(res.isError).not.toBe(true);
    }
    expect(validator._ajv._cache.size).toBe(cacheSizeAfterFirst);

    // guardedSchemaCache must not collide when distinct base inputSchemas share a tool name.
    const schemaA = z.object({ queue: z.string(), alphaOnly: z.string().optional() });
    const schemaB = z.object({ queue: z.string(), betaOnly: z.number().optional() });
    const toolA = { inputSchema: schemaA, handler: async () => ({ content: [] }) };
    const toolB = { inputSchema: schemaB, handler: async () => ({ content: [] }) };
    applyConfirmGuard(
      server,
      new Map([['bunqueue_drain_queue', toolA as unknown as RegisteredTool]]),
      backend,
      { decision: null, threshold: 0.8 }
    );
    applyConfirmGuard(
      server,
      new Map([['bunqueue_drain_queue', toolB as unknown as RegisteredTool]]),
      backend,
      { decision: null, threshold: 0.8 }
    );
    const shapeA = (toolA.inputSchema as unknown as { shape: Record<string, unknown> }).shape;
    const shapeB = (toolB.inputSchema as unknown as { shape: Record<string, unknown> }).shape;
    expect(shapeA).toHaveProperty('alphaOnly');
    expect(shapeA).not.toHaveProperty('betaOnly');
    expect(shapeB).toHaveProperty('betaOnly');
    expect(shapeB).not.toHaveProperty('alphaOnly');
  });
});
