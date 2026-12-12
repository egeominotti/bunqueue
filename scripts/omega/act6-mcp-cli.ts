/**
 * Act 6 companion: Real MCP Streamable HTTP Server (initialize + tools/call
 * bunqueue_add_job with parsed JSON-RPC validation) + real CLI push & stats.
 */
import { join } from 'node:path';
import { TcpBackend } from '../../src/mcp/backend/tcp';
import { HttpHandlerRegistry } from '../../src/mcp/httpHandler';
import { startHttpTransport } from '../../src/mcp/httpTransport';
import { createMcpServer } from '../../src/mcp/serverFactory';
import { assert, type OmegaContext, reservePortPair, spawnBroker } from './harness';

function parseMcpJsonRpcPayload(raw: string): Record<string, unknown> {
  const trimmed = raw.trim();
  if (trimmed.startsWith('{')) {
    return JSON.parse(trimmed) as Record<string, unknown>;
  }
  const dataLines = trimmed
    .split('\n')
    .filter((line) => line.startsWith('data:'))
    .map((line) => line.slice('data:'.length).trim())
    .filter((line) => line.length > 0 && line !== '[DONE]');
  const lastJson = dataLines[dataLines.length - 1];
  if (!lastJson) {
    throw new Error(`No JSON-RPC payload in MCP response: ${trimmed.slice(0, 200)}`);
  }
  return JSON.parse(lastJson) as Record<string, unknown>;
}

export async function runAct6McpAndCli(
  ctx: OmegaContext
): Promise<{ mcpJobId: string; cliJobId: string; cliWaiting: number }> {
  const mcpDb = join(ctx.workDir, 'act6-mcp.sqlite');
  const { tcpPort, httpPort } = reservePortPair();
  const token = 'omega-act6-tok';
  const broker = await spawnBroker(
    {
      DATA_PATH: mcpDb,
      HOST: '127.0.0.1',
      TCP_PORT: String(tcpPort),
      HTTP_PORT: String(httpPort),
      AUTH_TOKENS: token,
    },
    httpPort,
    ctx.failures
  );

  const mcpBackend = new TcpBackend({ host: '127.0.0.1', port: tcpPort, token });
  const registry = new HttpHandlerRegistry({ host: '127.0.0.1', port: tcpPort, token });
  let mcpSrv: ReturnType<typeof startHttpTransport> | null = null;

  try {
    await mcpBackend.connect();
    mcpSrv = startHttpTransport({
      createServer: () => createMcpServer(mcpBackend, registry),
      host: '127.0.0.1',
      port: 0,
      tokens: ['omega-mcp-tok'],
    });
    const mcpUrl = mcpSrv.url;
    const initRes = await fetch(mcpUrl, {
      method: 'POST',
      headers: {
        Authorization: 'Bearer omega-mcp-tok',
        'Content-Type': 'application/json',
        Accept: 'application/json, text/event-stream',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        method: 'initialize',
        params: {
          protocolVersion: '2025-03-26',
          capabilities: {},
          clientInfo: { name: 'omega', version: '1.0' },
        },
      }),
    });
    assert(initRes.ok, `MCP init HTTP ${initRes.status}`, ctx.failures);
    const sid = initRes.headers.get('mcp-session-id');
    assert(sid, 'MCP missing session id', ctx.failures);

    const callRes = await fetch(mcpUrl, {
      method: 'POST',
      headers: {
        Authorization: 'Bearer omega-mcp-tok',
        'Content-Type': 'application/json',
        Accept: 'application/json, text/event-stream',
        'mcp-session-id': sid,
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 2,
        method: 'tools/call',
        params: {
          name: 'bunqueue_add_job',
          arguments: { queue: 'omega-mcp-q', name: 'mcp-job', data: { hello: 'mcp' } },
        },
      }),
    });
    assert(callRes.ok, `MCP tools/call HTTP ${callRes.status}`, ctx.failures);
    const rpc = parseMcpJsonRpcPayload(await callRes.text());
    assert(
      !('error' in rpc) || rpc.error === undefined,
      `MCP JSON-RPC error: ${JSON.stringify(rpc.error)}`,
      ctx.failures
    );
    const rpcResult = rpc.result as
      { isError?: boolean; content?: Array<{ text?: string }> } | undefined;
    assert(
      rpcResult && rpcResult.isError !== true,
      `MCP tool returned error: ${JSON.stringify(rpcResult)}`,
      ctx.failures
    );
    const contentText = rpcResult.content?.[0]?.text ?? '';
    const toolPayload = JSON.parse(contentText) as { jobId?: string; id?: string };
    const mcpJobId = String(toolPayload.jobId ?? toolPayload.id ?? '');
    assert(mcpJobId.length > 0, `MCP tool payload missing jobId: ${contentText}`, ctx.failures);

    const pushProc = Bun.spawnSync([
      process.execPath,
      'src/cli/index.ts',
      '--host',
      '127.0.0.1',
      '--port',
      String(tcpPort),
      '--token',
      token,
      '--json',
      'push',
      'omega-cli-q',
      '{"from":"cli"}',
    ]);
    assert(
      pushProc.exitCode === 0,
      `CLI push failed (${pushProc.exitCode}): ${pushProc.stderr.toString()}`,
      ctx.failures
    );
    const pushJson = JSON.parse(pushProc.stdout.toString().trim()) as { ok?: boolean; id?: string };
    const cliJobId = String(pushJson.id ?? '');
    assert(
      pushJson.ok === true && cliJobId.length > 0,
      `Invalid CLI push response: ${JSON.stringify(pushJson)}`,
      ctx.failures
    );

    const statsProc = Bun.spawnSync([
      process.execPath,
      'src/cli/index.ts',
      '--host',
      '127.0.0.1',
      '--port',
      String(tcpPort),
      '--token',
      token,
      '--json',
      'stats',
    ]);
    assert(
      statsProc.exitCode === 0,
      `CLI stats failed (${statsProc.exitCode}): ${statsProc.stderr.toString()}`,
      ctx.failures
    );
    const statsJson = JSON.parse(statsProc.stdout.toString().trim()) as {
      ok?: boolean;
      stats?: { waiting?: number };
      waiting?: number;
    };
    const cliWaiting = Number(statsJson.stats?.waiting ?? statsJson.waiting ?? 0);
    assert(
      cliWaiting >= 2,
      `CLI stats expected >= 2 waiting (MCP + CLI), got ${JSON.stringify(statsJson)}`,
      ctx.failures
    );

    return { mcpJobId, cliJobId, cliWaiting };
  } finally {
    await mcpSrv?.close();
    registry.shutdown();
    mcpBackend.shutdown();
    broker.kill('SIGTERM');
    await broker.exited;
  }
}
