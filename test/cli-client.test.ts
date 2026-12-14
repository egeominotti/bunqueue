/**
 * CLI Client Tests
 * Tests real src/cli/client.ts (`executeCommand`, `clientTimeoutFor`, `ClientOptions`),
 * real `src/cli/commandRouter.ts` (`buildCommand`), and `FrameParser` against a REAL
 * `createTcpServer` + `QueueManager` (with `RealTcpFaultProxy` for wire faults).
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { clientTimeoutFor, type ClientOptions } from '../src/cli/client';
import { buildCommand } from '../src/cli/commandRouter';
import { FrameParser, FrameSizeError } from '../src/infrastructure/server/protocol';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { decodeMessagePack as unpack, encodeMessagePack as pack } from '../src/shared/msgpack';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

const cleanups: Array<() => void> = [];

afterEach(() => {
  while (cleanups.length > 0) {
    cleanups.pop()!();
  }
});

function startRealServer(opts: { authTokens?: string[] } = {}): {
  qm: QueueManager;
  server: TcpServer;
  port: number;
} {
  const qm = new QueueManager();
  const server = createTcpServer(qm, {
    hostname: '127.0.0.1',
    port: 0,
    ...(opts.authTokens ? { authTokens: opts.authTokens } : {}),
  });
  cleanups.push(() => {
    server.stop();
    qm.shutdown();
  });
  return { qm, server, port: server.server.port };
}

function startProxy(
  upstreamPort: number,
  onRequest?: (cmd: string, payload: Record<string, unknown>) => ProxyAction
): RealTcpFaultProxy {
  const proxy = new RealTcpFaultProxy({
    upstreamPort,
    onRequest: onRequest ? (cmd, payload) => onRequest(cmd, payload) : undefined,
  });
  cleanups.push(() => proxy.stop());
  return proxy;
}

const CLI_RUNNER_CODE = `
import { executeCommand } from './src/cli/client';
const { command, args, options } = JSON.parse(process.argv[1]);
await executeCommand(command, args, options);
`;

async function runExecuteCommand(
  command: string,
  args: string[],
  options: ClientOptions
): Promise<{ exitCode: number; stdout: string; stderr: string }> {
  const proc = Bun.spawn(
    [process.execPath, '-e', CLI_RUNNER_CODE, JSON.stringify({ command, args, options })],
    {
      cwd: process.cwd(),
      stdout: 'pipe',
      stderr: 'pipe',
    }
  );
  const [exitCode, stdout, stderr] = await Promise.all([
    proc.exited,
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
  ]);
  return { exitCode, stdout, stderr };
}

// ---------------------------------------------------------------------------
describe('CLI Client - FrameParser framing', () => {
  test('frame produces valid length-prefixed frame', () => {
    const payload = pack({ cmd: 'Ping' });
    const framed = FrameParser.frame(payload);
    expect(framed.length).toBe(4 + payload.length);
    const len = ((framed[0] << 24) | (framed[1] << 16) | (framed[2] << 8) | framed[3]) >>> 0;
    expect(len).toBe(payload.length);
  });

  test('round-trips through frame + addData', () => {
    const original = { cmd: 'PUSH', queue: 'emails', data: { to: 'a@b.com' } };
    const frames = new FrameParser().addData(FrameParser.frame(pack(original)));
    expect(frames.length).toBe(1);
    const decoded = unpack(frames[0]) as Record<string, unknown>;
    expect(decoded.cmd).toBe('PUSH');
    expect(decoded.queue).toBe('emails');
  });

  test('handles multiple concatenated frames', () => {
    const combined = new Uint8Array([
      ...FrameParser.frame(pack({ cmd: 'Ping' })),
      ...FrameParser.frame(pack({ ok: true })),
    ]);
    const frames = new FrameParser().addData(combined);
    expect(frames.length).toBe(2);
  });

  test('handles partial frames across addData calls', () => {
    const framed = FrameParser.frame(pack({ cmd: 'Stats' }));
    const mid = Math.floor(framed.length / 2);
    const parser = new FrameParser();
    expect(parser.addData(framed.slice(0, mid)).length).toBe(0);
    const frames = parser.addData(framed.slice(mid));
    expect(frames.length).toBe(1);
    expect((unpack(frames[0]) as Record<string, unknown>).cmd).toBe('Stats');
  });

  test('throws FrameSizeError for oversized frames', () => {
    const parser = new FrameParser(1024);
    expect(() => parser.addData(new Uint8Array([0, 0, 8, 0]))).toThrow(FrameSizeError);
  });
});

// ---------------------------------------------------------------------------
describe('CLI Client - clientTimeoutFor', () => {
  test('uses base 30s for non-long-poll commands even when job timeout is larger', () => {
    expect(clientTimeoutFor({ cmd: 'Ping' })).toBe(30_000);
    expect(clientTimeoutFor({ cmd: 'PUSH', queue: 'q', data: {}, timeout: 120_000 })).toBe(30_000);
  });

  test('adds 10s network buffer for long-poll PULL and WaitJob commands', () => {
    expect(clientTimeoutFor({ cmd: 'PULL', queue: 'q', timeout: 5_000 })).toBe(30_000);
    expect(clientTimeoutFor({ cmd: 'PULL', queue: 'q', timeout: 45_000 })).toBe(55_000);
    expect(clientTimeoutFor({ cmd: 'WaitJob', id: 'j1' })).toBe(40_000);
    expect(clientTimeoutFor({ cmd: 'WaitJob', id: 'j1', timeout: 60_000 })).toBe(70_000);
    expect(clientTimeoutFor({ cmd: 'WaitJob', id: 'j1', timeout: 2 ** 31 + 1000 })).toBe(
      2 ** 31 + 11_000
    );
  });
});

// ---------------------------------------------------------------------------
describe('CLI Client - real buildCommand routing', () => {
  test('routes core commands correctly', async () => {
    expect((await buildCommand('push', ['q1', '{"a":1}']))!.cmd).toBe('PUSH');
    expect((await buildCommand('pull', ['q1']))!.cmd).toBe('PULL');
    expect((await buildCommand('ack', ['123']))!.cmd).toBe('ACK');
    expect((await buildCommand('fail', ['123']))!.cmd).toBe('FAIL');
  });

  test('routes monitor commands correctly', async () => {
    expect((await buildCommand('stats', []))!.cmd).toBe('Stats');
    expect((await buildCommand('health', []))!.cmd).toBe('Stats');
    expect((await buildCommand('ping', []))!.cmd).toBe('Ping');
    expect((await buildCommand('metrics', []))!.cmd).toBe('Prometheus');
  });

  test('returns null for unknown command', async () => {
    expect(await buildCommand('nonexistent', [])).toBeNull();
    expect(await buildCommand('', [])).toBeNull();
  });
});

// ---------------------------------------------------------------------------
describe('CLI Client - real executeCommand against real createTcpServer', () => {
  test('executes ping, push, and stats against real server and outputs JSON', async () => {
    const { qm, port } = startRealServer();
    const opts: ClientOptions = { host: '127.0.0.1', port, json: true };

    const ping = await runExecuteCommand('ping', [], opts);
    expect(ping.exitCode).toBe(0);
    expect(JSON.parse(ping.stdout)).toMatchObject({ ok: true });

    const push = await runExecuteCommand('push', ['cli-q', '{"hello":"world"}'], opts);
    expect(push.exitCode).toBe(0);
    const pushed = JSON.parse(push.stdout) as { ok: boolean; id: string };
    expect(pushed.ok).toBe(true);
    expect(typeof pushed.id).toBe('string');
    expect(qm.getStats().waiting).toBe(1);

    const stats = await runExecuteCommand('stats', [], opts);
    expect(stats.exitCode).toBe(0);
    expect(JSON.parse(stats.stdout)).toMatchObject({ ok: true, stats: { waiting: 1 } });
  });

  test('authenticates with valid token and rejects invalid token', async () => {
    const { port } = startRealServer({ authTokens: ['cli-secret-token'] });

    const ok = await runExecuteCommand('ping', [], {
      host: '127.0.0.1',
      port,
      token: 'cli-secret-token',
      json: true,
    });
    expect(ok.exitCode).toBe(0);
    expect(JSON.parse(ok.stdout)).toMatchObject({ ok: true });

    const bad = await runExecuteCommand('ping', [], {
      host: '127.0.0.1',
      port,
      token: 'wrong-token',
      json: true,
    });
    expect(bad.exitCode).toBe(1);
    expect(bad.stderr).toContain('Authentication failed');
  });

  test('exits 1 for WaitJob timeout and missing GetState, and warns on worker register', async () => {
    const { qm, port } = startRealServer();
    const job = await qm.push('cli-wait-q', { data: { n: 1 } });

    const waitRes = await runExecuteCommand('job', ['wait', String(job.id), '--timeout', '60'], {
      host: '127.0.0.1',
      port,
      json: true,
    });
    expect(waitRes.exitCode).toBe(1);
    expect(waitRes.stderr).toContain('Job not completed within timeout');

    const missingState = await runExecuteCommand('job', ['state', 'no-such-job'], {
      host: '127.0.0.1',
      port,
      json: true,
    });
    expect(missingState.exitCode).toBe(1);
    expect(missingState.stderr).toContain('Job not found');

    const reg = await runExecuteCommand(
      'worker',
      ['register', 'cli-w1', '--queues', 'cli-wait-q'],
      {
        host: '127.0.0.1',
        port,
        json: false,
      }
    );
    expect(reg.exitCode).toBe(0);
    expect(reg.stderr).toContain('worker registration is transient');
  });

  test('handles unknown command (exit 1), parse CommandError (exit 2), and refused port (exit 1)', async () => {
    const unknown = await runExecuteCommand('nonexistent', [], {
      host: '127.0.0.1',
      port: 1,
      json: true,
    });
    expect(unknown.exitCode).toBe(1);
    expect(unknown.stderr).toContain('Unknown command: nonexistent');

    const badArgs = await runExecuteCommand('push', [], {
      host: '127.0.0.1',
      port: 1,
      json: true,
    });
    expect(badArgs.exitCode).toBe(2);

    const refused = await runExecuteCommand('ping', [], {
      host: '127.0.0.1',
      port: 1,
      json: true,
    });
    expect(refused.exitCode).toBe(1);
    expect(refused.stderr).toContain('Failed to connect');
  });

  test('surfaces wire-level faults via RealTcpFaultProxy (oversized frame, bad msgpack, abrupt close)', async () => {
    const { port } = startRealServer();

    const oversizedProxy = startProxy(port, () => ({
      rawBytes: new Uint8Array([0x7f, 0xff, 0xff, 0xff]),
    }));
    const oversized = await runExecuteCommand('ping', [], {
      host: '127.0.0.1',
      port: oversizedProxy.port,
      json: false,
    });
    expect(oversized.exitCode).toBe(1);
    expect(oversized.stderr).toContain('Frame too large');
    expect(oversized.stderr).toContain('--tls');

    const invalidMsgpackProxy = startProxy(port, () => ({
      rawBytes: FrameParser.frame(new Uint8Array([0xc1])),
    }));
    const invalid = await runExecuteCommand('ping', [], {
      host: '127.0.0.1',
      port: invalidMsgpackProxy.port,
      json: true,
    });
    expect(invalid.exitCode).toBe(1);
    expect(invalid.stderr).toContain('Invalid response from server');

    const dropProxy = startProxy(port, () => 'drop');
    const dropped = await runExecuteCommand('ping', [], {
      host: '127.0.0.1',
      port: dropProxy.port,
      json: true,
    });
    expect(dropped.exitCode).toBe(1);
    expect(dropped.stderr).toContain('Connection closed');
  });
});

// ---------------------------------------------------------------------------
describe('CLI Client - ClientOptions interface', () => {
  test('accepts minimal required fields with token optional', () => {
    const opts: ClientOptions = {
      host: 'localhost',
      port: 6789,
      json: false,
    };
    expect(opts.host).toBe('localhost');
    expect(opts.port).toBe(6789);
    expect(opts.json).toBe(false);
    expect(opts.token).toBeUndefined();
  });

  test('accepts all fields including token', () => {
    const opts: ClientOptions = {
      host: '127.0.0.1',
      port: 7000,
      json: true,
      token: 'my-secret',
    };
    expect(opts.token).toBe('my-secret');
    expect(opts.json).toBe(true);
  });
});
