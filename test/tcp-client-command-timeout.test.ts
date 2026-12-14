import { afterEach, expect, test } from 'bun:test';
import { TcpClient } from '../src/client/tcp/client';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { cleanup, startBroker, track } from './tcp-client-support';

// `send(command, { timeout })` gives one command its own timeout, used by the job
// wait for WaitJob, which the broker holds on purpose: under the connection's
// `commandTimeout` a hold at or above it was reported as "Command timeout", and three
// of them forced a reconnect that failed every other in-flight command.

afterEach(() => {
  cleanup();
});

function client(port: number, options: { maxInFlight?: number } = {}): TcpClient {
  return track(
    new TcpClient({
      host: '127.0.0.1',
      port,
      commandTimeout: 200,
      pingInterval: 0,
      maxInFlight: options.maxInFlight ?? 100,
    })
  );
}

test('a command with its own timeout outlives the connection commandTimeout', async () => {
  const broker = startBroker({ commandDelayMs: 500 });
  const tcp = client(broker.port);
  await tcp.connect();

  expect((await tcp.send({ cmd: 'Ping' }, { timeout: 2_000 })).ok).toBe(true);
  await expect(tcp.send({ cmd: 'Ping' })).rejects.toThrow('Command timeout');
});

test('the own timeout also applies once a queued command is sent', async () => {
  // One command in flight at a time: the second waits in the queue, then is sent.
  const broker = startBroker({ commandDelayMs: 350 });
  const tcp = client(broker.port, { maxInFlight: 1 });
  await tcp.connect();

  const first = tcp.send({ cmd: 'Ping' }, { timeout: 2_000 });
  const second = tcp.send({ cmd: 'Ping' }, { timeout: 2_000 });

  expect((await first).ok).toBe(true);
  expect((await second).ok).toBe(true);
});

test('only a command that overruns its own timeout counts toward a forced reconnect', async () => {
  const broker = startBroker({ commandDelayMs: 400 });
  const tcp = client(broker.port);
  await tcp.connect();

  await Promise.all([1, 2, 3].map(() => tcp.send({ cmd: 'Ping' }, { timeout: 2_000 })));
  expect(tcp.getHealth().consecutiveCommandTimeouts).toBe(0);
  expect(tcp.isConnected()).toBe(true);

  await expect(tcp.send({ cmd: 'Ping' }, { timeout: 100 })).rejects.toThrow('Command timeout');
  expect(tcp.getHealth().consecutiveCommandTimeouts).toBe(1);
});

test('the pool forwards the per-command timeout', async () => {
  const broker = startBroker({ commandDelayMs: 500 });
  const pool = track(
    new TcpConnectionPool({
      host: '127.0.0.1',
      port: broker.port,
      poolSize: 1,
      commandTimeout: 200,
      pingInterval: 0,
    })
  );
  await pool.connect();

  expect((await pool.send({ cmd: 'Ping' }, { timeout: 2_000 })).ok).toBe(true);
});
