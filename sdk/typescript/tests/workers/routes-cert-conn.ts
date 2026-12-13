/** Workerd certification route: Connection, ConnectionPool, and TcpConnectionPool. */

import { Connection, ConnectionPool, TcpConnectionPool } from 'bunqueue-client';
import { ensure, tcpConn, uniq } from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

async function verifyPipelinedBurst(
  label: string,
  send: (cmd: { cmd: string }) => Promise<Record<string, unknown>>,
  requireUniqueReqIds: boolean
): Promise<void> {
  const responses = await Promise.all(
    Array.from({ length: 24 }, (_, idx) => send(idx % 2 === 0 ? { cmd: 'Ping' } : { cmd: 'Stats' }))
  );
  const seen = new Set<string>();
  for (let i = 0; i < responses.length; i += 1) {
    const res = responses[i];
    ensure(res.ok === true, `${label}[${i}] failed`);
    const reqId = res.reqId !== undefined ? String(res.reqId) : '';
    ensure(reqId.length > 0, `${label}[${i}] missing reqId`);
    if (requireUniqueReqIds) {
      ensure(!seen.has(reqId), `${label}[${i}] duplicate reqId ${reqId}`);
      seen.add(reqId);
    }
    if (i % 2 === 0) {
      const data = res.data as { pong?: boolean } | undefined;
      ensure(data?.pong === true && res.stats === undefined, `${label}[${i}] Ping crossed reqId`);
    } else {
      const stats = res.stats as { waiting?: unknown } | undefined;
      ensure(typeof stats?.waiting === 'number' && res.data === undefined, `${label}[${i}] Stats`);
    }
  }
}

export async function certConn(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-conn');
  const connOpts = { host: env.BQ_HOST, port: Number(env.BQ_PORT) };

  // 1. Connection (7 methods) — closed before opening pools to stay well under socket limits
  const b = (v: boolean): boolean => v;
  const n = (v: number): number => v;
  const c1 = new Connection(connOpts);
  let c1Clone: Connection | null = null;
  try {
    ensure(!b(c1.isConnected) && !b(c1.isClosed) && n(c1.generation) === 0, 'Connection init');
    await tracker.invoke('Connection', 'connect', () => c1.connect());
    ensure(b(c1.isConnected) && n(c1.generation) === 1, 'Connection post-connect state');
    ensure(await tracker.invoke('Connection', 'ping', () => c1.ping()), 'Connection.ping failed');
    const hello = await tracker.invoke('Connection', 'hello', () => c1.hello());
    ensure(hello.ok === true && Number(hello.protocolVersion) >= 1, 'Connection.hello failed');
    await tracker.invoke('Connection', 'call', () =>
      verifyPipelinedBurst('Connection', (cmd) => c1.call(cmd), true)
    );
    tracker.call('Connection', 'disconnect', () => c1.disconnect());
    ensure(!b(c1.isConnected) && !b(c1.isClosed), 'Connection.disconnect state');
    await c1.connect();
    ensure(b(c1.isConnected) && n(c1.generation) === 2, 'Connection reconnect generation');
    c1Clone = tracker.call('Connection', 'clone', () => c1.clone());
    ensure(await c1Clone.ping(), 'Connection.clone ping failed');
    tracker.call('Connection', 'close', () => c1.close());
    ensure(b(c1.isClosed) && !b(c1.isConnected), 'Connection.close state');
  } finally {
    c1Clone?.close();
    c1.close();
  }

  // 2. ConnectionPool (5 methods)
  const pool = new ConnectionPool(2, connOpts);
  let poolClone: Connection | null = null;
  try {
    ensure(pool.size === 2 && !b(pool.isConnected), 'ConnectionPool initial state');
    await tracker.invoke('ConnectionPool', 'connect', () => pool.connect());
    ensure(b(pool.isConnected) && n(pool.generation) >= 1, 'ConnectionPool connected state');
    await tracker.invoke('ConnectionPool', 'call', () =>
      verifyPipelinedBurst('ConnectionPool', (cmd) => pool.call(cmd), false)
    );
    ensure(await tracker.invoke('ConnectionPool', 'ping', () => pool.ping()), 'Pool.ping failed');
    poolClone = tracker.call('ConnectionPool', 'clone', () => pool.clone());
    ensure(await poolClone.ping(), 'ConnectionPool.clone ping failed');
    tracker.call('ConnectionPool', 'close', () => pool.close());
    ensure(!b(pool.isConnected), 'ConnectionPool.close did not disconnect');
  } finally {
    poolClone?.close();
    pool.close();
  }

  // 3. TcpConnectionPool (15 methods)
  const tcpPool = new TcpConnectionPool(tcpConn(env, 2));
  const refPool = new TcpConnectionPool(tcpConn(env, 1));
  const closePool = new TcpConnectionPool(tcpConn(env, 1));
  try {
    let reconnects = 0;
    tracker.call('TcpConnectionPool', 'onReconnect', () => {
      tcpPool.onReconnect(() => {
        reconnects += 1;
      });
    });
    await tracker.invoke('TcpConnectionPool', 'connect', () => tcpPool.connect());
    ensure(reconnects === 2, `onReconnect emitted ${reconnects}, expected 2`);
    ensure(
      tracker.call('TcpConnectionPool', 'isConnected', () => tcpPool.isConnected()),
      'TcpConnectionPool.isConnected false'
    );
    ensure(
      tracker.call('TcpConnectionPool', 'getConnectedCount', () => tcpPool.getConnectedCount()) ===
        2,
      'TcpConnectionPool.getConnectedCount mismatch'
    );
    ensure(
      tracker.call('TcpConnectionPool', 'getPoolSize', () => tcpPool.getPoolSize()) === 2,
      'TcpConnectionPool.getPoolSize mismatch'
    );

    const tcpHello = await tracker.invoke('TcpConnectionPool', 'hello', () => tcpPool.hello());
    ensure(tcpHello.ok === true && tcpHello.protocolVersion >= 1, 'TcpConnectionPool.hello failed');

    const sent = await tracker.invoke('TcpConnectionPool', 'send', () =>
      tcpPool.send({ cmd: 'Ping' })
    );
    ensure(sent.ok === true, 'TcpConnectionPool.send failed');

    const parallel = await tracker.invoke('TcpConnectionPool', 'sendParallel', () =>
      tcpPool.sendParallel([{ cmd: 'Ping' }, { cmd: 'Ping' }])
    );
    ensure(
      parallel.length === 2 && parallel.every((r) => r.ok === true),
      'TcpConnectionPool.sendParallel failed'
    );

    const leases = tracker.call('TcpConnectionPool', 'reserveLongPoll', () => [
      tcpPool.reserveLongPoll(1),
      tcpPool.reserveLongPoll(1),
      tcpPool.reserveLongPoll(1),
    ]);
    ensure(leases[0] !== null && leases[1] !== null && leases[2] === null, 'reserveLongPoll bad');
    try {
      const leased = await leases[0].send({ cmd: 'Ping' });
      ensure(leased.ok === true, 'leased long-poll send failed');
    } finally {
      leases[0].release();
      leases[1].release();
    }

    const health = tracker.call('TcpConnectionPool', 'getHealth', () => tcpPool.getHealth());
    ensure(health.connectedCount === 2 && health.totalCommands >= 3, 'TcpConnectionPool.getHealth');
    tracker.call('TcpConnectionPool', 'setPoolKey', () => tcpPool.setPoolKey(uniq('pool-key')));

    tracker.call('TcpConnectionPool', 'addRef', () => refPool.addRef());
    tracker.call('TcpConnectionPool', 'release', () => refPool.release());
    ensure(refPool.isClosed(), 'TcpConnectionPool.release did not close');

    tracker.call('TcpConnectionPool', 'close', () => closePool.close());
    ensure(
      tracker.call('TcpConnectionPool', 'isClosed', () => closePool.isClosed()),
      'TcpConnectionPool.isClosed false'
    );
    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    tcpPool.close();
    refPool.close();
    closePool.close();
  }
}
