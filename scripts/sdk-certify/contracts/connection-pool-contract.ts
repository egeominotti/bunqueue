import { once } from 'node:events';
import { connect, createServer, type AddressInfo, type Socket } from 'node:net';
import {
  CoverageTracker,
  ensure,
  eventually,
  type CoverageMode,
} from '../../../test/core-e2e/support/tracker';
import type { SdkClientModule, TcpConn } from './types';

interface TcpProxy {
  port: number;
  clientSockets: Socket[];
  close(): Promise<void>;
}

async function startPassThroughProxy(targetHost: string, targetPort: number): Promise<TcpProxy> {
  const clientSockets: Socket[] = [];
  const allSockets = new Set<Socket>();
  const server = createServer((inbound) => {
    clientSockets.push(inbound);
    allSockets.add(inbound);
    const upstream = connect({ host: targetHost, port: targetPort });
    allSockets.add(upstream);
    const teardown = () => {
      allSockets.delete(inbound);
      allSockets.delete(upstream);
      if (!inbound.destroyed) inbound.destroy();
      if (!upstream.destroyed) upstream.destroy();
    };
    inbound.pipe(upstream);
    upstream.pipe(inbound);
    inbound.on('error', teardown);
    upstream.on('error', teardown);
    inbound.on('close', teardown);
    upstream.on('close', teardown);
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address() as AddressInfo | null;
  if (!address) {
    server.close();
    throw new Error('Failed to bind pass-through proxy');
  }
  return {
    port: address.port,
    clientSockets,
    async close() {
      for (const s of allSockets) s.destroy();
      allSockets.clear();
      await new Promise<void>((res) => server.close(() => res()));
    },
  };
}

async function closedLocalPort(): Promise<number> {
  const probe = createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const { port } = probe.address() as AddressInfo;
  await new Promise<void>((res, rej) => probe.close((err) => (err ? rej(err) : res())));
  return port;
}

async function verifyPipelinedBurst(
  label: string,
  send: (cmd: { cmd: string }) => Promise<Record<string, unknown>>,
  requireUniqueReqIds: boolean,
  onMidFlight?: () => void
): Promise<void> {
  const requests = Array.from({ length: 50 }, (_, idx) =>
    send(idx % 2 === 0 ? { cmd: 'Ping' } : { cmd: 'Stats' })
  );
  if (onMidFlight) {
    // Yield microtasks so async call() enters pending map before responses settle.
    await Promise.resolve();
    await Promise.resolve();
    onMidFlight();
  }
  const responses = await Promise.all(requests);
  const seenReqIds = new Set<string>();
  for (let i = 0; i < responses.length; i++) {
    const res = responses[i];
    ensure(res.ok === true, `${label}[${i}] failed`);
    const reqId = res.reqId !== undefined ? String(res.reqId) : '';
    ensure(reqId.length > 0, `${label}[${i}] missing reqId`);
    if (requireUniqueReqIds) {
      ensure(!seenReqIds.has(reqId), `${label}[${i}] duplicate reqId ${reqId}`);
      seenReqIds.add(reqId);
    }
    if (i % 2 === 0) {
      const data = res.data as { pong?: boolean } | undefined;
      ensure(data?.pong === true && res.stats === undefined, `${label}[${i}] Ping crossed reqId`);
    } else {
      const stats = res.stats as { waiting?: unknown } | undefined;
      ensure(
        typeof stats?.waiting === 'number' && res.data === undefined,
        `${label}[${i}] Stats crossed reqId`
      );
    }
  }
}

export async function runConnectionPoolContract(
  client: SdkClientModule,
  conn: TcpConn,
  mode: CoverageMode
): Promise<CoverageTracker> {
  const tracker = new CoverageTracker(mode, 'connection-pool-contract');
  const c1 = new client.Connection(conn);
  const tokenProbe = new client.Connection({ ...conn, token: 'probe-token', tls: true });
  const deadPort = await closedLocalPort();
  const backoffProbe = new client.Connection({
    host: '127.0.0.1',
    port: deadPort,
    connectTimeoutMs: 1_000,
  });
  let clonedConn: InstanceType<SdkClientModule['Connection']> | null = null;
  let pool: InstanceType<SdkClientModule['ConnectionPool']> | null = null;
  let poolClone: InstanceType<SdkClientModule['Connection']> | null = null;
  let proxy: TcpProxy | null = null;

  try {
    const b = (v: boolean): boolean => v;
    const n = (v: number): number => v;

    ensure(
      !b(c1.isConnected) && !b(c1.isClosed) && !b(c1.isBackedOff),
      'Connection initial bool getters'
    );
    ensure(n(c1.inFlightCount) === 0 && n(c1.generation) === 0, 'Connection initial num getters');
    ensure(c1.hasToken === Boolean(conn.token) && c1.useTls === Boolean(conn.tls), 'flag getters');
    ensure(tokenProbe.hasToken === true && tokenProbe.useTls === true, 'Probe getters mismatch');

    let connectFailed = false;
    try {
      await backoffProbe.connect();
    } catch {
      connectFailed = true;
    }
    ensure(connectFailed && backoffProbe.isBackedOff === true, 'Connection.isBackedOff not set');

    await tracker.invoke('Connection', 'connect', () => c1.connect());
    ensure(b(c1.isConnected) && n(c1.generation) === 1, 'Connection post-connect getters');
    ensure(await tracker.invoke('Connection', 'ping', () => c1.ping()), 'Connection.ping failed');

    const hello = await tracker.invoke('Connection', 'hello', () => c1.hello());
    ensure(hello.ok === true && Number(hello.protocolVersion) >= 1, 'Connection.hello failed');

    let observedInFlight = 0;
    await tracker.invoke('Connection', 'call', async () => {
      await verifyPipelinedBurst(
        'Connection',
        (cmd) => c1.call(cmd),
        true,
        () => {
          observedInFlight = c1.inFlightCount;
        }
      );
    });
    ensure(observedInFlight > 0 && c1.inFlightCount === 0, 'Connection.inFlightCount invariant');

    tracker.call('Connection', 'disconnect', () => c1.disconnect());
    ensure(!b(c1.isConnected) && !b(c1.isClosed), 'Connection.disconnect state');
    await c1.connect();
    ensure(b(c1.isConnected) && n(c1.generation) === 2, 'Connection reconnect generation');

    clonedConn = tracker.call('Connection', 'clone', () => c1.clone());
    ensure(await clonedConn.ping(), 'Cloned Connection.ping failed');

    tracker.call('Connection', 'close', () => c1.close());
    ensure(b(c1.isClosed) && !b(c1.isConnected), 'Connection.close state');

    // ConnectionPool methods + health-aware selection over real pass-through proxy
    proxy = await startPassThroughProxy(conn.host, conn.port);
    pool = new client.ConnectionPool(2, {
      host: '127.0.0.1',
      port: proxy.port,
      token: conn.token,
      tls: conn.tls,
    });
    ensure(pool.size === 2 && !b(pool.isConnected), 'ConnectionPool initial getters');

    let disconnects = 0;
    pool.on('disconnect', () => {
      disconnects += 1;
    });
    await tracker.invoke('ConnectionPool', 'connect', () => pool!.connect());
    ensure(b(pool.isConnected) && n(pool.generation) >= 1, 'ConnectionPool connected getters');
    await eventually(
      () => proxy!.clientSockets.length === 2,
      (ok) => ok === true,
      'Expected 2 member TCP sockets in proxy',
      5_000
    );

    await tracker.invoke('ConnectionPool', 'call', () =>
      verifyPipelinedBurst('ConnectionPool', (cmd) => pool!.call(cmd), false)
    );

    // Drop member 0 on the wire; pool must stay connected via member 1 and route health-aware.
    proxy.clientSockets[0].destroy();
    await eventually(
      () => disconnects >= 1,
      (ok) => ok === true,
      'Pool disconnect event missed'
    );
    ensure(b(pool.isConnected), 'Pool should remain connected with healthy sibling');
    ensure(
      await tracker.invoke('ConnectionPool', 'ping', () => pool!.ping()),
      'ConnectionPool.ping failed after single member drop'
    );
    for (let i = 0; i < 4; i++) {
      ensure(
        (await pool.call({ cmd: 'Stats' })).ok === true,
        `ConnectionPool.call[${i}] failed after single member drop`
      );
    }
    ensure(
      proxy.clientSockets.length === 2,
      `Expected health-aware routing without lazy reconnect, saw ${proxy.clientSockets.length} sockets`
    );

    poolClone = tracker.call('ConnectionPool', 'clone', () => pool!.clone());
    ensure(await poolClone.ping(), 'ConnectionPool.clone ping failed');

    tracker.call('ConnectionPool', 'close', () => pool!.close());
    ensure(!b(pool.isConnected), 'ConnectionPool.close did not disconnect');
  } finally {
    c1.close();
    tokenProbe.close();
    backoffProbe.close();
    clonedConn?.close();
    poolClone?.close();
    pool?.close();
    if (proxy) await proxy.close();
  }

  return tracker;
}
