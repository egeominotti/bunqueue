/**
 * Issue #94 — Worker never recovers from a half-open TCP connection.
 *
 * https://github.com/egeominotti/bunqueue/issues/94
 *
 * A TCP connection becomes "half-open" when the socket dies WITHOUT a FIN/RST:
 * the host is suspended/hibernated, or a NAT / load-balancer silently drops an
 * idle connection. From the client's TCP stack the socket still looks alive —
 * writes succeed (they go into the kernel send buffer), no `error`/`close`
 * event ever fires. The ONLY application-level signal that the peer is gone is
 * that responses stop coming back.
 *
 * We reproduce the EXACT client-visible condition with a REAL `QueueManager` +
 * REAL `createTcpServer` fronted by a transparent loopback TCP black-hole proxy:
 * `goHalfOpen()` silently drops traffic on currently open proxy sockets WITHOUT
 * sending FIN/RST, while new connections opened AFTER the black-hole relay
 * verbatim to the real broker.
 */

import { describe, it, expect, afterEach } from 'bun:test';
import type { Socket, TCPSocketListener } from 'bun';
import { QueueManager } from '../src/application/queueManager';
import { TcpClient } from '../src/client/tcp/client';
import { Worker } from '../src/client/worker';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';

// ---------------------------------------------------------------------------
// Transparent half-open fault proxy in front of a REAL createTcpServer
// ---------------------------------------------------------------------------

interface ProxyClientState {
  dead: boolean;
  closed: boolean;
  upstream: Socket<ProxyUpstreamState> | null;
  pendingUpstream: Uint8Array[];
}

interface ProxyUpstreamState {
  client: Socket<ProxyClientState>;
}

interface HalfOpenBrokerController {
  readonly port: number;
  readonly qm: QueueManager;
  /** Total sockets the proxy has accepted (proxy for "reconnect happened"). */
  connectionsAccepted(): number;
  /** Number of sockets currently open and NOT black-holed. */
  liveConnections(): number;
  /** Black-hole every CURRENTLY open socket without FIN/RST. New sockets stay healthy. */
  goHalfOpen(): void;
  stop(): void;
}

const activeCleanups: Array<() => void> = [];

function startRealBrokerWithHalfOpenProxy(): HalfOpenBrokerController {
  const qm = new QueueManager();
  const realServer: TcpServer = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const open = new Set<Socket<ProxyClientState>>();
  const upstreams = new Set<Socket<ProxyUpstreamState>>();
  let accepted = 0;
  let stopped = false;

  const connectUpstream = async (
    client: Socket<ProxyClientState>,
    state: ProxyClientState
  ): Promise<void> => {
    try {
      const upstream = await Bun.connect<ProxyUpstreamState>({
        hostname: '127.0.0.1',
        port: realServer.server.port,
        data: { client },
        socket: {
          open(sock) {
            if (state.closed || state.dead || stopped) {
              sock.end();
              return;
            }
            state.upstream = sock;
            upstreams.add(sock);
            for (const chunk of state.pendingUpstream.splice(0)) sock.write(chunk);
          },
          data(sock, chunk) {
            const target = sock.data.client;
            if (target.data.closed || target.data.dead || stopped) return;
            target.write(chunk);
          },
          close(sock) {
            upstreams.delete(sock);
            if (!state.closed && !state.dead) client.end();
          },
          error(sock) {
            upstreams.delete(sock);
            if (!state.closed && !state.dead) client.end();
          },
        },
      });
      if (state.closed || state.dead || stopped) upstream.end();
    } catch {
      if (!state.closed && !state.dead) client.end();
    }
  };

  const proxy: TCPSocketListener<ProxyClientState> = Bun.listen<ProxyClientState>({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
      open(sock) {
        accepted += 1;
        const state: ProxyClientState = {
          dead: false,
          closed: false,
          upstream: null,
          pendingUpstream: [],
        };
        sock.data = state;
        open.add(sock);
        void connectUpstream(sock, state);
      },
      data(sock, data) {
        const state = sock.data;
        // Half-open: the kernel ACKs the bytes (socket stays "alive") but the
        // proxy drops them silently without FIN/RST.
        if (state.dead || state.closed || stopped) return;
        const copy = new Uint8Array(data);
        if (state.upstream) state.upstream.write(copy);
        else state.pendingUpstream.push(copy);
      },
      close(sock) {
        const state = sock.data;
        state.closed = true;
        state.pendingUpstream.length = 0;
        open.delete(sock);
        if (state.upstream) {
          upstreams.delete(state.upstream);
          state.upstream.end();
          state.upstream = null;
        }
      },
      error(sock) {
        const state = sock.data;
        state.closed = true;
        state.pendingUpstream.length = 0;
        open.delete(sock);
        if (state.upstream) {
          upstreams.delete(state.upstream);
          state.upstream.end();
          state.upstream = null;
        }
      },
    },
  });

  const stop = (): void => {
    if (stopped) return;
    stopped = true;
    for (const sock of [...open]) {
      sock.data.closed = true;
      try {
        sock.terminate();
      } catch {
        // Already closed.
      }
    }
    for (const upstream of [...upstreams]) {
      try {
        upstream.terminate();
      } catch {
        // Already closed.
      }
    }
    open.clear();
    upstreams.clear();
    proxy.stop(true);
    realServer.stop();
    qm.shutdown();
  };

  activeCleanups.push(stop);

  return {
    port: proxy.port,
    qm,
    connectionsAccepted: () => accepted,
    liveConnections: () => [...open].filter((s) => !s.data.dead).length,
    goHalfOpen: () => {
      for (const sock of open) {
        sock.data.dead = true;
        // Close only the upstream leg so the real broker releases any in-flight locks,
        // while keeping the client-facing TCP socket completely silent (no FIN/RST).
        if (sock.data.upstream) {
          upstreams.delete(sock.data.upstream);
          sock.data.upstream.end();
          sock.data.upstream = null;
        }
      }
    },
    stop,
  };
}

afterEach(async () => {
  while (activeCleanups.length) {
    try {
      activeCleanups.pop()?.();
    } catch {
      /* already stopped */
    }
  }
  await Bun.sleep(150);
});

/** Poll `fn` until it returns true or the deadline elapses. */
async function waitFor(
  fn: () => boolean | Promise<boolean>,
  timeoutMs: number,
  intervalMs = 50
): Promise<boolean> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await fn()) return true;
    await Bun.sleep(intervalMs);
  }
  return false;
}

const FAST = {
  pingInterval: 120,
  commandTimeout: 150,
  maxPingFailures: 2,
  reconnectDelay: 50,
  maxReconnectDelay: 200,
  connectTimeout: 1000,
  autoReconnect: true,
} as const;

describe('Issue #94: half-open TCP connection recovery', () => {
  it('TcpClient concludes a half-open socket is dead and attempts reconnect', async () => {
    const broker = startRealBrokerWithHalfOpenProxy();
    const client = new TcpClient({ host: '127.0.0.1', port: broker.port, ...FAST });

    let reconnecting = false;
    let unhealthy = false;
    client.on('reconnecting', () => {
      reconnecting = true;
    });
    client.on('health', (d) => {
      if (d.type === 'unhealthy') unhealthy = true;
    });

    await client.connect();
    const pong = await client.send({ cmd: 'Ping' });
    expect((pong.data as { pong?: boolean }).pong).toBe(true);
    expect(broker.connectionsAccepted()).toBe(1);

    broker.goHalfOpen();

    const concluded = await waitFor(() => unhealthy && reconnecting, 4000, 50);

    client.close();

    expect(unhealthy).toBe(true);
    expect(reconnecting).toBe(true);
    expect(concluded).toBe(true);
  }, 10000);

  it('TcpClient fully recovers: a command issued after half-open eventually succeeds', async () => {
    const broker = startRealBrokerWithHalfOpenProxy();
    const client = new TcpClient({ host: '127.0.0.1', port: broker.port, ...FAST });

    await client.connect();
    await client.send({ cmd: 'Ping' });
    expect(broker.connectionsAccepted()).toBe(1);

    broker.goHalfOpen();

    const recovered = await waitFor(
      async () => {
        if (broker.connectionsAccepted() < 2) return false;
        try {
          const r = await client.send({ cmd: 'Ping' });
          return (r.data as { pong?: boolean }).pong === true;
        } catch {
          return false;
        }
      },
      6000,
      100
    );

    client.close();

    expect(broker.connectionsAccepted()).toBeGreaterThanOrEqual(2);
    expect(recovered).toBe(true);
  }, 12000);

  it('recovers from a half-open socket via command timeouts ALONE (health-ping disabled)', async () => {
    const broker = startRealBrokerWithHalfOpenProxy();
    const client = new TcpClient({
      host: '127.0.0.1',
      port: broker.port,
      ...FAST,
      pingInterval: 0,
    });

    await client.connect();
    await client.send({ cmd: 'Ping' });
    expect(broker.connectionsAccepted()).toBe(1);

    broker.goHalfOpen();

    const recovered = await waitFor(
      async () => {
        try {
          const r = await client.send({ cmd: 'Ping' });
          return (r.data as { pong?: boolean }).pong === true && broker.connectionsAccepted() >= 2;
        } catch {
          return false;
        }
      },
      6000,
      60
    );

    client.close();

    expect(broker.connectionsAccepted()).toBeGreaterThanOrEqual(2);
    expect(recovered).toBe(true);
  }, 12000);

  it('Worker resumes job throughput after its connection goes half-open', async () => {
    const broker = startRealBrokerWithHalfOpenProxy();
    await broker.qm.pushBatch(
      'q-issue-94',
      Array.from({ length: 120 }, (_, i) => ({ data: { name: 'task', i } }))
    );

    let processed = 0;
    const worker = new Worker(
      'q-issue-94',
      async () => {
        await Bun.sleep(15);
        processed += 1;
        return { ok: true };
      },
      {
        embedded: false,
        concurrency: 2,
        connection: {
          host: '127.0.0.1',
          port: broker.port,
          pingInterval: 120,
          commandTimeout: 150,
        },
      }
    );
    worker.on('error', () => undefined);

    const warmed = await waitFor(() => processed > 3, 4000, 50);
    expect(warmed).toBe(true);

    broker.goHalfOpen();
    const atHole = processed;

    // Seed additional jobs to guarantee work remains available after recovery.
    await broker.qm.pushBatch(
      'q-issue-94',
      Array.from({ length: 40 }, (_, i) => ({ data: { name: 'post-hole', i } }))
    );

    const resumed = await waitFor(() => processed > atHole + 5, 10000, 100);

    await worker.close(true);

    expect(resumed).toBe(true);
    expect(processed).toBeGreaterThan(atHole + 5);
  }, 15000);
});
