import { expect, test } from 'bun:test';
import type { Socket } from 'bun';
import { QueueManager } from '../src/application/queueManager';
import { TcpClient } from '../src/client/tcp';
import { createTcpServer } from '../src/infrastructure/server/tcp';

interface RelayState {
  upstream: Socket<{ client: Socket<RelayState> }> | null;
  pending: Uint8Array[];
  closed: boolean;
}

test('TcpClient.close fully closes a connection even when the peer allows half-open sockets', async () => {
  const qm = new QueueManager();
  const realServer = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const upstreams = new Set<Socket<{ client: Socket<RelayState> }>>();

  let resolveClosed: () => void = () => undefined;
  const closed = new Promise<void>((resolve) => {
    resolveClosed = resolve;
  });

  // Transparent allowHalfOpen loopback proxy in front of the REAL createTcpServer.
  // Never calls client.end() itself so `closed` resolves ONLY when the client performs
  // a full close rather than lingering half-open.
  const proxy = Bun.listen<RelayState>({
    hostname: '127.0.0.1',
    port: 0,
    allowHalfOpen: true,
    socket: {
      open(socket) {
        const state: RelayState = { upstream: null, pending: [], closed: false };
        socket.data = state;
        void Bun.connect<{ client: Socket<RelayState> }>({
          hostname: '127.0.0.1',
          port: realServer.server.port,
          data: { client: socket },
          socket: {
            open(upstream) {
              if (state.closed) {
                upstream.end();
                return;
              }
              state.upstream = upstream;
              upstreams.add(upstream);
              for (const chunk of state.pending.splice(0)) upstream.write(chunk);
            },
            data(upstream, chunk) {
              const client = upstream.data.client;
              if (!client.data.closed) client.write(chunk);
            },
            close(upstream) {
              upstreams.delete(upstream);
            },
            error(upstream) {
              upstreams.delete(upstream);
            },
          },
        }).catch(() => undefined);
      },
      data(socket, chunk) {
        const state = socket.data;
        if (state.closed) return;
        const copy = new Uint8Array(chunk);
        if (state.upstream) state.upstream.write(copy);
        else state.pending.push(copy);
      },
      close(socket) {
        socket.data.closed = true;
        socket.data.upstream?.end();
        resolveClosed();
      },
      error() {
        // The assertion is driven by peer close.
      },
    },
  });

  const client = new TcpClient({
    host: '127.0.0.1',
    port: proxy.port,
    autoReconnect: false,
    pingInterval: 0,
  });

  try {
    const reply = await client.send({ cmd: 'Ping' });
    expect(reply.ok).toBe(true);
    client.close();
    const peerObservedFullClose = await Promise.race([
      closed.then(() => true),
      Bun.sleep(250).then(() => false),
    ]);
    expect(peerObservedFullClose).toBe(true);
  } finally {
    client.close();
    for (const upstream of upstreams) upstream.terminate();
    proxy.stop(true);
    realServer.stop();
    qm.shutdown();
  }
}, 3_000);
