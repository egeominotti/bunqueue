/**
 * Real-broker TCP client test helpers (`test/repro-tcp-client-*.test.ts`):
 *
 * - `startBroker()`: runs a REAL `QueueManager` + REAL `createTcpServer` behind a
 *   transparent TCP/TLS loopback fault proxy that counts every command by `cmd` and
 *   every connection, delays `Auth` by `authDelayMs` (or holds it with `holdAuth`),
 *   delays non-Auth commands by `commandDelayMs`, forwards every frame verbatim to
 *   the real broker (zero synthesized replies), serves TLS when `tls` is given, and
 *   drops every open proxy socket via `kick()` (terminate: no half-close);
 * - `startSilentServer()`: accepts and never writes (Category C blackhole socket),
 *   so a TLS handshake against it never completes and only `connectTimeout` ends it;
 * - `closedPort()`: a port nothing listens on (connections are refused at once);
 * - `recordNativeTimers()`: wraps the runtime's setTimeout/setInterval and lists every
 *   delay the runtime would rewrite to about 1 ms (NaN, negative, above 2^31 - 1);
 * - `waitUntil()`: polls a condition with a deadline.
 *
 * Everything opened here is closed, and the native timers restored, by `cleanup()`:
 * call it from afterEach so a failing test cannot leak into the next one.
 */

import type { Socket, TCPSocketListener } from 'bun';
import { QueueManager } from '../src/application/queueManager';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { decodeMessagePack as unpack } from '../src/shared/msgpack';

/** 30 days: above the 2^31 - 1 ms (about 24.8 days) one native timer accepts. */
export const THIRTY_DAYS = 30 * 86_400_000;
const NATIVE_LIMIT = 2_147_483_647;

interface Closable {
  close(): void;
}

const servers: Array<TCPSocketListener<any>> = [];
const closables: Closable[] = [];
const brokerCleanups: Array<() => void> = [];
const realTimers = {
  setTimeout: globalThis.setTimeout,
  clearTimeout: globalThis.clearTimeout,
  setInterval: globalThis.setInterval,
};

/** Close every tracked client, stop every server/broker and restore the native timers. */
export function cleanup(): void {
  globalThis.setTimeout = realTimers.setTimeout;
  globalThis.setInterval = realTimers.setInterval;
  for (const closable of closables.splice(0)) {
    try {
      closable.close();
    } catch {
      // Already closed.
    }
  }
  for (const stopBroker of brokerCleanups.splice(0).reverse()) {
    try {
      stopBroker();
    } catch {
      // Already stopped.
    }
  }
  for (const server of servers.splice(0)) server.stop(true);
}

/** Close `closable` in `cleanup()`. */
export function track<T extends Closable>(closable: T): T {
  closables.push(closable);
  return closable;
}

/** Stop `server` in `cleanup()`. */
export function trackServer<T extends TCPSocketListener<any>>(server: T): T {
  servers.push(server);
  return server;
}

/** Connections a test server accepted, and those still open. */
export interface Connections {
  accepted(): number;
  open(): number;
}

export interface Broker extends Connections {
  port: number;
  /** How many commands named `cmd` arrived so far. */
  count(cmd: string): number;
  /** Drop every open connection from the server side. */
  kick(): void;
}

export interface BrokerOptions {
  authDelayMs?: number;
  /** Never answer Auth. */
  holdAuth?: boolean;
  /** Auth tokens accepted by the real TCP server. */
  authTokens?: string[];
  /** Delay non-Auth commands on the proxy wire before forwarding to the real broker. */
  commandDelayMs?: number;
  tls?: { cert: string; key: string };
}

interface ProxyClientState {
  parser: FrameParser;
  upstream: Socket<ProxyUpstreamState> | null;
  pendingUpstream: Uint8Array[];
  pendingClient: Uint8Array[];
  timers: Set<ReturnType<typeof setTimeout>>;
  closed: boolean;
}

interface ProxyUpstreamState {
  client: Socket<ProxyClientState | undefined>;
}

function flushQueue<T>(sock: Socket<T>, queue: Uint8Array[]): void {
  while (queue.length > 0) {
    const head = queue[0];
    const written = sock.write(head);
    if (written <= 0) return;
    if (written < head.byteLength) {
      queue[0] = head.subarray(written);
      return;
    }
    queue.shift();
  }
}

function writeQueued<T>(sock: Socket<T>, queue: Uint8Array[], data: Uint8Array): void {
  if (queue.length === 0) {
    const written = sock.write(data);
    if (written >= data.byteLength) return;
    queue.push(written > 0 ? data.subarray(written) : new Uint8Array(data));
    return;
  }
  queue.push(new Uint8Array(data));
  flushQueue(sock, queue);
}

export function startBroker(options: BrokerOptions = {}): Broker {
  const authTokens =
    options.authTokens ??
    (options.authDelayMs !== undefined || options.holdAuth ? ['secret'] : undefined);
  const qm = new QueueManager();
  const realServer = createTcpServer(qm, {
    hostname: '127.0.0.1',
    port: 0,
    ...(authTokens ? { authTokens } : {}),
  });

  const counts = new Map<string, number>();
  const clientSockets = new Set<Socket<ProxyClientState | undefined>>();
  const upstreamSockets = new Set<Socket<ProxyUpstreamState>>();
  let accepted = 0;
  let stopped = false;

  const clearTimers = (state: ProxyClientState): void => {
    for (const timer of state.timers) realTimers.clearTimeout(timer);
    state.timers.clear();
  };

  const cleanupClient = (socket: Socket<ProxyClientState | undefined>): void => {
    const state = socket.data;
    clientSockets.delete(socket);
    if (!state) return;
    state.closed = true;
    clearTimers(state);
    state.pendingClient.length = 0;
    state.pendingUpstream.length = 0;
    if (state.upstream) {
      upstreamSockets.delete(state.upstream);
      try {
        state.upstream.end();
      } catch {
        // Already closed.
      }
      state.upstream = null;
    }
  };

  const sendToUpstream = (state: ProxyClientState, frame: Uint8Array): void => {
    if (state.upstream) {
      writeQueued(state.upstream, state.pendingUpstream, frame);
    } else {
      state.pendingUpstream.push(frame);
    }
  };

  const connectUpstream = async (
    client: Socket<ProxyClientState | undefined>,
    state: ProxyClientState
  ): Promise<void> => {
    try {
      const upstream = await Bun.connect<ProxyUpstreamState>({
        hostname: '127.0.0.1',
        port: realServer.server.port,
        data: { client },
        socket: {
          open(sock) {
            if (state.closed || stopped) {
              sock.end();
              return;
            }
            state.upstream = sock;
            upstreamSockets.add(sock);
            flushQueue(sock, state.pendingUpstream);
          },
          data(sock, chunk) {
            const target = sock.data.client;
            const targetState = target.data;
            if (!targetState || targetState.closed || stopped) return;
            writeQueued(target, targetState.pendingClient, new Uint8Array(chunk));
          },
          drain(sock) {
            if (!state.closed) flushQueue(sock, state.pendingUpstream);
          },
          close(sock) {
            upstreamSockets.delete(sock);
            if (!state.closed) {
              try {
                client.end();
              } catch {
                // Already closed.
              }
            }
          },
          error(sock) {
            upstreamSockets.delete(sock);
            if (!state.closed) {
              try {
                client.end();
              } catch {
                // Already closed.
              }
            }
          },
        },
      });
      if (state.closed || stopped) upstream.end();
    } catch {
      if (!state.closed) {
        try {
          client.end();
        } catch {
          // Already closed.
        }
      }
    }
  };

  const ensureState = (socket: Socket<ProxyClientState | undefined>): ProxyClientState => {
    if (socket.data) return socket.data;
    accepted++;
    const state: ProxyClientState = {
      parser: new FrameParser(),
      upstream: null,
      pendingUpstream: [],
      pendingClient: [],
      timers: new Set(),
      closed: false,
    };
    socket.data = state;
    clientSockets.add(socket);
    void connectUpstream(socket, state);
    return state;
  };

  const proxy = Bun.listen<ProxyClientState | undefined>({
    hostname: '127.0.0.1',
    port: 0,
    ...(options.tls && { tls: options.tls }),
    socket: {
      open(socket) {
        ensureState(socket);
      },
      drain(socket) {
        const state = socket.data;
        if (state && !state.closed) flushQueue(socket, state.pendingClient);
      },
      close(socket) {
        cleanupClient(socket);
      },
      error(socket) {
        cleanupClient(socket);
      },
      data(socket: Socket<ProxyClientState | undefined>, chunk) {
        // Under TLS, Bun can deliver data before open.
        const state = ensureState(socket);
        if (state.closed || stopped) return;
        for (const frame of state.parser.addData(chunk)) {
          const command = unpack(frame) as { cmd?: string };
          const cmd = typeof command?.cmd === 'string' ? command.cmd : '';
          counts.set(cmd, (counts.get(cmd) ?? 0) + 1);
          if (cmd === 'Auth' && options.holdAuth) continue;
          const rawFrame = FrameParser.frame(frame);
          const delay = cmd === 'Auth' ? (options.authDelayMs ?? 0) : (options.commandDelayMs ?? 0);
          if (delay > 0) {
            const timer = realTimers.setTimeout(() => {
              state.timers.delete(timer);
              if (!state.closed && !stopped) sendToUpstream(state, rawFrame);
            }, delay);
            state.timers.add(timer);
          } else {
            sendToUpstream(state, rawFrame);
          }
        }
      },
    },
  });

  brokerCleanups.push(() => {
    stopped = true;
    for (const socket of [...clientSockets]) {
      const state = socket.data;
      if (state) {
        state.closed = true;
        clearTimers(state);
      }
      try {
        socket.terminate();
      } catch {
        // Already closed.
      }
    }
    for (const upstream of [...upstreamSockets]) {
      try {
        upstream.terminate();
      } catch {
        // Already closed.
      }
    }
    clientSockets.clear();
    upstreamSockets.clear();
    proxy.stop(true);
    realServer.stop();
    qm.shutdown();
  });

  return {
    port: proxy.port,
    count: (cmd) => counts.get(cmd) ?? 0,
    accepted: () => accepted,
    open: () => clientSockets.size,
    kick: () => {
      for (const socket of [...clientSockets]) {
        const state = socket.data;
        if (state) {
          state.closed = true;
          clearTimers(state);
          if (state.upstream) {
            upstreamSockets.delete(state.upstream);
            try {
              state.upstream.terminate();
            } catch {
              // Already closed.
            }
            state.upstream = null;
          }
        }
        clientSockets.delete(socket);
        try {
          socket.terminate();
        } catch {
          // Already closed.
        }
      }
    },
  };
}

export interface SilentServer extends Connections {
  port: number;
}

export function startSilentServer(): SilentServer {
  let accepted = 0;
  let open = 0;
  const server = Bun.listen({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
      open() {
        accepted++;
        open++;
      },
      close() {
        open--;
      },
      data() {},
    },
  });
  trackServer(server);
  return { port: server.port, accepted: () => accepted, open: () => open };
}

export function closedPort(): number {
  const server = Bun.listen({ hostname: '127.0.0.1', port: 0, socket: { data() {} } });
  const port = server.port;
  server.stop(true);
  return port;
}

/** Record the delays handed to the native setTimeout/setInterval until `cleanup()`. */
export function recordNativeTimers(): { invalid: unknown[]; delays: number[] } {
  const record = { invalid: [] as unknown[], delays: [] as number[] };
  const wrap = <F extends (fn: () => void, ms?: number) => unknown>(real: F): F =>
    ((fn: () => void, ms?: number) => {
      record.delays.push(ms as number);
      if (typeof ms !== 'number' || !(ms >= 0 && ms <= NATIVE_LIMIT)) record.invalid.push(ms);
      return real(fn, ms);
    }) as F;
  globalThis.setTimeout = wrap(realTimers.setTimeout) as typeof setTimeout;
  globalThis.setInterval = wrap(realTimers.setInterval) as typeof setInterval;
  return record;
}

/** Poll `condition` every 5 ms; false when `ms` elapse first. */
export async function waitUntil(condition: () => boolean, ms: number): Promise<boolean> {
  const deadline = performance.now() + ms;
  while (!condition()) {
    if (performance.now() > deadline) return false;
    await Bun.sleep(5);
  }
  return true;
}
