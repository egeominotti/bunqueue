/**
 * Transparent loopback TCP fault-injection proxy in front of a REAL bunqueue TCP server.
 * Normal traffic flows verbatim to the real broker with drain-safe write queues; targeted
 * commands can be held, delayed, dropped, or answered with a wire-level fault (e.g.
 * SATURATED, malformed reply) without ever replacing the broker with a fake implementation.
 */
import type { Socket, TCPSocketListener } from 'bun';
import { decodeMessagePack as unpack, encodeMessagePack as pack } from '../../src/shared/msgpack';
import { FrameParser } from '../../src/infrastructure/server/protocol';

export interface ProxiedCommand {
  readonly cmd: string;
  readonly payload: Record<string, unknown>;
}

export type ProxyAction =
  | 'forward'
  | 'hold'
  | 'drop'
  | { readonly reply: Record<string, unknown> }
  | { readonly rawBytes: Uint8Array }
  | { readonly delayMs: number };

export interface RealTcpFaultProxyOptions {
  /** Port of the REAL createTcpServer() instance on 127.0.0.1. */
  readonly upstreamPort: number;
  /** Optional wire interceptor for client->broker frames. Defaults to 'forward'. */
  onRequest?: (cmd: string, payload: Record<string, unknown>, rawFrame: Uint8Array) => ProxyAction;
  /** Optional wire interceptor for broker->client frames. Defaults to 'forward'. */
  onResponse?: (payload: Record<string, unknown>, rawFrame: Uint8Array) => ProxyAction;
}

interface ClientState {
  parser: FrameParser;
  upstream: Socket<UpstreamState> | null;
  pendingUpstream: Uint8Array[];
  pendingClient: Uint8Array[];
  timers: Set<ReturnType<typeof setTimeout>>;
  closed: boolean;
}

interface UpstreamState {
  parser: FrameParser;
  client: Socket<ClientState>;
}

export function frameMessagePack(payload: Record<string, unknown>): Uint8Array {
  const body = pack(payload);
  const frame = new Uint8Array(4 + body.byteLength);
  new DataView(frame.buffer).setUint32(0, body.byteLength, false);
  frame.set(body, 4);
  return frame;
}

export function wrapRawFrame(body: Uint8Array): Uint8Array {
  const frame = new Uint8Array(4 + body.byteLength);
  new DataView(frame.buffer).setUint32(0, body.byteLength, false);
  frame.set(body, 4);
  return frame;
}

function flushSocketQueue<T>(sock: Socket<T>, queue: Uint8Array[]): void {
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

function writeBuffered<T>(sock: Socket<T>, queue: Uint8Array[], data: Uint8Array): void {
  if (queue.length === 0) {
    const written = sock.write(data);
    if (written >= data.byteLength) return;
    queue.push(written > 0 ? data.subarray(written) : new Uint8Array(data));
    return;
  }
  queue.push(new Uint8Array(data));
  flushSocketQueue(sock, queue);
}

export class RealTcpFaultProxy {
  readonly port: number;
  readonly commands: ProxiedCommand[] = [];
  private readonly server: TCPSocketListener<ClientState>;
  private readonly clients = new Set<Socket<ClientState>>();
  private readonly upstreams = new Set<Socket<UpstreamState>>();
  private stopped = false;

  constructor(private readonly options: RealTcpFaultProxyOptions) {
    this.server = Bun.listen<ClientState>({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        open: (client) => {
          const state: ClientState = {
            parser: new FrameParser(),
            upstream: null,
            pendingUpstream: [],
            pendingClient: [],
            timers: new Set(),
            closed: false,
          };
          client.data = state;
          this.clients.add(client);
          void this.connectUpstream(client, state);
        },
        data: (client, chunk) => {
          this.handleClientData(client, chunk);
        },
        drain: (client) => {
          if (!client.data.closed) flushSocketQueue(client, client.data.pendingClient);
        },
        close: (client) => {
          this.cleanupClient(client);
        },
        error: (client) => {
          this.cleanupClient(client);
        },
      },
    });
    this.port = this.server.port;
  }

  private async connectUpstream(client: Socket<ClientState>, state: ClientState): Promise<void> {
    try {
      const upstream = await Bun.connect<UpstreamState>({
        hostname: '127.0.0.1',
        port: this.options.upstreamPort,
        data: { parser: new FrameParser(), client },
        socket: {
          open: (sock) => {
            if (state.closed || this.stopped) {
              sock.end();
              return;
            }
            state.upstream = sock;
            this.upstreams.add(sock);
            flushSocketQueue(sock, state.pendingUpstream);
          },
          data: (sock, chunk) => {
            this.handleUpstreamData(sock, chunk);
          },
          drain: (sock) => {
            if (!state.closed) flushSocketQueue(sock, state.pendingUpstream);
          },
          close: (sock) => {
            this.upstreams.delete(sock);
            if (!state.closed) client.end();
          },
          error: (sock) => {
            this.upstreams.delete(sock);
            if (!state.closed) client.end();
          },
        },
      });
      if (state.closed || this.stopped) upstream.end();
    } catch {
      if (!state.closed) client.end();
    }
  }

  private scheduleTimer(state: ClientState, delayMs: number, fn: () => void): void {
    const timer = setTimeout(() => {
      state.timers.delete(timer);
      if (!state.closed && !this.stopped) fn();
    }, delayMs);
    timer.unref?.();
    state.timers.add(timer);
  }

  private handleClientData(client: Socket<ClientState>, chunk: Buffer | Uint8Array): void {
    const state = client.data;
    if (state.closed || this.stopped) return;
    let frames: Uint8Array[];
    try {
      frames = state.parser.addData(chunk);
    } catch {
      this.cleanupClient(client);
      client.end();
      return;
    }
    for (const body of frames) {
      const rawFrame = wrapRawFrame(body);
      let decoded: unknown;
      try {
        decoded = unpack(body);
      } catch {
        this.sendToUpstream(state, rawFrame);
        continue;
      }
      const payload =
        decoded && typeof decoded === 'object' ? (decoded as Record<string, unknown>) : {};
      const cmd = typeof payload.cmd === 'string' ? payload.cmd : '';
      this.commands.push({ cmd, payload });
      const action = this.options.onRequest?.(cmd, payload, rawFrame) ?? 'forward';
      this.applyClientAction(client, state, payload, rawFrame, action);
      if (state.closed) return;
    }
  }

  private applyClientAction(
    client: Socket<ClientState>,
    state: ClientState,
    payload: Record<string, unknown>,
    rawFrame: Uint8Array,
    action: ProxyAction
  ): void {
    if (action === 'hold') return;
    if (action === 'drop') {
      this.cleanupClient(client);
      client.end();
      return;
    }
    if (action === 'forward') {
      this.sendToUpstream(state, rawFrame);
      return;
    }
    if ('reply' in action) {
      const reply: Record<string, unknown> = { ...action.reply };
      if (payload.reqId !== undefined && reply.reqId === undefined) {
        reply.reqId = payload.reqId;
      }
      writeBuffered(client, state.pendingClient, frameMessagePack(reply));
      return;
    }
    if ('rawBytes' in action) {
      writeBuffered(client, state.pendingClient, action.rawBytes);
      return;
    }
    if ('delayMs' in action) {
      this.scheduleTimer(state, action.delayMs, () => {
        this.sendToUpstream(state, rawFrame);
      });
    }
  }

  private handleUpstreamData(sock: Socket<UpstreamState>, chunk: Buffer | Uint8Array): void {
    const { parser, client } = sock.data;
    const state = client.data;
    if (state.closed || this.stopped) return;
    if (!this.options.onResponse) {
      writeBuffered(client, state.pendingClient, chunk);
      return;
    }
    let frames: Uint8Array[];
    try {
      frames = parser.addData(chunk);
    } catch {
      this.cleanupClient(client);
      client.end();
      return;
    }
    for (const body of frames) {
      const rawFrame = wrapRawFrame(body);
      let decoded: unknown;
      try {
        decoded = unpack(body);
      } catch {
        writeBuffered(client, state.pendingClient, rawFrame);
        continue;
      }
      const payload =
        decoded && typeof decoded === 'object' ? (decoded as Record<string, unknown>) : {};
      const action = this.options.onResponse(payload, rawFrame);
      if (action === 'hold') continue;
      if (action === 'drop') {
        this.cleanupClient(client);
        client.end();
        return;
      }
      if (action === 'forward') {
        writeBuffered(client, state.pendingClient, rawFrame);
      } else if ('reply' in action) {
        writeBuffered(client, state.pendingClient, frameMessagePack(action.reply));
      } else if ('rawBytes' in action) {
        writeBuffered(client, state.pendingClient, action.rawBytes);
      } else if ('delayMs' in action) {
        this.scheduleTimer(state, action.delayMs, () => {
          writeBuffered(client, state.pendingClient, rawFrame);
        });
      }
    }
  }

  private sendToUpstream(state: ClientState, frame: Uint8Array): void {
    if (state.upstream) {
      writeBuffered(state.upstream, state.pendingUpstream, frame);
    } else {
      state.pendingUpstream.push(frame);
    }
  }

  private cleanupClient(client: Socket<ClientState>): void {
    const state = client.data;
    state.closed = true;
    for (const timer of state.timers) clearTimeout(timer);
    state.timers.clear();
    state.pendingClient.length = 0;
    state.pendingUpstream.length = 0;
    this.clients.delete(client);
    if (state.upstream) {
      this.upstreams.delete(state.upstream);
      state.upstream.end();
      state.upstream = null;
    }
  }

  stop(): void {
    this.stopped = true;
    for (const client of [...this.clients]) {
      client.data.closed = true;
      for (const timer of client.data.timers) clearTimeout(timer);
      client.data.timers.clear();
      client.end();
    }
    for (const upstream of [...this.upstreams]) {
      upstream.end();
    }
    this.clients.clear();
    this.upstreams.clear();
    this.server.stop(true);
  }
}
