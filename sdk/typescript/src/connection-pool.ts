/**
 * A health-aware pool of TCP connections for producer-side throughput.
 *
 * Each `call()` prefers connected, least-in-flight members over backed-off or
 * closed ones, breaking ties in round-robin order. Use it for {@link Queue} /
 * {@link FlowProducer}; NOT for a Worker, whose pull→ack flow is bound to a
 * single connection's lock ownership and reconnect/registration lifecycle.
 *
 * Satisfies {@link ConnectionLike}, so it is a drop-in for a single Connection.
 * Lifecycle events from every member connection are re-emitted safely here.
 */

import { EventEmitter } from 'node:events';
import { Connection } from './connection.js';
import type { Command, ConnectionLike, ConnectionOptions, Response } from './connection-types.js';
import { LIFECYCLE_EVENTS } from './observability.js';
import { resolveConnectionOptions, resolvePoolSize } from './validation.js';

type ForwardBinding = {
  conn: Connection;
  listeners: Array<{ event: string; handler: (payload: unknown) => void }>;
};

export class ConnectionPool extends EventEmitter implements ConnectionLike {
  private readonly connections: Connection[];
  private readonly bindings: ForwardBinding[] = [];
  private cursor = 0;

  /**
   * `size`: a whole number up to 65535; below 1 means one connection. The member
   * options are validated once, naming this pool, before any connection exists.
   */
  constructor(size: number, options: ConnectionOptions = {}) {
    super();
    const n = resolvePoolSize('ConnectionPool: size', size);
    resolveConnectionOptions('ConnectionPool', options);
    this.connections = Array.from({ length: n }, () => {
      const conn = new Connection(options);
      const listeners: ForwardBinding['listeners'] = [];
      for (const event of LIFECYCLE_EVENTS) {
        const handler = (payload: unknown) => this.emitIsolated(event, payload);
        conn.on(event, handler);
        listeners.push({ event, handler });
      }
      this.bindings.push({ conn, listeners });
      return conn;
    });
  }

  /** Emit to every registered listener while isolating individual throws. */
  private emitIsolated(event: string, payload: unknown): void {
    for (const listener of this.listeners(event)) {
      try {
        listener.call(this, payload);
      } catch {
        /* isolate throwing pool listener from transport and sibling listeners */
      }
    }
  }

  /** How many connections back this pool. */
  get size(): number {
    return this.connections.length;
  }

  /**
   * Health-aware selection:
   * 1. Connected, non-closed member with lowest `inFlightCount` (round-robin tie-break)
   * 2. Connectable (non-closed, non-backed-off) member with lowest `inFlightCount`
   * 3. Fallback round-robin member.
   */
  private next(): Connection {
    const n = this.connections.length;
    let bestIdx = -1;
    let bestTier = 3;
    let bestLoad = Number.POSITIVE_INFINITY;

    for (let step = 0; step < n; step++) {
      const idx = (this.cursor + step) % n;
      const conn = this.connections[idx];
      let tier: number;
      if (conn.isConnected && !conn.isClosed) tier = 0;
      else if (!conn.isClosed && !conn.isBackedOff) tier = 1;
      else if (!conn.isClosed) tier = 2;
      else tier = 3;

      const load = conn.inFlightCount;
      if (tier < bestTier || (tier === bestTier && load < bestLoad)) {
        bestTier = tier;
        bestLoad = load;
        bestIdx = idx;
        if (tier === 0 && load === 0) break;
      }
    }

    const chosen = bestIdx >= 0 ? bestIdx : this.cursor;
    this.cursor = (chosen + 1) % n;
    return this.connections[chosen];
  }

  call<R = Response>(command: Command, timeoutMs?: number): Promise<R> {
    return this.next().call<R>(command, timeoutMs);
  }

  /** Probe members starting from healthy ones; true as soon as any member responds. */
  async ping(): Promise<boolean> {
    const ordered = [...this.connections].sort((a, b) => {
      const score = (c: Connection) =>
        c.isConnected && !c.isClosed ? 0 : !c.isClosed && !c.isBackedOff ? 1 : !c.isClosed ? 2 : 3;
      return score(a) - score(b);
    });
    for (const conn of ordered) {
      if (conn.isClosed) continue;
      if (await conn.ping()) return true;
    }
    return false;
  }

  /** Open every member connection; on partial failure clean up already-opened sockets. */
  async connect(): Promise<void> {
    const results = await Promise.allSettled(this.connections.map((conn) => conn.connect()));
    const failed = results.find((r): r is PromiseRejectedResult => r.status === 'rejected');
    if (failed) {
      for (const conn of this.connections) conn.disconnect();
      throw failed.reason;
    }
  }

  /** Create an independent sibling connection using the pool's target, auth, and TLS settings. */
  clone(): Connection {
    return this.connections[0].clone();
  }

  close(): void {
    for (const conn of this.connections) conn.close();
    for (const { conn, listeners } of this.bindings) {
      for (const { event, handler } of listeners) conn.off(event, handler);
    }
  }

  /** True while at least one member connection is up. */
  get isConnected(): boolean {
    return this.connections.some((conn) => conn.isConnected);
  }

  /** Representative generation (first connection); pools are producer-side. */
  get generation(): number {
    return this.connections[0].generation;
  }
}
