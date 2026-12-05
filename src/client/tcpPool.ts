/**
 * TCP Connection Pool
 * Manages multiple TCP connections for parallel operations
 */

import type { HelloResponse } from '../domain/types/response';
import { TcpClient, type ConnectionOptions } from './tcpClient';
import { LongPollRouter, type LongPollLease } from './tcp/longPollRouter';
import { assertPoolOptions, resolveConnectionOptions, resolvePoolSize } from './tcp/options';

export type { HelloResponse };
import { getPoolKey } from './tcp/poolKey';
import type { PoolHealth, SendOptions } from './tcp/types';

export type { PoolHealth } from './tcp/types';

export interface PoolOptions extends Partial<ConnectionOptions> {
  /** Number of connections in pool (default: 4) */
  poolSize?: number;
}

/** Resolved pool options */
type ResolvedPoolOptions = Required<PoolOptions>;

/**
 * Connection pool for parallel TCP operations
 * Load-aware distribution - prefers connected clients with capacity
 */
export class TcpConnectionPool {
  private readonly clients: TcpClient[] = [];
  private readonly options: ResolvedPoolOptions;
  private currentIndex = 0;
  private closed = false;
  private warmed = false;
  private warmCooldownUntil = 0;
  private refCount = 0; // Reference counting for shared pools
  private poolKey: string | null = null; // Track key for cleanup from sharedPools
  private readonly longPolls = new LongPollRouter();

  constructor(options: PoolOptions = {}) {
    // Throws before anything is built: a TypeError or RangeError naming the option.
    assertPoolOptions('TcpConnectionPool', options);
    // Every connection option comes from the one defaults table (DEFAULT_CONNECTION), so
    // none can be dropped on its way to the clients (#111). poolSize below 1 means one
    // and a fraction rounds up, as 2.9.10 built `i < poolSize` connections.
    const connection = resolveConnectionOptions('TcpConnectionPool', options);
    this.options = { ...connection, poolSize: resolvePoolSize(options) };

    // Create pool of connections
    for (let i = 0; i < this.options.poolSize; i++) {
      const client = new TcpClient(connection);
      // Socket-level errors (e.g. TLS handshake failures, protocol garbage) are
      // emitted as 'error' events; without a listener EventEmitter would throw
      // and crash the process. Commands are still settled via the close/timeout
      // paths, so observing the error here is enough.
      client.on('error', () => {});
      this.clients.push(client);
    }
  }

  /** Connect all clients in pool */
  async connect(): Promise<void> {
    if (this.closed) throw new Error('Connection pool is closed');
    this.warmed = true;
    try {
      await Promise.all(this.clients.map((c) => c.connect()));
    } catch (err) {
      if (!this.closed) {
        this.warmed = false;
        this.warmCooldownUntil = Date.now() + 5_000;
      }
      throw err;
    }
  }

  /** Eagerly open remaining lazy pool slots once the broker is known reachable. */
  private warmPool(): void {
    if (this.closed || this.warmed || Date.now() < this.warmCooldownUntil) return;
    this.warmed = true;
    for (const client of this.clients) {
      if (!client.isConnected() && client.getState() !== 'connecting') {
        void client.connect().catch(() => {
          if (!this.closed) {
            this.warmed = false;
            this.warmCooldownUntil = Date.now() + 5_000;
          }
        });
      }
    }
  }

  /** Get next client with load-aware selection (fewest in-flight, round-robin tie-break). */
  private getNextClient(): TcpClient {
    const len = this.clients.length;
    let best: TcpClient | null = null;
    let bestIdx = -1;
    let bestLoad = Infinity;

    for (let i = 0; i < len; i++) {
      const idx = (this.currentIndex + i) % len;
      const client = this.clients[idx];
      if (!client.isConnected()) continue;
      const load = client.getInFlightCount();
      if (load < bestLoad) {
        best = client;
        bestIdx = idx;
        bestLoad = load;
        if (load === 0) break;
      }
    }

    if (best !== null) {
      this.currentIndex = (bestIdx + 1) % len;
      if (!this.warmed && len > 1) this.warmPool();
      return best;
    }

    // All disconnected: fall back to round-robin (they'll reconnect)
    const client = this.clients[this.currentIndex];
    this.currentIndex = (this.currentIndex + 1) % len;
    return client;
  }

  /** Negotiate protocol version and server capabilities via Hello. */
  hello(): Promise<HelloResponse> {
    if (this.closed) return Promise.reject(new Error('Connection pool is closed'));
    return this.getNextClient().hello();
  }

  /** Send command using next available connection; `options.timeout` overrides `commandTimeout`. */
  send(command: Record<string, unknown>, options?: SendOptions): Promise<Record<string, unknown>> {
    if (this.closed) {
      return Promise.reject(new Error('Connection pool is closed'));
    }
    return this.getNextClient().send(command, options);
  }

  /**
   * Reserve a long-poll slot (for commands the broker holds, as WaitJob) on the
   * connection with the fewest, at most `perConnection` and half of `maxInFlight` per
   * connection; null when every connection is full. See `tcp/longPollRouter.ts`.
   */
  reserveLongPoll(perConnection: number): LongPollLease | null {
    if (this.closed) return null;
    const limit = Math.min(perConnection, Math.floor(this.options.maxInFlight / 2));
    return this.longPolls.reserve(this.clients, limit, (index, command, options) =>
      this.closed
        ? Promise.reject(new Error('Connection pool is closed'))
        : this.clients[index].send(command, options)
    );
  }

  /** Send multiple commands in parallel across pool */
  async sendParallel(
    commands: Array<Record<string, unknown>>
  ): Promise<Array<Record<string, unknown>>> {
    if (this.closed) {
      throw new Error('Connection pool is closed');
    }
    if (!this.warmed && this.clients.length > 1) this.warmPool();
    return Promise.all(commands.map((cmd) => this.getNextClient().send(cmd)));
  }

  /**
   * Invoke `cb` whenever a pooled connection (re)establishes. Returns an unsubscribe callback.
   */
  onReconnect(cb: () => void): () => void {
    for (const client of this.clients) {
      client.on('connected', cb);
    }
    return () => {
      for (const client of this.clients) {
        client.off('connected', cb);
      }
    };
  }

  /** Check if any connection is ready */
  isConnected(): boolean {
    return this.clients.some((c) => c.isConnected());
  }

  /** Get number of connected clients */
  getConnectedCount(): number {
    return this.clients.filter((c) => c.isConnected()).length;
  }

  /** Get pool size */
  getPoolSize(): number {
    return this.clients.length;
  }

  /** Increment reference count (for shared pools) */
  addRef(): void {
    this.refCount++;
  }

  /** Decrement reference count and close if zero */
  release(): void {
    this.refCount--;
    if (this.refCount <= 0) {
      this.close();
    }
  }

  /** Set pool key for shared pool cleanup */
  setPoolKey(key: string): void {
    this.poolKey = key;
  }

  /** Close all connections */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    // Remove from shared pools map if this was a shared pool
    if (this.poolKey) {
      sharedPools.delete(this.poolKey);
      this.poolKey = null;
    }
    for (const client of this.clients) {
      client.close();
    }
    this.clients.length = 0;
  }

  /** Check if pool is closed */
  isClosed(): boolean {
    return this.closed;
  }

  /** Get aggregated health metrics for the pool */
  getHealth(): PoolHealth {
    const clientHealths = this.clients.map((c) => c.getHealth());
    const connectedCount = clientHealths.filter((h) => h.state === 'connected').length;
    const healthyCount = clientHealths.filter((h) => h.healthy).length;

    const totalCommands = clientHealths.reduce((sum, h) => sum + h.totalCommands, 0);
    const totalErrors = clientHealths.reduce((sum, h) => sum + h.totalErrors, 0);

    // Average latency across connected clients
    const latencies = clientHealths.filter((h) => h.avgLatencyMs > 0).map((h) => h.avgLatencyMs);
    const avgLatency =
      latencies.length > 0 ? latencies.reduce((a, b) => a + b, 0) / latencies.length : 0;

    return {
      healthy: healthyCount > 0, // At least one healthy connection
      connectedCount,
      totalCount: this.clients.length,
      clients: clientHealths,
      avgLatencyMs: Math.round(avgLatency * 100) / 100,
      totalCommands,
      totalErrors,
    };
  }
}

/** Shared pools by host:port key */
const sharedPools = new Map<string, TcpConnectionPool>();

/** Get or create shared connection pool */
export function getSharedPool(options?: PoolOptions): TcpConnectionPool {
  const key = getPoolKey(options);
  let pool = sharedPools.get(key);

  // Check if pool exists and is healthy (not just not closed)
  if (pool && !pool.isClosed()) {
    pool.addRef();
    return pool;
  }

  // If pool exists but is closed/errored, remove it first
  if (pool) {
    sharedPools.delete(key);
  }

  // Create new pool
  pool = new TcpConnectionPool(options);
  pool.setPoolKey(key); // Track key for cleanup on close
  sharedPools.set(key, pool);
  pool.addRef();
  return pool;
}

/** Release shared pool reference */
export function releaseSharedPool(pool: TcpConnectionPool): void {
  pool.release();
}

/** Close all shared pools */
export function closeAllSharedPools(): void {
  for (const pool of sharedPools.values()) {
    pool.close();
  }
  sharedPools.clear();
}
