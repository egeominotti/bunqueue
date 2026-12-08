import type { PostgresStorageHealth, ResolvedPostgresStorageConfig } from './types';

export const POSTGRES_DEFAULT_HEALTH_STALL_MS = 5_000;
const POSTGRES_MIN_HEALTH_STALL_MS = 1_000;

export function postgresHealthStallMs(
  config: Pick<ResolvedPostgresStorageConfig, 'leaseDurationMs' | 'statementTimeoutMs'>
): number {
  const bound = (value: number | undefined) =>
    Number.isFinite(value)
      ? Math.max(POSTGRES_MIN_HEALTH_STALL_MS, Math.floor(value!))
      : POSTGRES_DEFAULT_HEALTH_STALL_MS;
  return Math.min(
    POSTGRES_DEFAULT_HEALTH_STALL_MS,
    bound(config.leaseDurationMs),
    bound(config.statementTimeoutMs)
  );
}

/** Aggregate independent PostgreSQL subsystem failures without hiding older degradation. */
export class PostgresStorageHealthTracker {
  private readonly errors = new Map<string, { message: string; since: number }>();
  private readonly flights = new Map<string, { label: string; since: number }>();
  private readonly stallThresholdMs: number;

  constructor(private readonly config: ResolvedPostgresStorageConfig) {
    this.stallThresholdMs = postgresHealthStallMs(config);
  }

  beginFlight(key: string, label: string, now = Date.now()): void {
    this.flights.set(key, { label, since: now });
  }

  touchFlight(key: string, now = Date.now()): void {
    const flight = this.flights.get(key);
    if (flight) this.flights.set(key, { label: flight.label, since: now });
  }

  endFlight(key: string): void {
    this.flights.delete(key);
  }

  record(key: string, error: unknown, prefix = ''): void {
    const message = error instanceof Error ? error.message : String(error);
    const since = this.errors.get(key)?.since ?? Date.now();
    this.errors.set(key, { message: `${prefix}${message}`, since });
    this.flights.delete(key);
  }

  clear(key: string): void {
    this.errors.delete(key);
    this.flights.delete(key);
  }

  snapshot(now = Date.now()): PostgresStorageHealth {
    const active = new Map(this.errors);
    for (const [key, { label, since }] of this.flights) {
      if (active.has(key)) continue;
      const elapsedMs = now - since;
      if (elapsedMs >= this.stallThresholdMs) {
        active.set(key, {
          message: `${label} stalled for ${Math.floor(elapsedMs)}ms (threshold ${this.stallThresholdMs}ms)`,
          since,
        });
      }
    }
    const entries = [...active.entries()].sort(([left], [right]) => left.localeCompare(right));
    const messages = entries.map(([, { message }]) => message);
    const sinceValues = entries.map(([, { since }]) => since);
    return {
      ok: messages.length === 0,
      error: messages.length > 0 ? messages.join('; ') : null,
      since: sinceValues.length > 0 ? Math.min(...sinceValues) : null,
      backend: 'postgres',
      brokerId: this.config.brokerId,
      namespace: this.config.namespace,
    };
  }
}
