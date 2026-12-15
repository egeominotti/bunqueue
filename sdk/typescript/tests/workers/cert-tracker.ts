/** Lightweight workerd-native per-method certification coverage tracker. */

export interface CertCoverageRecord {
  contract: string;
  durationMs: number;
  key: string;
  method: string;
  mode: 'tcp';
  operation: 'async-success' | 'sync-success';
  source: string;
  surface: string;
}

export class CertTracker {
  private readonly entries = new Map<string, CertCoverageRecord[]>();
  readonly errors: string[] = [];

  constructor(private readonly contract: string) {}

  private record(
    surface: string,
    method: string,
    operation: 'async-success' | 'sync-success',
    startedAt: number,
    explicitKey?: string
  ): void {
    const key = explicitKey ?? `${surface}.${method}`;
    const list = this.entries.get(key) ?? [];
    list.push({
      contract: this.contract,
      durationMs: Math.max(0, performance.now() - startedAt),
      key,
      method,
      mode: 'tcp',
      operation,
      source: `sdk/typescript/tests/workers/${this.contract}.ts`,
      surface,
    });
    this.entries.set(key, list);
  }

  async invoke<T>(surface: string, method: string, op: () => Promise<T>): Promise<T> {
    const startedAt = performance.now();
    const res = await op();
    this.record(surface, method, 'async-success', startedAt);
    return res;
  }

  call<T>(surface: string, method: string, op: () => T): T {
    const startedAt = performance.now();
    const res = op();
    this.record(surface, method, 'sync-success', startedAt);
    return res;
  }

  callKey<T>(key: string, op: () => T): T {
    const startedAt = performance.now();
    const res = op();
    const dot = key.indexOf('.');
    const surface = dot >= 0 ? key.slice(0, dot) : key;
    const method = dot >= 0 ? key.slice(dot + 1) : '';
    this.record(surface, method, 'sync-success', startedAt, key);
    return res;
  }

  async invokeKey<T>(key: string, op: () => Promise<T>): Promise<T> {
    const startedAt = performance.now();
    const res = await op();
    const dot = key.indexOf('.');
    const surface = dot >= 0 ? key.slice(0, dot) : key;
    const method = dot >= 0 ? key.slice(dot + 1) : '';
    this.record(surface, method, 'async-success', startedAt, key);
    return res;
  }

  recordValue<T>(key: string, value: T): T {
    return this.callKey(key, () => value);
  }

  check(condition: unknown, message: string): void {
    if (!condition) this.errors.push(message);
  }

  toJSON(): Record<string, CertCoverageRecord[]> {
    return Object.fromEntries([...this.entries.entries()].sort(([a], [b]) => a.localeCompare(b)));
  }
}
