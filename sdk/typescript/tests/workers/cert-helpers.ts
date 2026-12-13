/** Shared workerd-native helpers for per-method certification routes. */

import type { TcpConnectionPool } from 'bunqueue-client';
import type { Env } from './routes-basic.ts';

export function uniq(prefix: string): string {
  return `wkcert-${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 7)}`;
}

export function tcpConn(env: Env, poolSize = 1) {
  return { host: env.BQ_HOST, port: Number(env.BQ_PORT), poolSize };
}

export function queueOpts(env: Env, poolSize = 1) {
  return { embedded: false as const, connection: tcpConn(env, poolSize) };
}

export function ensure(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message);
}

export function ensureEqual(actual: unknown, expected: unknown, message: string): void {
  const left = JSON.stringify(actual);
  const right = JSON.stringify(expected);
  if (left !== right) throw new Error(`${message}: expected ${right}, received ${left}`);
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function eventually<T>(
  read: () => T | Promise<T>,
  predicate: (value: T) => boolean,
  message: string,
  timeoutMs = 5_000
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let value = await read();
  while (!predicate(value) && Date.now() < deadline) {
    await sleep(25);
    value = await read();
  }
  ensure(predicate(value), `${message}: last value was ${JSON.stringify(value)}`);
  return value;
}

export interface PulledWireJob {
  id: string;
  token: string;
  name?: string;
}

export async function pullWireJob(
  wire: TcpConnectionPool,
  queue: string,
  owner = 'wk-cert',
  extra: Record<string, unknown> = {}
): Promise<PulledWireJob> {
  const res = await wire.send({
    cmd: 'PULL',
    queue,
    owner,
    lockTtl: 30_000,
    timeout: 1_000,
    ...extra,
  });
  ensure(res.ok === true && res.job != null, `PULL failed on ${queue}: ${JSON.stringify(res)}`);
  const job = res.job as { id: string; name?: string };
  const token = res.token != null ? String(res.token) : '';
  ensure(token.length > 0, `PULL on ${queue} returned empty lock token`);
  return { id: String(job.id), token, name: job.name };
}

export async function ackWireJob(
  wire: TcpConnectionPool,
  id: string,
  token: string,
  result: unknown = { ok: true }
): Promise<void> {
  const res = await wire.send({ cmd: 'ACK', id, result, token });
  ensure(res.ok === true, `ACK failed for ${id}: ${JSON.stringify(res)}`);
}

export async function failWireJob(
  wire: TcpConnectionPool,
  id: string,
  token: string,
  error = 'wk-cert failure'
): Promise<void> {
  const res = await wire.send({ cmd: 'FAIL', id, error, token });
  ensure(res.ok === true, `FAIL failed for ${id}: ${JSON.stringify(res)}`);
}
