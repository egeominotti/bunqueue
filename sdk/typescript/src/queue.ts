/**
 * Queue: producer + management API over the bunqueue TCP protocol.
 * Method surface mirrors the official TS client (TCP mode).
 *
 * The class is composed from area modules kept under 300 lines each:
 * queue-query.ts, queue-counts.ts, queue-control.ts, queue-admin.ts and
 * queue-groups.ts. Methods are merged onto the prototype; declaration merging
 * exposes them on the type.
 */

import { Connection, type Response, type TlsOption } from './connection.js';
import { ConnectionPool } from './connection-pool.js';
import type { ConnectionLike } from './connection-types.js';
import { CommandError } from './errors.js';
import { compact } from './frame.js';
import { Job } from './job.js';
import type { Observability } from './observability.js';
import { adminMethods, type QueueAdminApi } from './queue-admin.js';
import { controlMethods, type ExtendLockEntry, type QueueControlApi } from './queue-control.js';

export type { ExtendLockEntry };
import { countMethods, type QueueCountsApi } from './queue-counts.js';
import { groupMethods, type QueueGroupsApi } from './queue-groups.js';
import { type QueueQueryApi, queryMethods } from './queue-query.js';
import { type JobOptions, jobPayload, wireJobOptions } from './types.js';
import { resolveConnectionTimings, resolvePoolSize } from './validation.js';

export interface QueueOptions extends Observability {
  host?: string;
  port?: number;
  socketPath?: string;
  token?: string;
  tls?: TlsOption;
  connection?: ConnectionLike;
  /** Connect timeout in ms (default 5000): finite, >= 1. */
  connectTimeoutMs?: number;
  /** Per-command timeout in ms (default 10000): >= 1, or Infinity for no deadline. */
  commandTimeoutMs?: number;
  /** Max in-flight commands before backpressure kicks in (0 or below = unbounded). */
  maxInFlight?: number;
  /** Hard cap on buffered outbound socket bytes (default 64 MiB + 4-byte frame header). */
  maxWriteQueueBytes?: number;
  /**
   * Fan producer commands across N connections (round-robin) for throughput.
   * Above 1 builds a ConnectionPool of `Math.floor(poolSize)` connections, at most 65535;
   * default 1 = a single connection.
   */
  poolSize?: number;
}

export interface BulkJobEntry<T = unknown> {
  name: string;
  data: T;
  opts?: JobOptions;
}

export class Queue<T = unknown> {
  readonly name: string;
  readonly connection: ConnectionLike;
  private readonly ownsConnection: boolean;

  constructor(name: string, opts: QueueOptions = {}) {
    this.name = name;
    this.connection = opts.connection ?? Queue.ownConnection(opts);
    this.ownsConnection = opts.connection === undefined;
  }

  private static ownConnection(opts: QueueOptions): ConnectionLike {
    const { connectTimeoutMs, commandTimeoutMs, maxInFlight, maxWriteQueueBytes } = opts;
    resolveConnectionTimings('Queue', { connectTimeoutMs, commandTimeoutMs, maxInFlight });
    const requested: unknown = opts.poolSize;
    const pooled = Boolean(requested) && (requested as number) > 1;
    const poolSize = pooled ? resolvePoolSize('Queue: poolSize', requested) : 1;
    const connOptions = {
      host: opts.host,
      port: opts.port,
      socketPath: opts.socketPath,
      token: opts.token,
      tls: opts.tls,
      connectTimeoutMs,
      commandTimeoutMs,
      maxInFlight,
      maxWriteQueueBytes,
      logger: opts.logger,
      onTelemetry: opts.onTelemetry,
    };
    return pooled ? new ConnectionPool(poolSize, connOptions) : new Connection(connOptions);
  }

  /** Send a raw command on this queue's connection (used by area modules). */
  call<R = Response>(
    command: Record<string, unknown> & { cmd: string },
    timeoutMs?: number
  ): Promise<R> {
    return this.connection.call<R>(command, timeoutMs);
  }

  // ------------------------------------------------------------------ produce

  /** Add a job; returns a Job stub carrying the assigned id. */
  async add(name: string, data: T, opts?: JobOptions): Promise<Job<T>> {
    const payload = jobPayload(name, data);
    const wireOpts = wireJobOptions(opts);
    const response = await this.call({
      cmd: 'PUSH',
      queue: this.name,
      ...payload,
      ...wireOpts,
    });
    if (typeof response.id !== 'string' || response.id.length === 0) {
      throw new CommandError('Invalid PUSH response: missing job id');
    }
    const raw =
      wireOpts.weight !== undefined
        ? { id: response.id, queue: this.name, ...payload, weight: wireOpts.weight }
        : { id: response.id, queue: this.name, ...payload };
    return new Job<T>(raw, this.connection);
  }

  /** Add many jobs in one round-trip; returns Job stubs. */
  async addBulk(jobs: BulkJobEntry<T>[]): Promise<Job<T>[]> {
    if (jobs.length === 0) return [];
    const inputs: Array<Record<string, unknown>> = jobs.map((entry, index) => {
      const opts = wireJobOptions(entry.opts, `jobs[${index}]: `);
      // PUSHB entries are JobInput, whose custom-id field is `customId` -
      // unlike single PUSH which renames `jobId`->`customId` server-side.
      if (opts.jobId !== undefined) {
        opts.customId = opts.jobId;
        delete opts.jobId;
      }
      return compact({ ...jobPayload(entry.name, entry.data), ...opts });
    });
    const response = await this.call({ cmd: 'PUSHB', queue: this.name, jobs: inputs });
    const ids = response.ids;
    if (
      !Array.isArray(ids) ||
      ids.length !== inputs.length ||
      !ids.every((id) => typeof id === 'string' && id.length > 0)
    ) {
      throw new CommandError(
        `Invalid PUSHB response: expected ${inputs.length} non-empty string job ids`
      );
    }
    return (ids as string[]).map(
      (id, i) =>
        new Job<T>(
          inputs[i].weight !== undefined
            ? {
                id,
                queue: this.name,
                name: inputs[i].name,
                data: jobs[i].data,
                weight: inputs[i].weight,
              }
            : { id, queue: this.name, name: inputs[i].name, data: jobs[i].data },
          this.connection
        )
    );
  }

  // ---------------------------------------------------------------- lifecycle

  ping(): Promise<boolean> {
    return this.connection.ping();
  }

  async waitUntilReady(): Promise<void> {
    await this.connection.connect();
  }

  close(): void {
    if (this.ownsConnection) this.connection.close();
  }

  /** BullMQ v5 alias for close(). */
  async disconnect(): Promise<void> {
    this.close();
  }
}

export interface Queue<T = unknown>
  extends QueueQueryApi, QueueCountsApi, QueueControlApi, QueueAdminApi, QueueGroupsApi {}
Object.assign(
  Queue.prototype,
  queryMethods,
  countMethods,
  controlMethods,
  adminMethods,
  groupMethods
);
