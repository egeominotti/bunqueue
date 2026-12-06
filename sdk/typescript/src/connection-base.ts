/**
 * Connection lifecycle shared by {@link Connection}: options, lazy connect with
 * reconnect backoff, Auth orchestration, response dispatch and teardown.
 */

import { EventEmitter } from 'node:events';
import type { Socket } from 'node:net';
import { Backpressure } from './backpressure.js';
import type {
  Command,
  ConnectionOptions,
  Pending,
  Response,
  TlsOption,
} from './connection-types.js';
import { AuthError, CommandError, ConnectionClosedError } from './errors.js';
import {
  allocateReqId,
  computeReconnectBackoff,
  parseCorrelatedResponse,
  rejectAllPending,
} from './connection-write.js';
import { decodeFrame, FrameParser } from './frame.js';
import { nowMs, Telemetry } from './observability.js';
import { configureSocket, destroySocket, openSocket } from './socket-factory.js';
import { resolveConnectionOptions } from './validation.js';

export abstract class ConnectionBase extends EventEmitter {
  readonly host: string;
  readonly port: number;
  readonly socketPath: string | undefined;
  readonly connectTimeoutMs: number;
  readonly commandTimeoutMs: number;
  readonly maxWriteQueueBytes: number;
  readonly #token: string | undefined;
  readonly #tls: TlsOption;

  protected socket: Socket | null = null;
  protected connected = false;
  protected closed = false;
  private connecting: Promise<void> | null = null;
  private connectAbort: AbortController | null = null;
  protected pending = new Map<string, Pending>();
  protected reqCounter = 0;
  private parser = new FrameParser();
  protected connectGeneration = 0;
  private failedAttempts = 0;
  private nextAttemptAt = 0;
  protected consecutiveTimeouts = 0;
  protected readonly telemetry: Telemetry;
  protected readonly backpressure: Backpressure;

  constructor(options: ConnectionOptions = {}) {
    super();
    const r = resolveConnectionOptions('Connection', options);
    this.host = r.host;
    this.port = r.port;
    this.socketPath = r.socketPath;
    this.#token = r.token;
    this.#tls = r.tls;
    this.connectTimeoutMs = r.connectTimeoutMs;
    this.commandTimeoutMs = r.commandTimeoutMs;
    this.maxWriteQueueBytes = r.maxWriteQueueBytes;
    this.telemetry = new Telemetry(options, (event, payload) => this.emit(event, payload));
    this.backpressure = new Backpressure(r.maxInFlight, (n, m) =>
      this.telemetry.backpressure(n, m)
    );
  }

  get isConnected(): boolean {
    return this.connected;
  }
  get hasToken(): boolean {
    return Boolean(this.#token);
  }
  get useTls(): boolean {
    return Boolean(this.#tls);
  }
  get inFlightCount(): number {
    return this.pending.size;
  }
  get isBackedOff(): boolean {
    return this.nextAttemptAt > nowMs();
  }
  get isClosed(): boolean {
    return this.closed;
  }
  get generation(): number {
    return this.connectGeneration;
  }

  /** Open the socket (and authenticate) if not already connected. */
  async connect(): Promise<void> {
    if (this.connected) return;
    if (this.closed) throw new ConnectionClosedError('connection closed by client');
    const remaining = this.nextAttemptAt - nowMs();
    if (remaining > 0) {
      throw new ConnectionClosedError(`server unreachable, retry in ${Math.ceil(remaining)}ms`);
    }
    if (this.connecting) return this.connecting;
    this.connecting = this.doConnect()
      .then(() => {
        this.failedAttempts = 0;
        this.nextAttemptAt = 0;
      })
      .catch((err) => {
        if (!this.closed && !(err instanceof AuthError)) {
          this.failedAttempts += 1;
          const backoff = computeReconnectBackoff(this.failedAttempts);
          this.nextAttemptAt = nowMs() + backoff;
          this.telemetry.reconnectScheduled(this.host, this.port, this.failedAttempts, backoff);
        }
        throw err;
      })
      .finally(() => {
        this.connecting = null;
      });
    return this.connecting;
  }

  protected abortConnect(): void {
    this.connectAbort?.abort();
    this.connectAbort = null;
  }

  /** Tear down the current socket without permanently closing this connection. */
  disconnect(): void {
    this.abortConnect();
    this.teardown();
  }

  private async doConnect(): Promise<void> {
    if (this.closed) throw new ConnectionClosedError('connection closed by client');
    const startMs = nowMs();
    const abort = new AbortController();
    this.connectAbort = abort;
    let socket: Socket;
    const { host, port, connectTimeoutMs, socketPath } = this;
    const tls = this.#tls;
    const attachLive = (sock: Socket) => {
      if (this.closed || abort.signal.aborted || sock.destroyed) return destroySocket(sock);
      configureSocket(sock);
      this.parser.clear();
      this.socket = sock;
      sock.on('data', (c: Buffer) => this.socket === sock && this.handleData(sock, c));
      sock.on('error', (err) => {
        if (this.socket !== sock) return;
        this.telemetry.error('socket', err);
        this.teardown(sock);
      });
      sock.on('close', () => this.socket === sock && this.teardown(sock));
    };
    try {
      socket = await this.telemetry.captureAsync(
        'connect',
        openSocket(host, port, tls, connectTimeoutMs, {
          socketPath,
          signal: abort.signal,
          onOpen: attachLive,
        })
      );
    } finally {
      if (this.connectAbort === abort) this.connectAbort = null;
    }
    if (this.closed || abort.signal.aborted || this.socket !== socket || socket.destroyed) {
      this.teardown(socket);
      throw new ConnectionClosedError('connection closed by client');
    }
    if (this.#token) await this.authenticateSocket(socket, this.#token);
    if (this.closed || abort.signal.aborted || this.socket !== socket || socket.destroyed) {
      this.teardown(socket);
      throw new ConnectionClosedError('connection closed by client');
    }
    this.connected = true;
    this.connectGeneration += 1;
    this.consecutiveTimeouts = 0;
    this.telemetry.connected(this.host, this.port, this.connectGeneration, startMs);
  }

  private async authenticateSocket(socket: Socket, token: string): Promise<void> {
    try {
      await this.sendAuth(socket, token, this.connectTimeoutMs);
      if (this.closed || this.socket !== socket) {
        this.teardown(socket);
        throw new ConnectionClosedError('connection closed by client');
      }
      this.telemetry.auth(true);
    } catch (err) {
      this.teardown(socket);
      if (this.closed) throw new ConnectionClosedError('connection closed by client');
      this.telemetry.auth(false);
      if (err instanceof CommandError) throw new AuthError(err.message, { cause: err });
      throw err;
    }
  }

  protected nextReqId(): string {
    const next = allocateReqId(this.pending, this.reqCounter);
    this.reqCounter = next.nextCounter;
    return next.id;
  }

  private handleData(socket: Socket, chunk: Buffer): void {
    try {
      this.parser.forEachFrame(chunk, (payload) => {
        if (this.socket !== socket) return;
        const correlated = parseCorrelatedResponse(decodeFrame(payload));
        if (!correlated) return;
        const entry = this.pending.get(correlated.key);
        if (entry && this.pending.delete(correlated.key)) {
          if (entry.counted) this.backpressure.release(entry.bpEpoch);
          entry.resolve(correlated.response);
        }
      });
    } catch (err) {
      this.telemetry.error('socket', err);
      this.teardown(socket);
    }
  }

  protected noteTimeout(gen: number): void {
    if (gen !== this.connectGeneration) return;
    this.consecutiveTimeouts += 1;
    if (this.consecutiveTimeouts >= 3) this.teardown();
  }

  protected clearDrainWaiter(): void {}

  protected teardown(expectedSocket?: Socket): void {
    if (expectedSocket && this.socket !== expectedSocket) return;
    const wasConnected = this.connected;
    const gen = this.connectGeneration;
    this.connected = false;
    const socket = this.socket;
    this.socket = null;
    this.parser.clear();
    this.clearDrainWaiter();
    destroySocket(socket ?? undefined);
    const pending = this.pending;
    this.pending = new Map();
    rejectAllPending(pending.values(), 'connection lost');
    this.backpressure.clear();
    if (wasConnected) this.telemetry.disconnected(this.host, this.port, gen);
  }

  protected abstract sendAuth(socket: Socket, token: string, timeoutMs: number): Promise<void>;
  abstract call<R = Response>(command: Command, timeoutMs?: number): Promise<R>;
}
