/** Cross-runtime TCP connection with reqId-based request pipelining. */

import type { Socket } from 'node:net';
import { ConnectionBase } from './connection-base.js';
import type { Command, Response } from './connection-types.js';
import { awaitWriteQueueRoom, DrainController, queuedWriteBytes } from './connection-write.js';
import { CommandError, CommandTimeoutError, ConnectionClosedError } from './errors.js';
import { PROTOCOL_VERSION } from './frame.js';
import { nowMs } from './observability.js';
import { serializeCommand } from './serialization.js';
import { SocketCork } from './socket-cork.js';
import { commandDeadline } from './validation.js';

export type {
  Command,
  ConnectionOptions,
  Response,
  TlsConfig,
  TlsOption,
} from './connection-types.js';

/** Pipelined connection with lifecycle events and an optional telemetry sink. */
export class Connection extends ConnectionBase {
  private readonly drain = new DrainController();
  private readonly cork = new SocketCork((sock, err) => {
    if (this.socket !== sock) return;
    this.telemetry.error('write', err);
    this.teardown(sock);
  });
  private pendingWrites = 0;

  protected override clearDrainWaiter(): void {
    this.pendingWrites = 0;
    this.cork.reset();
    this.drain.clear();
  }

  private writeOutbound(
    socket: Socket,
    reqId: string,
    outbound: Buffer,
    timer: { clear(): void },
    counted: boolean,
    bpEpoch: number,
    reject: (err: Error) => void
  ): void {
    let writeDone = false;
    const settleWrite = () => {
      if (writeDone) return;
      writeDone = true;
      if (this.socket === socket && this.pendingWrites > 0) this.pendingWrites -= 1;
    };
    const failWrite = (err: unknown, sync: boolean) => {
      settleWrite();
      const error = err instanceof Error ? err : new Error(String(err));
      this.telemetry.error('write', error);
      const entry = this.pending.get(reqId);
      if (entry && this.pending.delete(reqId)) {
        timer.clear();
        if (counted) this.backpressure.release(bpEpoch);
        if (!sync)
          entry.reject(
            new ConnectionClosedError(`send failed: ${error.message}`, { cause: error })
          );
      }
      this.teardown(socket);
      if (sync)
        reject(new ConnectionClosedError(`send failed: ${error.message}`, { cause: error }));
    };
    this.pendingWrites += 1;
    try {
      this.cork.beforeWrite(socket, outbound.byteLength);
      socket.write(outbound, (err) => {
        if (this.socket !== socket) return;
        if (err) return failWrite(err, false);
        settleWrite();
        this.drain.notify();
      });
      this.cork.afterWrite(socket);
    } catch (err) {
      failWrite(err, true);
    }
  }

  protected override sendAuth(socket: Socket, token: string, timeoutMs: number): Promise<void> {
    const reqId = this.nextReqId();
    const outbound = this.telemetry.capture('serialization', () =>
      serializeCommand({ cmd: 'Auth', token }, reqId)
    );
    return new Promise<void>((resolve, reject) => {
      const timer = this.deadlineTimers.schedule(() => {
        if (!this.pending.delete(reqId)) return;
        this.telemetry.timeout('Auth', reqId);
        reject(new CommandTimeoutError('no response for Auth within timeout'));
      }, timeoutMs);
      this.pending.set(reqId, {
        resolve: (res) => {
          timer.clear();
          if (res.ok === true) resolve();
          else reject(new CommandError(typeof res.error === 'string' ? res.error : 'auth failed'));
        },
        reject: (err) => {
          timer.clear();
          reject(err);
        },
        timer,
        counted: false,
        bpEpoch: this.backpressure.epoch,
      });
      this.writeOutbound(socket, reqId, outbound, timer, false, 0, reject);
    });
  }

  /** Send a command and await its response (`timeoutMs` >= 1 ms or Infinity). */
  override async call<R = Response>(command: Command, timeoutMs?: number): Promise<R> {
    const deadlineMs = commandDeadline(timeoutMs, this.commandTimeoutMs);
    if (!this.connected) await this.connect();

    const opStartMs = nowMs();
    const bpEpoch = this.backpressure.epoch;
    const remainingMs = () =>
      Number.isFinite(deadlineMs) ? deadlineMs - (nowMs() - opStartMs) : Number.POSITIVE_INFINITY;

    let slotHeld = false;
    let waited = false;
    try {
      const gate = this.backpressure.acquire(undefined, deadlineMs, command.cmd);
      if (gate) {
        waited = true;
        await gate;
      }
      slotHeld = true;

      let socket = this.socket;
      if (!this.connected || !socket || bpEpoch !== this.backpressure.epoch) {
        throw new ConnectionClosedError('connection lost');
      }
      const reqId = this.nextReqId();
      const outbound = this.telemetry.capture('serialization', () =>
        serializeCommand(command, reqId)
      );
      if (outbound.byteLength > this.maxWriteQueueBytes) {
        throw new ConnectionClosedError(
          `outbound frame ${outbound.byteLength} exceeds maxWriteQueueBytes ${this.maxWriteQueueBytes}`
        );
      }

      const gen = this.connectGeneration;
      if (queuedWriteBytes(socket) + outbound.byteLength > this.maxWriteQueueBytes) {
        waited = true;
        socket = await awaitWriteQueueRoom(socket, outbound.byteLength, command.cmd, {
          drain: this.drain,
          getSocket: () => this.socket,
          isActive: () => this.connected && bpEpoch === this.backpressure.epoch,
          getPendingWrites: () => this.pendingWrites,
          maxWriteQueueBytes: this.maxWriteQueueBytes,
          remainingMs,
          onTimeout: () => {
            this.telemetry.timeout(command.cmd, reqId);
            this.noteTimeout(gen);
          },
        });
      }

      const wireStartMs = waited ? nowMs() : opStartMs;
      const wireTimeoutMs =
        waited && Number.isFinite(deadlineMs) ? deadlineMs - (wireStartMs - opStartMs) : deadlineMs;
      if (wireTimeoutMs <= 0) {
        this.telemetry.timeout(command.cmd, reqId);
        this.noteTimeout(gen);
        throw new CommandTimeoutError(`no response for ${command.cmd} within timeout`);
      }

      const activeSocket = socket;
      slotHeld = false;
      return await new Promise<R>((resolve, reject) => {
        const timer = this.deadlineTimers.schedule(
          () => {
            if (!this.pending.delete(reqId)) return;
            this.backpressure.release(bpEpoch);
            this.telemetry.timeout(command.cmd, reqId);
            this.noteTimeout(gen);
            reject(new CommandTimeoutError(`no response for ${command.cmd} within timeout`));
          },
          wireTimeoutMs,
          wireStartMs
        );
        this.pending.set(reqId, {
          resolve: (res) => {
            this.consecutiveTimeouts = 0;
            const ok = res.ok === true;
            try {
              this.telemetry.command(command.cmd, reqId, wireStartMs, ok);
              if (ok) resolve(res as R);
              else {
                const msg = typeof res.error === 'string' ? res.error : 'unknown server error';
                reject(new CommandError(msg));
              }
            } finally {
              timer.clear();
            }
          },
          reject: (err) => {
            reject(err);
            timer.clear();
          },
          timer,
          counted: true,
          bpEpoch,
        });
        this.writeOutbound(activeSocket, reqId, outbound, timer, true, bpEpoch, reject);
      });
    } catch (err) {
      if (slotHeld) this.backpressure.release(bpEpoch);
      throw err;
    }
  }

  /** Ping the server; returns true when it answers pong. */
  async ping(): Promise<boolean> {
    try {
      const response = await this.call({ cmd: 'Ping' });
      const data = response.data as Record<string, unknown> | undefined;
      return data?.pong === true;
    } catch {
      return false;
    }
  }

  /** Protocol negotiation; returns server name/version/protocolVersion. */
  hello(): Promise<Response> {
    return this.call({
      cmd: 'Hello',
      protocolVersion: PROTOCOL_VERSION,
      capabilities: ['pipelining', 'separate-job-name'],
    });
  }

  /** Create an independent sibling connection with the same target, auth, and TLS settings. */
  clone(): Connection {
    return new Connection(this.cloneOptions());
  }

  /** Close permanently; in-flight connects and commands reject immediately. */
  close(): void {
    this.closed = true;
    this.abortConnect();
    this.teardown();
  }
}
