/** Cross-runtime TCP connection with reqId-based request pipelining. */

import type { Socket } from 'node:net';
import { ConnectionBase } from './connection-base.js';
import type { Command, Response } from './connection-types.js';
import { DrainController } from './connection-write.js';
import { CommandError, CommandTimeoutError, ConnectionClosedError } from './errors.js';
import { PROTOCOL_VERSION } from './frame.js';
import { nowMs } from './observability.js';
import { serializeCommand } from './serialization.js';
import { safeTimeout } from './timing.js';
import { commandDeadline } from './validation.js';

export type {
  Command,
  ConnectionOptions,
  Response,
  TlsConfig,
  TlsOption,
} from './connection-types.js';

/**
 * A pipelined connection with lifecycle events and an optional structured
 * telemetry sink.
 */
export class Connection extends ConnectionBase {
  private readonly drain = new DrainController();
  private pendingWrites = 0;

  protected override clearDrainWaiter(): void {
    this.pendingWrites = 0;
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
        if (!sync) {
          entry.reject(
            new ConnectionClosedError(`send failed: ${error.message}`, { cause: error })
          );
        }
      }
      this.teardown(socket);
      if (sync)
        reject(new ConnectionClosedError(`send failed: ${error.message}`, { cause: error }));
    };
    this.pendingWrites += 1;
    try {
      socket.write(outbound, (err) => {
        if (this.socket !== socket) return;
        if (err) {
          failWrite(err, false);
          return;
        }
        settleWrite();
        this.drain.notify();
      });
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
      const timer = safeTimeout(() => {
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

  /**
   * Send a command and await its response. Rejects with CommandError when
   * the server answers ok=false. Reconnects lazily if the link was lost.
   * `timeoutMs` (>= 1 ms, any length honoured; Infinity = none) overrides commandTimeoutMs.
   */
  override async call<R = Response>(command: Command, timeoutMs?: number): Promise<R> {
    const deadlineMs = commandDeadline(timeoutMs, this.commandTimeoutMs);
    if (!this.connected) await this.connect();

    const opStartMs = nowMs();
    const bpEpoch = this.backpressure.epoch;
    const remainingMs = () =>
      Number.isFinite(deadlineMs) ? deadlineMs - (nowMs() - opStartMs) : Number.POSITIVE_INFINITY;

    let slotHeld = false;
    try {
      // Acquire backpressure slot BEFORE serializing so parked/timed-out callers
      // never allocate wire frames and caller deadline bounds wait + wire RTT.
      const gate = this.backpressure.acquire(undefined, deadlineMs, command.cmd);
      if (gate) await gate;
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

      while (socket.writableLength + outbound.byteLength > this.maxWriteQueueBytes) {
        if (!socket.writableNeedDrain && this.pendingWrites === 0) {
          throw new ConnectionClosedError(
            `outbound write queue ${socket.writableLength} + ${outbound.byteLength} exceeds maxWriteQueueBytes ${this.maxWriteQueueBytes}`
          );
        }
        const rem = remainingMs();
        if (rem <= 0) {
          this.telemetry.timeout(command.cmd, reqId);
          throw new CommandTimeoutError(`no response for ${command.cmd} within timeout`);
        }
        await this.drain.wait(socket, rem, command.cmd);
        socket = this.socket;
        if (!this.connected || !socket || bpEpoch !== this.backpressure.epoch) {
          throw new ConnectionClosedError('connection lost');
        }
      }

      const wireTimeoutMs = remainingMs();
      if (wireTimeoutMs <= 0) {
        this.telemetry.timeout(command.cmd, reqId);
        throw new CommandTimeoutError(`no response for ${command.cmd} within timeout`);
      }

      const gen = this.connectGeneration;
      const wireStartMs = nowMs();
      const activeSocket = socket;
      slotHeld = false;

      return await new Promise<R>((resolve, reject) => {
        const timer = safeTimeout(() => {
          if (this.pending.delete(reqId)) {
            this.backpressure.release(bpEpoch);
            this.telemetry.timeout(command.cmd, reqId);
            this.noteTimeout(gen);
            reject(new CommandTimeoutError(`no response for ${command.cmd} within timeout`));
          }
        }, wireTimeoutMs);

        this.pending.set(reqId, {
          resolve: (response) => {
            timer.clear();
            this.consecutiveTimeouts = 0;
            const ok = response.ok === true;
            this.telemetry.command(command.cmd, reqId, wireStartMs, ok);
            if (!ok) {
              const msg =
                typeof response.error === 'string' ? response.error : 'unknown server error';
              reject(new CommandError(msg));
            } else {
              resolve(response as R);
            }
          },
          reject: (err) => {
            timer.clear();
            reject(err);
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

  /** Close permanently; in-flight connects and commands reject immediately. */
  close(): void {
    this.closed = true;
    this.abortConnect();
    this.teardown();
  }
}
