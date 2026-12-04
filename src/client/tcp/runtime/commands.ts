import { PROTOCOL_CAPABILITIES, PROTOCOL_VERSION } from '../../../domain/types/protocol';
import type { HelloResponse } from '../../../domain/types/response';
import { encodeFramedMessagePack } from '../../../shared/msgpack';
import { safeTimeout } from '../../../shared/timers';
import type { PendingCommand, SendOptions } from '../types';
import { TcpClientHealth } from './health';

/** A positive finite per-command timeout, or undefined for the connection default. */
function positiveFinite(value: number | undefined): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 ? value : undefined;
}

function resolveCommandTimeout(
  options: SendOptions | undefined,
  fallback: number
): number | undefined {
  const override = positiveFinite(options?.timeout);
  if (override !== undefined) return override;
  const floor = positiveFinite(options?.minTimeout);
  if (floor !== undefined && floor > fallback) return floor;
  return undefined;
}

/** Command framing, queueing, pipelining, and timeout handling. */
export abstract class TcpClientCommands extends TcpClientHealth {
  async hello(): Promise<HelloResponse> {
    const response = await this.send({
      cmd: 'Hello',
      protocolVersion: PROTOCOL_VERSION,
      capabilities: [...PROTOCOL_CAPABILITIES],
    });
    if (response.ok !== true) {
      const message = typeof response.error === 'string' ? response.error : 'Hello failed';
      throw new Error(message);
    }
    return response as unknown as HelloResponse;
  }

  protected sendDirect(command: Record<string, unknown>): Promise<Record<string, unknown>> {
    if (!this.socket) return Promise.reject(new Error('Not connected'));

    const startTime = Date.now();
    this.health.recordCommandSent();
    const reqId = this.generateReqId();
    const commandWithReqId = { ...command, reqId };

    let frame: Uint8Array;
    try {
      frame = encodeFramedMessagePack(commandWithReqId);
    } catch (error) {
      this.health.recordError();
      return Promise.reject(error instanceof Error ? error : new Error(String(error)));
    }

    let pendingRef!: PendingCommand;
    const promise = new Promise<Record<string, unknown>>((resolve, reject) => {
      const timeout = safeTimeout(() => {
        const removed = this.commands.removeByReqId(reqId);
        if (removed) {
          this.health.recordError();
          reject(new Error('Command timeout'));
        }
      }, this.options.commandTimeout);

      pendingRef = {
        id: 0,
        reqId,
        command: commandWithReqId,
        resolve: (result: Record<string, unknown>) => {
          const now = Date.now();
          this.health.recordSuccess(now - startTime, false, now);
          resolve(result);
        },
        reject: (error: Error) => {
          this.health.recordError();
          reject(error);
        },
        timeout,
      };
    });

    pendingRef.promise = promise;
    this.commands.addInFlight(pendingRef);
    try {
      this.socket.write(frame);
    } catch (error) {
      pendingRef.timeout.clear();
      if (this.commands.removeByReqId(reqId)) {
        pendingRef.reject(error instanceof Error ? error : new Error(String(error)));
      }
    }
    return promise;
  }

  protected processQueue(): void {
    if (!this.connected || !this.socket) return;
    const maxInFlight = this.options.pipelining ? this.options.maxInFlight : 1;

    while (
      this.connected &&
      this.socket &&
      this.commands.hasPending() &&
      this.commands.canSendMore(maxInFlight)
    ) {
      const next = this.commands.dequeue();
      if (!next) break;

      next.timeout.clear();
      let frame: Uint8Array;
      try {
        frame = encodeFramedMessagePack(next.command);
      } catch (error) {
        next.reject(error instanceof Error ? error : new Error(String(error)));
        continue;
      }

      next.timeout = safeTimeout(() => {
        const removed = this.commands.removeByReqId(next.reqId);
        if (removed) {
          this.health.recordError();
          next.reject(new Error('Command timeout'));
          if (!next.skipTimeoutThreshold) this.handleCommandTimeout();
        }
      }, next.timeoutMs ?? this.options.commandTimeout);
      this.commands.addInFlight(next);
      try {
        this.socket.write(frame);
      } catch (error) {
        next.timeout.clear();
        if (this.commands.removeByReqId(next.reqId)) {
          next.reject(error instanceof Error ? error : new Error(String(error)));
        }
      }
    }
  }

  /**
   * Send a command. `options.timeout` replaces the connection's `commandTimeout`
   * for this command only, both while it is queued and once it is in flight.
   */
  send(command: Record<string, unknown>, options?: SendOptions): Promise<Record<string, unknown>> {
    const startTime = Date.now();
    this.health.recordCommandSent();
    const reqId = this.generateReqId();
    const commandWithReqId = { ...command, reqId };
    const id = this.commands.nextId();
    const timeoutMs = resolveCommandTimeout(options, this.options.commandTimeout);
    const effectiveTimeout = timeoutMs ?? this.options.commandTimeout;
    const skipTimeoutThreshold = options?.skipTimeoutThreshold === true;
    const maxInFlight = this.options.pipelining ? this.options.maxInFlight : 1;

    // Fast path: connected, no queued backlog, and in-flight budget available —
    // encode, arm a single timer, and write directly without a throwaway queue timer.
    if (
      this.connected &&
      this.socket &&
      !this.commands.hasPending() &&
      this.commands.canSendMore(maxInFlight)
    ) {
      let frame: Uint8Array;
      try {
        frame = encodeFramedMessagePack(commandWithReqId);
      } catch (error) {
        this.health.recordError();
        return Promise.reject(error instanceof Error ? error : new Error(String(error)));
      }

      let pendingRef!: PendingCommand;
      const promise = new Promise<Record<string, unknown>>((resolve, reject) => {
        const timeout = safeTimeout(() => {
          if (this.commands.removeByReqId(reqId)) {
            this.health.recordError();
            reject(new Error('Command timeout'));
            if (!skipTimeoutThreshold) this.handleCommandTimeout();
          }
        }, effectiveTimeout);

        pendingRef = {
          id,
          reqId,
          command: commandWithReqId,
          timeoutMs,
          skipTimeoutThreshold,
          resolve: (result: Record<string, unknown>) => {
            const now = Date.now();
            this.health.recordSuccess(now - startTime, false, now);
            resolve(result);
          },
          reject: (error: Error) => {
            this.health.recordError();
            reject(error);
          },
          timeout,
        };
      });

      pendingRef.promise = promise;
      this.commands.addInFlight(pendingRef);
      try {
        this.socket.write(frame);
      } catch (error) {
        pendingRef.timeout.clear();
        if (this.commands.removeByReqId(reqId)) {
          pendingRef.reject(error instanceof Error ? error : new Error(String(error)));
        }
      }
      return promise;
    }

    let pendingRef!: PendingCommand;
    const promise = new Promise<Record<string, unknown>>((resolve, reject) => {
      // One native setTimeout for any delay up to 2^31 - 1 ms (the hot path); a longer
      // one is chunked and Infinity (no deadline) arms nothing, so none fires early.
      const timeout = safeTimeout(() => {
        if (this.commands.remove(id)) {
          this.health.recordError();
          reject(new Error('Command timeout'));
          return;
        }
        const removed = this.commands.removeByReqId(reqId);
        if (removed) {
          this.health.recordError();
          reject(new Error('Command timeout'));
          if (!skipTimeoutThreshold) this.handleCommandTimeout();
        }
      }, effectiveTimeout);

      pendingRef = {
        id,
        reqId,
        command: commandWithReqId,
        timeoutMs,
        skipTimeoutThreshold,
        resolve: (result: Record<string, unknown>) => {
          const now = Date.now();
          this.health.recordSuccess(now - startTime, false, now);
          resolve(result);
        },
        reject: (error: Error) => {
          this.health.recordError();
          reject(error);
        },
        timeout,
      };
    });

    pendingRef.promise = promise;
    this.commands.enqueue(pendingRef);

    if (!this.connected && !this.connecting) {
      this.connect().catch(() => {
        // The queued command owns timeout and rejection reporting.
      });
    } else if (this.connected) {
      this.processQueue();
    }

    return promise;
  }
}
