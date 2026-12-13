/** Microtask-scoped socket write coalescer for pipelined outbound frames. */

import type { Socket } from 'node:net';
import { queuedWriteBytes } from './connection-write.js';

const CORK_FLUSH_BYTES = 64 * 1024;

export class SocketCork {
  private socket: Socket | null = null;
  private corked = false;
  private scheduled = false;
  private readonly flushBound = (): void => {
    this.scheduled = false;
    this.uncork();
  };

  constructor(private readonly onError?: (socket: Socket, error: Error) => void) {}

  beforeWrite(socket: Socket, nextBytes: number): void {
    if (this.socket !== socket) this.reset();
    if (
      this.corked ||
      typeof socket.cork !== 'function' ||
      typeof socket.uncork !== 'function' ||
      queuedWriteBytes(socket) + nextBytes >= CORK_FLUSH_BYTES
    ) {
      return;
    }
    try {
      socket.cork();
      this.socket = socket;
      this.corked = true;
      if (!this.scheduled) {
        this.scheduled = true;
        queueMicrotask(this.flushBound);
      }
    } catch {
      this.corked = false;
    }
  }

  afterWrite(socket: Socket): void {
    if (this.corked && this.socket === socket && queuedWriteBytes(socket) >= CORK_FLUSH_BYTES) {
      this.uncork();
    }
  }

  uncork(): void {
    if (!this.corked) return;
    const sock = this.socket;
    this.corked = false;
    if (!sock || sock.destroyed || sock.writableEnded) return;
    try {
      sock.uncork();
    } catch (err) {
      if (sock.destroyed || sock.writableEnded) return;
      this.onError?.(sock, err instanceof Error ? err : new Error(String(err)));
    }
  }

  reset(): void {
    this.corked = false;
    this.socket = null;
  }
}
