/**
 * Per-socket write queue
 * =================================================================
 * Bun's `socket.write()` may write FEWER bytes than provided when the kernel
 * send buffer is full (backpressure). The unwritten tail is NOT retained by
 * Bun — the caller is responsible for buffering it and resending once the
 * socket fires `drain`. Ignoring the short count silently drops response
 * bytes, corrupting the length-prefixed frame protocol.
 *
 * This helper buffers any unwritten tail per-socket and preserves ordering:
 * while a pending tail exists, all subsequent writes are appended to the queue
 * (never written ahead of older bytes), and the queue is flushed in order from
 * the `drain` handler.
 */

const EMPTY_BYTES = new Uint8Array(0);
const DEFAULT_COALESCE_FLUSH_BYTES = 32 * 1024;

function detachIfOversized(chunk: Uint8Array): Uint8Array {
  if (chunk.buffer.byteLength > 65_536 && chunk.buffer.byteLength > chunk.byteLength * 2) {
    // Buffer.prototype.slice() returns a zero-copy view over the same slab; copy into a fresh Uint8Array.
    const copy = new Uint8Array(chunk.byteLength);
    copy.set(chunk);
    return copy;
  }
  return chunk;
}

/** Minimal write surface a socket must expose for the queue. */
export interface WritableSocket {
  write(data: Uint8Array): number;
}

/** Opt-in microtask coalescing options for small-frame TCP write batching. */
export interface SocketWriteQueueOptions {
  coalesce?: boolean;
  coalesceFlushBytes?: number;
  onFlushError?: (socket: WritableSocket) => void;
}

/** Per-socket pending write state. Stored on `socket.data`. */
export class SocketWriteQueue {
  /** Buffered chunks waiting to be (re)written, in order. */
  private pending: Uint8Array[] = [];
  /** Head index into pending (avoids O(n) Array.shift() under backpressure). */
  private head = 0;
  /** Byte offset into pending[head] already written by a short write. */
  private offset = 0;
  /** Total queued bytes awaiting kernel drain (for bounds / observability). */
  private queuedBytes = 0;
  /** Max queued bytes before the queue reports over-budget (0 = unbounded). */
  private readonly maxBytes: number;
  /** Whether small frames coalesce until microtask or byte threshold. */
  private readonly coalesce: boolean;
  /** Flush coalesced frames immediately once buffered bytes reach this threshold. */
  private readonly coalesceFlushBytes: number;
  /** Error handler invoked if a deferred microtask flush fails. */
  private readonly onFlushError?: (socket: WritableSocket) => void;
  /** Small frames awaiting deferred microtask coalesced flush. */
  private coalesceFrames: Uint8Array[] = [];
  /** Total bytes currently held in `coalesceFrames`. */
  private coalesceBytes = 0;
  /** Socket associated with pending `coalesceFrames`. */
  private coalesceSocket: WritableSocket | null = null;
  /** Whether a microtask flush is currently queued. */
  private flushScheduled = false;

  /**
   * @param maxBytes Soft cap on buffered bytes. When `bytesQueued` exceeds this,
   *   `isOverBudget` becomes true and the owner should drop the connection
   *   (bounds write-side memory for a client that stopped reading). 0 disables.
   */
  constructor(maxBytes = 0, options?: SocketWriteQueueOptions) {
    this.maxBytes = maxBytes > 0 ? maxBytes : 0;
    this.coalesce = options?.coalesce === true;
    const flushBytes = options?.coalesceFlushBytes;
    this.coalesceFlushBytes =
      flushBytes !== undefined && flushBytes > 0 ? flushBytes : DEFAULT_COALESCE_FLUSH_BYTES;
    this.onFlushError = options?.onFlushError;
  }

  /**
   * True once the buffered byte count exceeds the configured cap. The owner is
   * expected to terminate the connection and `clear()` the queue.
   */
  get isOverBudget(): boolean {
    return this.maxBytes > 0 && this.queuedBytes + this.coalesceBytes > this.maxBytes;
  }

  /** Enqueue `data` for delivery on `socket`, preserving FIFO order. Returns false if closed. */
  write(socket: WritableSocket, data: Uint8Array): boolean {
    if (data.length === 0) return true;
    // If a tail is already pending, do NOT write ahead of it — append and wait for drain.
    if (this.head < this.pending.length) {
      this.enqueuePending(data);
      return true;
    }
    if (!this.coalesce) return this.writeImmediate(socket, data);

    if (data.length >= this.coalesceFlushBytes) {
      if (this.coalesceFrames.length > 0) {
        if (!this.flushCoalesced(this.coalesceSocket ?? socket)) return false;
        if (this.head < this.pending.length) {
          this.enqueuePending(data);
          return true;
        }
      }
      return this.writeImmediate(socket, data);
    }

    if (
      this.coalesceSocket !== null &&
      this.coalesceSocket !== socket &&
      this.coalesceFrames.length > 0
    ) {
      if (!this.flushCoalesced(this.coalesceSocket)) return false;
      if (this.head < this.pending.length) {
        this.enqueuePending(data);
        return true;
      }
    }

    this.coalesceFrames.push(data);
    this.coalesceBytes += data.length;
    this.coalesceSocket = socket;

    if (
      this.coalesceBytes >= this.coalesceFlushBytes ||
      (this.maxBytes > 0 && this.coalesceBytes > this.maxBytes)
    ) {
      return this.flushCoalesced(socket);
    }
    if (!this.flushScheduled) {
      this.flushScheduled = true;
      queueMicrotask(() => this.flushCoalescedOnMicrotask());
    }
    return true;
  }

  private enqueuePending(data: Uint8Array): void {
    const queued = detachIfOversized(data);
    this.pending.push(queued);
    this.queuedBytes += queued.length;
  }

  private writeImmediate(socket: WritableSocket, data: Uint8Array): boolean {
    let written: number;
    try {
      written = socket.write(data);
    } catch {
      return false;
    }
    if (written < 0) return false;
    if (written < data.length) this.enqueuePending(data.subarray(written));
    return true;
  }

  private flushCoalesced(socket: WritableSocket): boolean {
    const count = this.coalesceFrames.length;
    if (count === 0) return true;
    if (count === 1) {
      const frame = this.coalesceFrames[0];
      this.coalesceFrames[0] = EMPTY_BYTES;
      this.coalesceFrames.length = 0;
      this.coalesceBytes = 0;
      this.coalesceSocket = null;
      return this.writeImmediate(socket, frame);
    }
    const combined = new Uint8Array(this.coalesceBytes);
    let pos = 0;
    for (let i = 0; i < count; i++) {
      const frame = this.coalesceFrames[i];
      combined.set(frame, pos);
      pos += frame.length;
      this.coalesceFrames[i] = EMPTY_BYTES;
    }
    this.coalesceFrames.length = 0;
    this.coalesceBytes = 0;
    this.coalesceSocket = null;
    return this.writeImmediate(socket, combined);
  }

  private flushCoalescedOnMicrotask(): void {
    this.flushScheduled = false;
    const socket = this.coalesceSocket;
    if (!socket || this.coalesceFrames.length === 0) return;
    if (!this.flushCoalesced(socket)) {
      this.onFlushError?.(socket);
    }
  }

  /**
   * Flush as much of the pending queue as the socket accepts.
   * Call from the socket's `drain` handler or right before `socket.end()`.
   * Stops at the first short write, leaving the remainder queued for the next drain.
   */
  flush(socket: WritableSocket): boolean {
    while (this.head < this.pending.length) {
      const chunk = this.pending[this.head];
      const view = this.offset > 0 ? chunk.subarray(this.offset) : chunk;

      let written: number;
      try {
        written = socket.write(view);
      } catch {
        return false;
      }

      if (written < 0) return false;
      if (written === 0) {
        // Socket is still backpressured; wait for the next drain.
        return true;
      }

      if (written < view.length) {
        // Still backpressured: advance offset within the current chunk.
        this.offset += written;
        this.queuedBytes -= written;
        return true;
      }

      // Whole chunk flushed.
      this.queuedBytes -= view.length;
      this.pending[this.head] = EMPTY_BYTES;
      this.head++;
      this.offset = 0;
      if (this.head >= this.pending.length) {
        this.pending.length = 0;
        this.head = 0;
      } else if (this.head >= 64 && this.head * 2 >= this.pending.length) {
        this.pending = this.pending.slice(this.head);
        this.head = 0;
      }
    }
    if (this.coalesceFrames.length > 0) {
      return this.flushCoalesced(socket);
    }
    return true;
  }

  /** Number of bytes still buffered awaiting drain or coalesced flush. */
  get bytesQueued(): number {
    return this.queuedBytes + this.coalesceBytes;
  }

  /** Whether there is unwritten data awaiting drain or coalesced flush. */
  get hasPending(): boolean {
    return this.head < this.pending.length || this.coalesceBytes > 0;
  }

  /** Drop all buffered data (e.g. on close). */
  clear(): void {
    this.pending = [];
    this.head = 0;
    this.offset = 0;
    this.queuedBytes = 0;
    this.coalesceFrames = [];
    this.coalesceBytes = 0;
    this.coalesceSocket = null;
  }
}
