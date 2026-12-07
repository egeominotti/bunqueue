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
interface WritableSocket {
  write(data: Uint8Array): number;
}

/** Per-socket pending write state. Stored on `socket.data`. */
export class SocketWriteQueue {
  /** Buffered chunks waiting to be (re)written, in order. */
  private pending: Uint8Array[] = [];
  /** Head index into pending (avoids O(n) Array.shift() under backpressure). */
  private head = 0;
  /** Byte offset into pending[head] already written by a short write. */
  private offset = 0;
  /** Total queued bytes (for bounds / observability). */
  private queuedBytes = 0;
  /** Max queued bytes before the queue reports over-budget (0 = unbounded). */
  private readonly maxBytes: number;

  /**
   * @param maxBytes Soft cap on buffered bytes. When `bytesQueued` exceeds this,
   *   `isOverBudget` becomes true and the owner should drop the connection
   *   (bounds write-side memory for a client that stopped reading). 0 disables.
   */
  constructor(maxBytes = 0) {
    this.maxBytes = maxBytes > 0 ? maxBytes : 0;
  }

  /**
   * True once the buffered byte count exceeds the configured cap. The owner is
   * expected to terminate the connection and `clear()` the queue.
   */
  get isOverBudget(): boolean {
    return this.maxBytes > 0 && this.queuedBytes > this.maxBytes;
  }

  /**
   * Enqueue `data` for delivery on `socket`, preserving order.
   * Returns false if the socket appears closed (write threw / returned < 0).
   */
  write(socket: WritableSocket, data: Uint8Array): boolean {
    if (data.length === 0) return true;

    // If a tail is already pending, do NOT write ahead of it — append and wait
    // for drain to flush in order.
    if (this.head < this.pending.length) {
      const queued = detachIfOversized(data);
      this.pending.push(queued);
      this.queuedBytes += queued.length;
      return true;
    }

    let written: number;
    try {
      written = socket.write(data);
    } catch {
      return false;
    }

    if (written < 0) {
      // Socket closed.
      return false;
    }

    if (written < data.length) {
      // Short write: buffer the unwritten tail; flush on drain.
      const tail = detachIfOversized(data.subarray(written));
      this.pending.push(tail);
      this.queuedBytes += tail.length;
    }
    return true;
  }

  /**
   * Flush as much of the pending queue as the socket accepts.
   * Call from the socket's `drain` handler. Stops at the first short write,
   * leaving the remainder queued for the next drain.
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
    return true;
  }

  /** Number of bytes still buffered awaiting drain. */
  get bytesQueued(): number {
    return this.queuedBytes;
  }

  /** Whether there is unwritten data awaiting drain. */
  get hasPending(): boolean {
    return this.head < this.pending.length;
  }

  /** Drop all buffered data (e.g. on close). */
  clear(): void {
    this.pending = [];
    this.head = 0;
    this.offset = 0;
    this.queuedBytes = 0;
  }
}
