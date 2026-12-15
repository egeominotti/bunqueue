export const MAX_FRAME_SIZE = 64 * 1024 * 1024;

export class FrameSizeError extends Error {
  constructor(
    public readonly requestedSize: number,
    public readonly maxSize: number
  ) {
    super(`Frame size ${requestedSize} exceeds maximum allowed size ${maxSize}`);
    this.name = 'FrameSizeError';
  }
}

const HAS_BUFFER = typeof Buffer !== 'undefined';
const EMPTY = new Uint8Array(0);

function allocParserBuf(size: number): Uint8Array {
  return HAS_BUFFER ? Buffer.allocUnsafeSlow(size) : new Uint8Array(size);
}

export class FrameParser {
  /** Backing storage; bytes [start, end) are the unparsed tail of the stream. */
  private buffer: Uint8Array = EMPTY;
  private start = 0;
  private end = 0;
  private maxFrameSize: number;

  constructor(maxFrameSize: number = MAX_FRAME_SIZE) {
    this.maxFrameSize = maxFrameSize;
  }

  /** Update the maximum allowed frame size (e.g. raising after TCP Auth succeeds). */
  setMaxFrameSize(maxFrameSize: number): void {
    this.maxFrameSize = maxFrameSize;
  }

  addData(chunk: Uint8Array): Uint8Array[] {
    // With nothing pending, parse straight from the chunk instead of copying it first.
    const direct = this.start === this.end;
    if (!direct) this.append(chunk);
    const source = direct ? chunk : this.buffer;
    const limit = direct ? chunk.length : this.end;
    let offset = direct ? 0 : this.start;

    const frames: Uint8Array[] = [];
    while (limit - offset >= 4) {
      const length =
        ((source[offset] << 24) |
          (source[offset + 1] << 16) |
          (source[offset + 2] << 8) |
          source[offset + 3]) >>>
        0;

      if (length > this.maxFrameSize) {
        this.clear();
        throw new FrameSizeError(length, this.maxFrameSize);
      }
      if (limit - offset < 4 + length) break;
      const copy = new Uint8Array(length);
      copy.set(source.subarray(offset + 4, offset + 4 + length));
      frames.push(copy);
      offset += 4 + length;
    }

    if (direct) {
      this.start = 0;
      this.end = 0;
      if (offset < limit) this.append(chunk.subarray(offset));
    } else if (offset >= limit) {
      this.clear();
    } else {
      this.start = offset;
      this.shrinkIfOversized();
    }
    return frames;
  }

  /**
   * Zero-copy, zero-subarray frame span iteration for callers that decode synchronously
   * from `[start, end)` bounds (e.g. `decodeTcpCommandSpan`).
   * Returning `false` from `onFrame` stops iteration immediately.
   */
  forEachFrameSpan(
    chunk: Uint8Array,
    onFrame: (buf: Uint8Array, start: number, end: number) => void | boolean
  ): void {
    const direct = this.start === this.end;
    if (!direct) this.append(chunk);
    const source = direct ? chunk : this.buffer;
    const limit = direct ? chunk.length : this.end;
    let offset = direct ? 0 : this.start;
    let aborted = false;

    try {
      while (limit - offset >= 4) {
        const length =
          ((source[offset] << 24) |
            (source[offset + 1] << 16) |
            (source[offset + 2] << 8) |
            source[offset + 3]) >>>
          0;

        if (length > this.maxFrameSize) {
          aborted = true;
          this.clear();
          throw new FrameSizeError(length, this.maxFrameSize);
        }
        if (limit - offset < 4 + length) break;
        const payloadStart = offset + 4;
        const payloadEnd = payloadStart + length;
        offset = payloadEnd;
        if (onFrame(source, payloadStart, payloadEnd) === false) {
          aborted = true;
          this.clear();
          return;
        }
      }
    } finally {
      if (!aborted) {
        if (direct) {
          this.start = 0;
          this.end = 0;
          if (offset < limit) this.append(chunk.subarray(offset));
        } else if (this.buffer === source) {
          if (offset >= limit) {
            this.clear();
          } else {
            this.start = offset;
            this.shrinkIfOversized();
          }
        }
      }
    }
  }

  /**
   * Zero-copy frame iteration for callers that decode synchronously (e.g.
   * `decodeMessagePack` / `decodeTcpCommand`, which copy binary and raw spans).
   * Returning `false` from `onFrame` stops iteration immediately.
   */
  forEachFrame(chunk: Uint8Array, onFrame: (frame: Uint8Array) => void | boolean): void {
    this.forEachFrameSpan(chunk, (buf, start, end) => onFrame(buf.subarray(start, end)));
  }

  get bufferedBytes(): number {
    return this.end - this.start;
  }

  get hasPartialFrame(): boolean {
    return this.end > this.start;
  }

  clear(): void {
    this.buffer = EMPTY;
    this.start = 0;
    this.end = 0;
  }

  /**
   * Append with amortized O(1) growth by doubling. Growth follows bytes actually
   * received, never a length announced in a header, so a peer cannot make the parser
   * reserve a large buffer before sending the data.
   */
  private append(data: Uint8Array): void {
    const pending = this.end - this.start;
    const needed = pending + data.length;
    if (this.end + data.length > this.buffer.length) {
      if (needed <= this.buffer.length) {
        this.buffer.copyWithin(0, this.start, this.end);
      } else {
        const cap = this.maxFrameSize + 4;
        const doubled = Math.max(needed, this.buffer.length * 2, 4096);
        const nextSize = needed <= cap ? Math.min(doubled, cap) : needed;
        const next = allocParserBuf(nextSize);
        next.set(this.buffer.subarray(this.start, this.end));
        this.buffer = next;
      }
      this.start = 0;
      this.end = pending;
    }
    this.buffer.set(data, this.end);
    this.end += data.length;
  }

  /** After a large frame, keep only the pending tail instead of the whole grown buffer. */
  private shrinkIfOversized(): void {
    const pending = this.end - this.start;
    if (this.buffer.length <= 65_536 || pending * 4 >= this.buffer.length) return;
    const next = allocParserBuf(pending);
    next.set(this.buffer.subarray(this.start, this.end));
    this.buffer = next;
    this.start = 0;
    this.end = pending;
  }

  static frame(data: Uint8Array): Uint8Array {
    const frame = new Uint8Array(4 + data.length);
    frame[0] = (data.length >> 24) & 0xff;
    frame[1] = (data.length >> 16) & 0xff;
    frame[2] = (data.length >> 8) & 0xff;
    frame[3] = data.length & 0xff;
    frame.set(data, 4);
    return frame;
  }
}
