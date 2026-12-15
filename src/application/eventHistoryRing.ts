import type { JobEvent } from '../domain/types/queue';

export interface BufferedJobEvent {
  readonly id: string;
  readonly event: JobEvent & { readonly eventId?: string };
}

export interface EventRingEntry extends BufferedJobEvent {
  readonly ts: number;
  readonly seq: number;
}

export interface ParsedEventCursor {
  readonly ts: number | null;
  readonly seq: number;
}

/** Parse `<ts>-<seq>` or bare numeric `<seq>` event cursor; returns null for malformed values. */
export function parseEventId(value: string): ParsedEventCursor | null {
  const dash = /^(\d+)-(\d+)$/.exec(value);
  if (dash) {
    const ts = Number(dash[1]);
    const seq = Number(dash[2]);
    return Number.isSafeInteger(ts) && Number.isSafeInteger(seq) ? { ts, seq } : null;
  }
  if (/^\d+$/.test(value)) {
    const seq = Number(value);
    return Number.isSafeInteger(seq) ? { ts: null, seq } : null;
  }
  return null;
}

/** Fixed-capacity per-queue event ring buffer for bounded `lastEventId` replay. */
export class QueueEventRing {
  private buf: Array<EventRingEntry | undefined>;
  private head = 0;
  private count = 0;

  constructor(private cap: number) {
    this.buf = new Array(cap);
  }

  push(entry: EventRingEntry): void {
    if (this.cap <= 0) return;
    if (this.count < this.cap) {
      this.buf[(this.head + this.count) % this.cap] = entry;
      this.count++;
    } else {
      this.buf[this.head] = entry;
      this.head = (this.head + 1) % this.cap;
    }
  }

  resize(newCap: number): void {
    const kept = this.snapshot().slice(-newCap);
    this.cap = newCap;
    this.buf = new Array(newCap);
    this.head = 0;
    this.count = 0;
    for (const entry of kept) this.push(entry);
  }

  snapshot(): EventRingEntry[] {
    const out: EventRingEntry[] = new Array(this.count);
    for (let i = 0; i < this.count; i++) out[i] = this.buf[(this.head + i) % this.cap]!;
    return out;
  }
}
