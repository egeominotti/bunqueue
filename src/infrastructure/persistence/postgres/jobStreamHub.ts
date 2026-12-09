/** Lazy cross-broker PostgreSQL LISTEN/NOTIFY + pre-done final flush hub for job streams. */

import type { SQL } from 'bun';
import { jobId } from '../../../domain/types/job';
import { EventType, type JobEvent } from '../../../domain/types/queue';
import {
  normalizeAfterSeq,
  type JobStreamEndEvent,
  type JobStreamResult,
  type JobStreamSubscriber,
} from '../../../domain/types/jobStream';
import { safeInterval, type SafeTimer } from '../../../shared/timers';
import type { PostgresContext } from './context';
import { POSTGRES_JOB_STREAM_CHANNEL } from './jobStreamSchema';
import { getPostgresJobStream } from './jobStreams';

const FALLBACK_POLL_MS = 250;

interface LocalJobStreamSub {
  readonly subscriber: JobStreamSubscriber;
  lastSentSeq: number;
  detached: boolean;
}

interface TerminalHint {
  readonly fallbackState: string;
  readonly result?: unknown;
  readonly error?: string;
}

export class PostgresJobStreamHub {
  private readonly subsByJob = new Map<string, Set<LocalJobStreamSub>>();
  private readonly inflightFlushes = new Map<string, Promise<void>>();
  private readonly rerunFlush = new Set<string>();
  private readonly pendingTerminalHints = new Map<string, TerminalHint>();
  private listenSub: SQL.ListenSubscription | null = null;
  private listenStarting: Promise<void> | null = null;
  private pollTimer: SafeTimer | null = null;
  private closed = false;

  constructor(private readonly ctx: PostgresContext) {}

  async subscribe(
    rawId: string,
    afterSeq: number | undefined,
    subscriber: JobStreamSubscriber
  ): Promise<{ readonly snapshot: JobStreamResult; readonly unsubscribe: () => void }> {
    if (this.closed) {
      return {
        snapshot: { chunks: [], closed: true, state: 'unknown', truncated: false },
        unsubscribe: () => undefined,
      };
    }
    const normalizedAfter = normalizeAfterSeq(afterSeq);
    const local: LocalJobStreamSub = {
      subscriber,
      lastSentSeq: normalizedAfter,
      detached: false,
    };

    let set = this.subsByJob.get(rawId);
    if (!set) {
      set = new Set<LocalJobStreamSub>();
      this.subsByJob.set(rawId, set);
    }
    set.add(local);

    const unsubscribe = () => {
      if (local.detached) return;
      local.detached = true;
      const current = this.subsByJob.get(rawId);
      if (current) {
        current.delete(local);
        if (current.size === 0) this.subsByJob.delete(rawId);
      }
      if (this.subsByJob.size === 0) void this.stopListening();
    };

    try {
      // Ensure LISTEN is active BEFORE reading snapshot so no chunk between snapshot and live is lost.
      await this.ensureListening();
      if (local.detached || this.closed) {
        unsubscribe();
        return {
          snapshot: { chunks: [], closed: true, state: 'unknown', truncated: false },
          unsubscribe: () => undefined,
        };
      }
      const snapshot = await getPostgresJobStream(this.ctx, jobId(rawId), normalizedAfter);
      if (snapshot.chunks.length > 0) {
        local.lastSentSeq = Math.max(
          local.lastSentSeq,
          snapshot.chunks[snapshot.chunks.length - 1].seq
        );
      }
      if (snapshot.closed) unsubscribe();
      return { snapshot, unsubscribe };
    } catch (err) {
      unsubscribe();
      throw err;
    }
  }

  notifyLocal(rawId: string): void {
    if (!this.closed && this.subsByJob.has(rawId)) {
      void this.flushJob(rawId);
    }
  }

  onLifecycleEvent(event: JobEvent): void {
    if (this.closed) return;
    const rawId = String(event.jobId);
    if (!rawId || !this.subsByJob.has(rawId)) return;
    if (
      event.eventType === EventType.Completed ||
      event.eventType === EventType.Removed ||
      (event.eventType === EventType.Failed && event.terminal !== false)
    ) {
      // Final PG read before done guarantees zero lost chunks committed before ACK.
      void this.flushJob(rawId, {
        fallbackState:
          event.eventType === EventType.Completed
            ? 'completed'
            : event.eventType === EventType.Failed
              ? 'failed'
              : 'unknown',
        result: event.data,
        error: event.error,
      });
    }
  }

  onQueueInvalidated(): void {
    if (this.closed || this.subsByJob.size === 0) return;
    for (const rawId of [...this.subsByJob.keys()]) {
      void this.flushJob(rawId);
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    for (const [rawId, subs] of [...this.subsByJob]) {
      const done: JobStreamEndEvent = { type: 'done', jobId: rawId, state: 'unknown' };
      for (const sub of [...subs]) {
        sub.detached = true;
        try {
          sub.subscriber.onDone(done);
        } catch {
          // Listener isolation on shutdown.
        }
      }
    }
    this.subsByJob.clear();
    await this.stopListening();
  }

  private async ensureListening(): Promise<void> {
    if (this.closed) return;
    if (this.listenSub) return;
    if (this.listenStarting) return this.listenStarting;

    const start = (async () => {
      const sub = await this.ctx.sql.listen(
        POSTGRES_JOB_STREAM_CHANNEL,
        (payload) => this.handleNotify(payload),
        () => this.onQueueInvalidated()
      );
      if (this.closed || this.subsByJob.size === 0) {
        await sub.unlisten().catch(() => undefined);
        return;
      }
      this.listenSub = sub;
      this.pollTimer ??= safeInterval(() => {
        if (this.closed || this.subsByJob.size === 0) return;
        for (const rawId of [...this.subsByJob.keys()]) {
          void this.flushJob(rawId);
        }
      }, FALLBACK_POLL_MS);
    })();
    this.listenStarting = start;
    try {
      await start;
    } finally {
      if (this.listenStarting === start) this.listenStarting = null;
    }
  }

  private async stopListening(): Promise<void> {
    this.pollTimer?.clear();
    this.pollTimer = null;
    const sub = this.listenSub;
    this.listenSub = null;
    if (sub) await sub.unlisten().catch(() => undefined);
  }

  private handleNotify(payload: string): void {
    try {
      const parsed = JSON.parse(payload) as { namespace?: string; jobId?: string };
      if (parsed.namespace !== this.ctx.config.namespace) return;
      if (parsed.jobId && this.subsByJob.has(parsed.jobId)) {
        void this.flushJob(parsed.jobId);
      }
    } catch {
      this.onQueueInvalidated();
    }
  }

  private flushJob(rawId: string, terminalHint?: TerminalHint): Promise<void> {
    if (terminalHint) this.pendingTerminalHints.set(rawId, terminalHint);
    if (this.inflightFlushes.has(rawId)) {
      this.rerunFlush.add(rawId);
      return this.inflightFlushes.get(rawId)!;
    }
    const run = (async () => {
      try {
        while (!this.closed) {
          this.rerunFlush.delete(rawId);
          const hint = this.pendingTerminalHints.get(rawId);
          const subs = this.subsByJob.get(rawId);
          if (!subs || subs.size === 0) {
            this.pendingTerminalHints.delete(rawId);
            return;
          }

          let minCursor = Number.MAX_SAFE_INTEGER;
          for (const sub of subs) {
            if (!sub.detached && sub.lastSentSeq < minCursor) minCursor = sub.lastSentSeq;
          }
          if (minCursor === Number.MAX_SAFE_INTEGER) return;

          const result = await getPostgresJobStream(this.ctx, jobId(rawId), minCursor);
          const activeSubs = this.subsByJob.get(rawId);
          if (!activeSubs || activeSubs.size === 0) {
            this.pendingTerminalHints.delete(rawId);
            return;
          }

          for (const chunk of result.chunks) {
            for (const sub of [...activeSubs]) {
              if (sub.detached || chunk.seq <= sub.lastSentSeq) continue;
              sub.lastSentSeq = chunk.seq;
              try {
                sub.subscriber.onChunk(chunk);
              } catch {
                // Listener isolation.
              }
            }
          }

          if (result.closed || hint) {
            this.pendingTerminalHints.delete(rawId);
            const done: JobStreamEndEvent = {
              type: 'done',
              jobId: rawId,
              state: result.closed ? (result.state ?? 'unknown') : hint!.fallbackState,
              ...(result.result !== undefined
                ? { result: result.result }
                : hint?.result !== undefined
                  ? { result: hint.result }
                  : {}),
              ...(result.error !== undefined
                ? { error: result.error }
                : hint?.error !== undefined
                  ? { error: hint.error }
                  : {}),
              ...(result.truncated && { truncated: true }),
            };
            this.subsByJob.delete(rawId);
            for (const sub of [...activeSubs]) {
              if (sub.detached) continue;
              sub.detached = true;
              try {
                sub.subscriber.onDone(done);
              } catch {
                // Listener isolation.
              }
            }
            if (this.subsByJob.size === 0) void this.stopListening();
            return;
          }

          if (!this.rerunFlush.has(rawId)) return;
        }
      } catch {
        // Transient PG read error: next NOTIFY or 250ms poll tick retries cleanly.
      } finally {
        this.inflightFlushes.delete(rawId);
      }
    })();
    this.inflightFlushes.set(rawId, run);
    return run;
  }
}
