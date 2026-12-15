/** Cross-broker PostgreSQL LISTEN/NOTIFY + 250ms fallback poll hub for Relay inboxes. */

import type { SQL } from 'bun';
import { validateNonNegativeInt } from '../../../domain/relay/topicMatcher';
import type { RelayInboxEntry } from '../../../domain/types/relay';
import { safeInterval, type SafeTimer } from '../../../shared/timers';
import type { PostgresContext } from './context';
import { ackPostgresRelayInbox } from './relay';
import { readPostgresRelayInboxBatch } from './relayMaintenance';
import { POSTGRES_RELAY_CHANNEL } from './relaySchema';

const FALLBACK_POLL_MS = 250;
const DRAIN_BATCH_LIMIT = 500;

export interface PostgresRelayEntryMeta {
  readonly backlog: number;
  readonly dropped: number;
}

export type PostgresRelayEntryHandler = (
  entry: RelayInboxEntry,
  meta: PostgresRelayEntryMeta
) => void | Promise<void>;

export interface PostgresRelaySubscribeOptions {
  afterSeq?: number;
  autoAck?: boolean;
  onNodeRemoved?: () => void;
}

interface LocalRelayNodeSub {
  readonly relayNamespace: string;
  readonly nodeId: string;
  readonly handler: PostgresRelayEntryHandler;
  readonly autoAck: boolean;
  readonly onNodeRemoved?: () => void;
  lastSentSeq: number;
  detached: boolean;
}

function makeSubKey(relayNamespace: string, nodeId: string): string {
  return `${relayNamespace}\0${nodeId}`;
}

export class PostgresRelayHub {
  private readonly subsByKey = new Map<string, Set<LocalRelayNodeSub>>();
  private readonly inflightFlushes = new Map<string, Promise<void>>();
  private readonly rerunFlush = new Set<string>();
  private listenSub: SQL.ListenSubscription | null = null;
  private listenStarting: Promise<void> | null = null;
  private pollTimer: SafeTimer | null = null;
  private closed = false;

  constructor(private readonly ctx: PostgresContext) {}

  async subscribeNode(
    relayNamespace: string,
    nodeId: string,
    onEntry: PostgresRelayEntryHandler,
    options?: PostgresRelaySubscribeOptions
  ): Promise<{ readonly initialEntries: RelayInboxEntry[]; readonly unsubscribe: () => void }> {
    if (this.closed) {
      return { initialEntries: [], unsubscribe: () => undefined };
    }
    if (options?.afterSeq !== undefined) validateNonNegativeInt(options.afterSeq, 'afterSeq');
    const key = makeSubKey(relayNamespace, nodeId);
    const initialEntries: RelayInboxEntry[] = [];
    let capturingInitial = true;

    const local: LocalRelayNodeSub = {
      relayNamespace,
      nodeId,
      handler: (entry, meta) => {
        if (capturingInitial) initialEntries.push(entry);
        return onEntry(entry, meta);
      },
      autoAck: Boolean(options?.autoAck),
      onNodeRemoved: options?.onNodeRemoved,
      lastSentSeq: Math.max(0, Math.floor(options?.afterSeq ?? 0)),
      detached: false,
    };

    let set = this.subsByKey.get(key);
    if (!set) {
      set = new Set<LocalRelayNodeSub>();
      this.subsByKey.set(key, set);
    }
    set.add(local);

    const unsubscribe = () => {
      if (local.detached) return;
      local.detached = true;
      const current = this.subsByKey.get(key);
      if (current) {
        current.delete(local);
        if (current.size === 0) this.subsByKey.delete(key);
      }
      if (this.subsByKey.size === 0) void this.stopListening();
    };

    try {
      // Arm LISTEN strictly BEFORE initial inbox drain so zero cross-broker publishes are missed.
      await this.ensureListening();
      if (local.detached || this.closed) {
        unsubscribe();
        return { initialEntries: [], unsubscribe: () => undefined };
      }
      await this.flushKey(key, relayNamespace, nodeId);
      capturingInitial = false;
      return { initialEntries, unsubscribe };
    } catch (err) {
      capturingInitial = false;
      unsubscribe();
      throw err;
    }
  }

  notifyLocal(relayNamespace: string, nodeId: string): void {
    if (this.closed) return;
    const key = makeSubKey(relayNamespace, nodeId);
    if (this.subsByKey.has(key)) void this.flushKey(key, relayNamespace, nodeId);
  }

  evictNode(relayNamespace: string, nodeId: string): void {
    const key = makeSubKey(relayNamespace, nodeId);
    const existing = this.subsByKey.get(key);
    if (!existing) return;
    this.subsByKey.delete(key);
    const detached = [...existing];
    for (const sub of detached) sub.detached = true;
    if (this.subsByKey.size === 0) void this.stopListening();
    for (const sub of detached) {
      if (!sub.onNodeRemoved) continue;
      try {
        sub.onNodeRemoved();
      } catch {
        // Listener isolation.
      }
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    for (const subs of this.subsByKey.values()) {
      for (const sub of subs) sub.detached = true;
    }
    this.subsByKey.clear();
    await this.stopListening();
  }

  private async ensureListening(): Promise<void> {
    if (this.closed || this.listenSub) return;
    if (this.listenStarting) return this.listenStarting;

    const start = (async () => {
      const sub = await this.ctx.sql.listen(
        POSTGRES_RELAY_CHANNEL,
        (payload) => this.handleNotify(payload),
        () => this.flushAll()
      );
      if (this.closed || this.subsByKey.size === 0) {
        await sub.unlisten().catch(() => undefined);
        return;
      }
      this.listenSub = sub;
      this.pollTimer ??= safeInterval(() => this.flushAll(), FALLBACK_POLL_MS);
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

  private flushAll(): void {
    if (this.closed || this.subsByKey.size === 0) return;
    for (const [key, subs] of [...this.subsByKey]) {
      const first = subs.values().next().value;
      if (first) void this.flushKey(key, first.relayNamespace, first.nodeId);
    }
  }

  private flushRelayNamespace(relayNamespace: string): void {
    if (this.closed || this.subsByKey.size === 0) return;
    for (const [key, subs] of [...this.subsByKey]) {
      const first = subs.values().next().value;
      if (first && first.relayNamespace === relayNamespace) {
        void this.flushKey(key, first.relayNamespace, first.nodeId);
      }
    }
  }

  private handleNotify(payload: string): void {
    try {
      const parsed = JSON.parse(payload) as {
        namespace?: string;
        relayNamespace?: string;
        nodeIds?: string[];
        broadcast?: boolean;
      };
      if (parsed.namespace !== undefined && parsed.namespace !== this.ctx.config.namespace) return;
      if (parsed.broadcast || !parsed.relayNamespace || !Array.isArray(parsed.nodeIds)) {
        if (parsed.relayNamespace) this.flushRelayNamespace(parsed.relayNamespace);
        else this.flushAll();
        return;
      }
      for (const nodeId of parsed.nodeIds) {
        const key = makeSubKey(parsed.relayNamespace, nodeId);
        if (this.subsByKey.has(key)) void this.flushKey(key, parsed.relayNamespace, nodeId);
      }
    } catch {
      this.flushAll();
    }
  }

  private flushKey(key: string, relayNamespace: string, nodeId: string): Promise<void> {
    if (this.inflightFlushes.has(key)) {
      this.rerunFlush.add(key);
      return this.inflightFlushes.get(key)!;
    }
    const run = (async () => {
      try {
        while (!this.closed) {
          this.rerunFlush.delete(key);
          const subs = this.subsByKey.get(key);
          if (!subs || subs.size === 0) return;

          let minCursor = Number.MAX_SAFE_INTEGER;
          for (const sub of subs) {
            if (!sub.detached && sub.lastSentSeq < minCursor) minCursor = sub.lastSentSeq;
          }
          if (minCursor === Number.MAX_SAFE_INTEGER) return;

          const batch = await readPostgresRelayInboxBatch(
            this.ctx,
            relayNamespace,
            nodeId,
            minCursor,
            DRAIN_BATCH_LIMIT
          );
          if (!batch.nodeExists) {
            this.evictNode(relayNamespace, nodeId);
            return;
          }
          const activeSubs = this.subsByKey.get(key);
          if (!activeSubs || activeSubs.size === 0) return;

          const meta: PostgresRelayEntryMeta = { backlog: batch.backlog, dropped: batch.dropped };
          let ackCandidate = 0;
          for (const entry of batch.entries) {
            for (const sub of [...activeSubs]) {
              if (sub.detached || entry.seq <= sub.lastSentSeq) continue;
              sub.lastSentSeq = entry.seq;
              if (sub.autoAck && entry.seq > ackCandidate) ackCandidate = entry.seq;
              try {
                const res = sub.handler(entry, meta);
                if (res && typeof (res as Promise<unknown>).catch === 'function') {
                  (res as Promise<unknown>).catch(() => undefined);
                }
              } catch {
                // Listener isolation.
              }
            }
          }

          if (ackCandidate > 0) {
            await ackPostgresRelayInbox(this.ctx, relayNamespace, nodeId, ackCandidate).catch(
              () => undefined
            );
          }

          if (batch.entries.length >= DRAIN_BATCH_LIMIT) continue;
          if (!this.rerunFlush.has(key)) return;
        }
      } catch {
        // Transient PG read error: next NOTIFY or 250ms poll tick retries cleanly.
      } finally {
        this.inflightFlushes.delete(key);
      }
    })();
    this.inflightFlushes.set(key, run);
    return run;
  }
}
