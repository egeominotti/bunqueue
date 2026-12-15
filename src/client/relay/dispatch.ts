/**
 * Portable Relay endpoint registry, payload serialization, and strict retained-before-live ordering.
 * Runtime-agnostic (zero bun:* or DOM globals).
 */

import type {
  RelayListener,
  RelayLocalMessageEvent,
  RelayMessage,
  RelayRetainedMessage,
} from '../../domain/types/relay';

export interface LocalRelayEndpoint {
  readonly id: string;
  readonly pattern: string;
  readonly listener: RelayListener<unknown>;
  active: boolean;
  committed: boolean;
  readyForLive: boolean;
  readonly bufferedLive: RelayMessage<unknown>[];
}

function parseRelayMid(mid: string): { ts: number; seq: number } | null {
  const dash = mid.indexOf('-');
  if (dash <= 0 || dash === mid.length - 1 || mid.indexOf('-', dash + 1) !== -1) return null;
  const ts = Number(mid.slice(0, dash));
  const seq = Number(mid.slice(dash + 1));
  if (!Number.isSafeInteger(ts) || !Number.isSafeInteger(seq) || ts < 0 || seq < 0) return null;
  return { ts, seq };
}

export function compareRelayMid(a: string, b: string): number {
  const pa = parseRelayMid(a);
  const pb = parseRelayMid(b);
  if (pa && pb) {
    if (pa.ts !== pb.ts) return pa.ts < pb.ts ? -1 : 1;
    if (pa.seq !== pb.seq) return pa.seq < pb.seq ? -1 : 1;
    return 0;
  }
  return a < b ? -1 : a > b ? 1 : 0;
}

export function generateRelayNodeId(): string {
  const randomUUID = (globalThis as { crypto?: { randomUUID?: () => string } }).crypto?.randomUUID;
  if (typeof randomUUID === 'function') return randomUUID.call(globalThis.crypto);
  const hex = () =>
    Math.floor((1 + Math.random()) * 0x10000)
      .toString(16)
      .slice(1);
  return `${hex()}${hex()}-${hex()}-4${hex().slice(1)}-${((8 + Math.floor(Math.random() * 4)) & 0xf).toString(16)}${hex().slice(1)}-${hex()}${hex()}${hex()}`;
}

export function serializeRelayData(data: unknown): string {
  const serialized = data === undefined ? 'null' : JSON.stringify(data);
  if (typeof serialized !== 'string') {
    throw new TypeError('Relay publish data must be JSON-serializable');
  }
  return serialized;
}

export function deserializeRelayData(raw: string): unknown {
  try {
    return JSON.parse(raw);
  } catch {
    return raw;
  }
}

async function invokeIsolated(
  listener: RelayListener<unknown>,
  message: RelayMessage<unknown>,
  onError: (err: Error) => void
): Promise<void> {
  try {
    await listener(message);
  } catch (err) {
    try {
      onError(err instanceof Error ? err : new Error(String(err)));
    } catch {
      // Never let a throwing user 'error' listener poison delivery.
    }
  }
}

export class RelayEndpointRegistry {
  private readonly endpoints = new Map<string, LocalRelayEndpoint>();
  private counter = 0;

  beginSubscribe<T>(pattern: string, listener: RelayListener<T>): LocalRelayEndpoint {
    const id = `ep-${++this.counter}`;
    const endpoint: LocalRelayEndpoint = {
      id,
      pattern,
      listener: listener as RelayListener<unknown>,
      active: true,
      committed: false,
      readyForLive: false,
      bufferedLive: [],
    };
    this.endpoints.set(id, endpoint);
    return endpoint;
  }

  abortSubscribe(endpoint: LocalRelayEndpoint): void {
    endpoint.active = false;
    endpoint.bufferedLive.length = 0;
    this.endpoints.delete(endpoint.id);
  }

  async finishSubscribe(
    endpoint: LocalRelayEndpoint,
    retained: RelayRetainedMessage | null,
    onError: (err: Error) => void
  ): Promise<void> {
    if (!endpoint.active) {
      endpoint.bufferedLive.length = 0;
      this.endpoints.delete(endpoint.id);
      return;
    }
    endpoint.committed = true;

    if (retained !== null) {
      const retainedMsg: RelayMessage<unknown> = {
        topic: endpoint.pattern,
        data: deserializeRelayData(retained.data),
        mid: retained.mid,
        ts: retained.ts,
        retained: true,
      };
      await invokeIsolated(endpoint.listener, retainedMsg, onError);
    }

    while (endpoint.active && endpoint.bufferedLive.length > 0) {
      const next = endpoint.bufferedLive.shift()!;
      if (retained && compareRelayMid(next.mid, retained.mid) <= 0) continue;
      await invokeIsolated(endpoint.listener, next, onError);
    }

    if (endpoint.active) endpoint.readyForLive = true;
    else endpoint.bufferedLive.length = 0;
  }

  unsubscribe(endpoint: LocalRelayEndpoint): void {
    endpoint.active = false;
    endpoint.bufferedLive.length = 0;
    this.endpoints.delete(endpoint.id);
  }

  async dispatch(event: RelayLocalMessageEvent, onError: (err: Error) => void): Promise<void> {
    const decoded = deserializeRelayData(event.message.data);
    const liveMessage: RelayMessage<unknown> = {
      topic: event.message.topic,
      data: decoded,
      mid: event.message.mid,
      ts: event.message.ts,
      retained: false,
    };
    for (const epId of event.endpointIds) {
      const endpoint = this.endpoints.get(epId);
      if (!endpoint || !endpoint.active) continue;
      if (!endpoint.readyForLive) {
        endpoint.bufferedLive.push(liveMessage);
        continue;
      }
      await invokeIsolated(endpoint.listener, liveMessage, onError);
    }
  }

  listActive(): ReadonlyArray<{ readonly id: string; readonly pattern: string }> {
    const active: Array<{ readonly id: string; readonly pattern: string }> = [];
    for (const ep of this.endpoints.values()) {
      if (ep.active && ep.committed) active.push({ id: ep.id, pattern: ep.pattern });
    }
    return active;
  }

  clearAll(): void {
    for (const ep of this.endpoints.values()) {
      ep.active = false;
      ep.bufferedLive.length = 0;
    }
    this.endpoints.clear();
  }
}
