import { afterEach, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { RelayManager } from '../src/application/relayManager';
import {
  isWildcardPattern,
  matchRelayTopic,
  validateRelayId,
  validateRelayPattern,
  validateRelayTopic,
} from '../src/domain/relay/topicMatcher';
import {
  DEFAULT_RELAY_BLOCK_TIMEOUT_MS,
  DEFAULT_RELAY_INBOX_MAX_LENGTH,
  DEFAULT_RELAY_LEASE_DURATION_MS,
  DEFAULT_RELAY_MAX_MESSAGE_SIZE,
  DEFAULT_RELAY_NAMESPACE,
  RelayError,
  RelayErrorCode,
  resolveRelayDefaults,
  type RelayMessage,
} from '../src/domain/types/relay';
import { SCHEMA_VERSION } from '../src/infrastructure/persistence/schema';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';

const tempDirs: string[] = [];

function makeTempDbPath(label: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bunqueue-relay-${label}-`));
  tempDirs.push(dir);
  return join(dir, 'relay.db');
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('Relay types, defaults, and error codes', () => {
  test('exposes exact BullMQ v6.7.14 error codes and defaults', () => {
    expect(RelayErrorCode.InvalidTopic).toBe(-1);
    expect(RelayErrorCode.InvalidPattern).toBe(-2);
    expect(RelayErrorCode.NodeNotRegistered).toBe(-3);
    expect(RelayErrorCode.DataTooLarge).toBe(-4);
    expect(RelayErrorCode.InvalidId).toBe(-5);
    expect(RelayErrorCode.IncompatibleLayout).toBe(-6);

    const err = new RelayError(RelayErrorCode.NodeNotRegistered, 'node-404');
    expect(err).toBeInstanceOf(Error);
    expect(err).toBeInstanceOf(RelayError);
    expect(err.name).toBe('RelayError');
    expect(err.code).toBe(RelayErrorCode.NodeNotRegistered);
    expect(err.message).toContain('node-404');

    const defaults = resolveRelayDefaults();
    expect(defaults.namespace).toBe(DEFAULT_RELAY_NAMESPACE);
    expect(defaults.namespace).toBe('default');
    expect(defaults.leaseDuration).toBe(DEFAULT_RELAY_LEASE_DURATION_MS);
    expect(defaults.leaseDuration).toBe(30_000);
    expect(defaults.heartbeatInterval).toBe(10_000);
    expect(defaults.sweepInterval).toBe(30_000);
    expect(defaults.maxMessageSize).toBe(DEFAULT_RELAY_MAX_MESSAGE_SIZE);
    expect(defaults.maxMessageSize).toBe(512 * 1024);
    expect(defaults.inboxMaxLength).toBe(DEFAULT_RELAY_INBOX_MAX_LENGTH);
    expect(defaults.inboxMaxLength).toBe(10_000);
    expect(defaults.lagThreshold).toBe(5_000);
    expect(defaults.blockTimeout).toBe(DEFAULT_RELAY_BLOCK_TIMEOUT_MS);
    expect(defaults.blockTimeout).toBe(5_000);

    const tiny = resolveRelayDefaults({ leaseDuration: 2, inboxMaxLength: 5 });
    expect(tiny.heartbeatInterval).toBe(1);
    expect(tiny.sweepInterval).toBe(2);
    expect(tiny.lagThreshold).toBe(2);

    // #4: inboxMaxLength=1 must never produce lagThreshold=0
    const single = resolveRelayDefaults({ inboxMaxLength: 1 });
    expect(single.lagThreshold).toBe(1);
  });

  test('#14: rejects invalid numeric parameters across RelayManager operations', () => {
    const manager = new RelayManager();
    manager.registerNode('ns', 'n1', {}, 10_000, 10, 1_000);

    // inboxMaxLength > PG INT32 max (2_147_483_647) or non-positive/non-integer
    for (const badMax of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, 2_147_483_648]) {
      expect(() => manager.registerNode('ns', 'n-bad', {}, 10_000, badMax, 1_000)).toThrow(
        RangeError
      );
    }
    // ackInbox upToSeq must be non-negative safe integer
    for (const badSeq of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => manager.ackInbox('ns', 'n1', badSeq)).toThrow(RangeError);
    }
    // readInbox afterSeq non-negative safe int, limit positive safe int
    for (const badAfter of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => manager.readInbox('ns', 'n1', badAfter)).toThrow(RangeError);
    }
    for (const badLimit of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => manager.readInbox('ns', 'n1', 0, badLimit)).toThrow(RangeError);
    }
    // slice bounds start/end must be safe integers even on empty namespaces
    for (const badIdx of [1.5, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      expect(() => manager.getNodes('empty-ns', badIdx, -1, 1_000)).toThrow(RangeError);
      expect(() => manager.getNodes('ns', 0, badIdx, 1_000)).toThrow(RangeError);
      expect(() => manager.getSubscriptions('ns', undefined, badIdx, -1)).toThrow(RangeError);
      expect(() => manager.getPatterns('ns', 0, badIdx)).toThrow(RangeError);
      expect(() => manager.getRetained('ns', badIdx, -1, 1_000)).toThrow(RangeError);
    }
  });
});

describe('Relay topic and pattern grammar', () => {
  test('validates concrete topics and rejects wildcards, empty segments, whitespace, and oversizes', () => {
    for (const valid of ['a', 'queues.emails.jobs.42.progress', 'a_1.b-2.c:3']) {
      expect(() => validateRelayTopic(valid)).not.toThrow();
    }

    const invalidTopics = [
      '',
      '.a',
      'a.',
      'a..b',
      'a b',
      'a\nb',
      'a\tb',
      'a\u0000b',
      '*',
      '>',
      'a.*',
      'a.>',
      'a*b',
      'a>b',
      'x'.repeat(1025),
      Array.from({ length: 129 }, () => 'a').join('.'),
    ];
    for (const topic of invalidTopics) {
      try {
        validateRelayTopic(topic);
        throw new Error(`Expected InvalidTopic for ${JSON.stringify(topic)}`);
      } catch (err) {
        expect(err).toBeInstanceOf(RelayError);
        expect((err as RelayError).code).toBe(RelayErrorCode.InvalidTopic);
      }
    }
  });

  test('validates patterns and enforces exact single-* and trailing-> wildcard rules', () => {
    for (const valid of ['a', 'a.b', '*', '>', 'a.*', '*.b', 'a.*.c', 'a.>', '*.>']) {
      expect(() => validateRelayPattern(valid)).not.toThrow();
    }

    const invalidPatterns = [
      '',
      '.a',
      'a.',
      'a..b',
      'a b',
      'a*b',
      'a*',
      '*a',
      'a>',
      '>a',
      'a>.b',
      'a.>.b',
      '>.a',
      'x'.repeat(1025),
      Array.from({ length: 129 }, () => 'a').join('.'),
    ];
    for (const pattern of invalidPatterns) {
      try {
        validateRelayPattern(pattern);
        throw new Error(`Expected InvalidPattern for ${JSON.stringify(pattern)}`);
      } catch (err) {
        expect(err).toBeInstanceOf(RelayError);
        expect((err as RelayError).code).toBe(RelayErrorCode.InvalidPattern);
      }
    }

    expect(isWildcardPattern('a.b.c')).toBe(false);
    expect(isWildcardPattern('a.*.c')).toBe(true);
    expect(isWildcardPattern('a.>')).toBe(true);
    expect(isWildcardPattern('*')).toBe(true);
    expect(isWildcardPattern('>')).toBe(true);

    expect(matchRelayTopic('a.b', 'a.b')).toBe(true);
    expect(matchRelayTopic('a.b', 'a.c')).toBe(false);
    expect(matchRelayTopic('a.b', 'a.b.c')).toBe(false);
    expect(matchRelayTopic('a.*.c', 'a.x.c')).toBe(true);
    expect(matchRelayTopic('a.*.c', 'a.c')).toBe(false);
    expect(matchRelayTopic('a.*.c', 'a.x.y.c')).toBe(false);
    expect(matchRelayTopic('a.>', 'a.b')).toBe(true);
    expect(matchRelayTopic('a.>', 'a.b.c')).toBe(true);
    expect(matchRelayTopic('a.>', 'a')).toBe(false);
    expect(matchRelayTopic('>', 'a')).toBe(true);
    expect(matchRelayTopic('>', 'a.b.c')).toBe(true);
    expect(matchRelayTopic('*.>', 'a')).toBe(false);
    expect(matchRelayTopic('*.>', 'a.b')).toBe(true);
    expect(matchRelayTopic('*.>', 'a.b.c')).toBe(true);
  });

  test('validates Relay identifiers with InvalidId', () => {
    expect(() => validateRelayId('node-1', 'nodeId')).not.toThrow();
    for (const bad of ['', '   ', 'a'.repeat(257), 'bad\nid', 'bad\u0000id']) {
      try {
        validateRelayId(bad, 'nodeId');
        throw new Error(`Expected InvalidId for ${JSON.stringify(bad)}`);
      } catch (err) {
        expect(err).toBeInstanceOf(RelayError);
        expect((err as RelayError).code).toBe(RelayErrorCode.InvalidId);
      }
    }
  });
});

describe('RelayManager core semantics', () => {
  test('manages node register, heartbeat, expiry visibility, sweep, and re-registration', () => {
    const manager = new RelayManager();

    manager.registerNode('default', 'n2', { name: 'second', pid: 2 }, 1_000, 100, 1_000);
    manager.registerNode('default', 'n1', { name: 'first', pid: 1 }, 1_000, 100, 1_000);
    // Idempotent re-register updates metadata without duplicating node count
    manager.registerNode('default', 'n1', { name: 'first-v2', pid: 11 }, 1_000, 100, 1_000);

    expect(manager.getCounts('default', 1_100)).toEqual({
      nodes: 2,
      subscriptions: 0,
      patterns: 0,
      retained: 0,
    });

    const initialNodes = manager.getNodes('default', 0, -1, 1_100);
    expect(initialNodes.map((n) => n.id)).toEqual(['n1', 'n2']);
    expect(initialNodes[0].info).toEqual({ name: 'first-v2', pid: 11 });
    expect('lastHeartbeat' in initialNodes[0]).toBe(false);

    const hb = manager.heartbeatNode('default', 'n1', 1_000, 1_500);
    expect(hb).toEqual({ backlog: 0, dropped: 0, leaseUntil: 2_500 });
    expect(manager.getNodes('default', 0, 0, 1_600)[0].lastHeartbeat).toBe(1_500);

    // At t = 2_100: n2 expired (leaseUntil 2_000) while n1 is still live (leaseUntil 2_500).
    // Before sweep: n2 is still counted & listed, WITHOUT lastHeartbeat, and receives no publishes.
    manager.subscribe('default', 'n1', 'ep1', 'events.>', 1_600);
    manager.subscribe('default', 'n2', 'ep2', 'events.>', 1_600);

    const beforeSweepNodes = manager.getNodes('default', 0, -1, 2_100);
    expect(beforeSweepNodes).toHaveLength(2);
    expect(beforeSweepNodes[0].lastHeartbeat).toBe(1_500);
    expect('lastHeartbeat' in beforeSweepNodes[1]).toBe(false);
    expect(manager.getCounts('default', 2_100).nodes).toBe(2);

    const pub = manager.publish('default', 'events.ping', JSON.stringify({ ok: 1 }), {
      ts: 2_100,
      retainMs: 0,
      maxSize: 1024,
    });
    expect(pub.nodes).toBe(1);
    expect(pub.endpoints).toBe(1);
    expect(manager.readInbox('default', 'n1')).toHaveLength(1);
    expect(manager.readInbox('default', 'n2')).toHaveLength(0);

    // Sweep at t = 2_100 removes only n2 (and its subscriptions)
    const swept = manager.sweepExpiredNodes('default', 2_100);
    expect(swept).toEqual(['n2']);
    expect(manager.getCounts('default', 2_100)).toEqual({
      nodes: 1,
      subscriptions: 1,
      patterns: 1,
      retained: 0,
    });

    // Heartbeat or subscribe on swept node throws NodeNotRegistered
    expect(() => manager.heartbeatNode('default', 'n2', 1_000, 2_200)).toThrow(RelayError);
    try {
      manager.subscribe('default', 'n2', 'ep2', 'events.>', 2_200);
      throw new Error('Expected NodeNotRegistered');
    } catch (err) {
      expect((err as RelayError).code).toBe(RelayErrorCode.NodeNotRegistered);
    }

    // Re-register n2 cleanly
    manager.registerNode('default', 'n2', { name: 'second-reborn' }, 1_000, 50, 2_200);
    expect(manager.getCounts('default', 2_200).nodes).toBe(2);
    expect(manager.unregisterNode('default', 'n1')).toBe(true);
    expect(manager.unregisterNode('default', 'n1')).toBe(false);
    expect(manager.getCounts('default', 2_200).nodes).toBe(1);
  });

  test('enforces exact-only retained delivery, expiry, DataTooLarge, monotonic mids, and deduped endpoints', () => {
    const manager = new RelayManager();
    manager.registerNode('ns-a', 'n1', {}, 10_000, 100, 1_000);
    manager.registerNode('ns-b', 'n1', {}, 10_000, 100, 1_000);

    // UTF-8 byte length check for DataTooLarge (4-byte emoji exceeds maxSize = 6)
    try {
      manager.publish('ns-a', 'orders.created', '🚀🔥', {
        ts: 1_000,
        retainMs: 0,
        maxSize: 6,
      });
      throw new Error('Expected DataTooLarge');
    } catch (err) {
      expect(err).toBeInstanceOf(RelayError);
      expect((err as RelayError).code).toBe(RelayErrorCode.DataTooLarge);
    }

    // Retained message published before any subscriber
    const r1 = manager.publish('ns-a', 'orders.created', '{"order":1}', {
      ts: 1_000,
      retainMs: 500,
      maxSize: 1024,
    });
    expect(r1.nodes).toBe(0);
    expect(r1.endpoints).toBe(0);

    // Wildcard subscriptions MUST NOT receive retained messages
    expect(manager.subscribe('ns-a', 'n1', 'ep-wild-1', 'orders.*', 1_100)).toBeNull();
    expect(manager.subscribe('ns-a', 'n1', 'ep-wild-2', 'orders.>', 1_100)).toBeNull();
    // Different namespace MUST NOT see ns-a retained message
    expect(manager.subscribe('ns-b', 'n1', 'ep-other', 'orders.created', 1_100)).toBeNull();

    // Exact subscription receives retained message while unexpired
    const retained = manager.subscribe('ns-a', 'n1', 'ep-exact', 'orders.created', 1_100);
    expect(retained).toEqual({ mid: r1.mid, ts: 1_000, data: '{"order":1}' });

    // Publish with ep-exact subscribed to BOTH 'orders.created' and 'orders.*':
    // ep-exact must only be counted once, alongside ep-wild-1 and ep-wild-2.
    manager.subscribe('ns-a', 'n1', 'ep-exact', 'orders.*', 1_150);
    const mids: string[] = [r1.mid];
    for (let i = 0; i < 12; i++) {
      const res = manager.publish('ns-a', 'orders.created', JSON.stringify({ seq: i }), {
        ts: 1_200,
        retainMs: 0,
        maxSize: 1024,
      });
      expect(res.nodes).toBe(1);
      expect(res.endpoints).toBe(3);
      mids.push(res.mid);
    }
    for (let i = 1; i < mids.length; i++) {
      expect(mids[i] > mids[i - 1]).toBe(true);
    }

    // At t = 1_500 retained expires (expiresAt = 1_500 <= 1_500)
    expect(manager.subscribe('ns-a', 'n1', 'ep-late', 'orders.created', 1_500)).toBeNull();
    expect(manager.getRetained('ns-a', 0, -1, 1_500)).toEqual([]);
    expect(manager.getCounts('ns-a', 1_500).retained).toBe(0);
    expect(manager.deleteRetained('ns-a', 'orders.created', 1_500)).toBe(false);

    // Unexpired retained delete returns true once, then false
    manager.publish('ns-a', 'orders.updated', '{"v":2}', {
      ts: 1_600,
      retainMs: 5_000,
      maxSize: 1024,
    });
    expect(manager.deleteRetained('ns-a', 'orders.updated', 1_700)).toBe(true);
    expect(manager.deleteRetained('ns-a', 'orders.updated', 1_700)).toBe(false);
  });

  test('enforces inboxMaxLength overflow drops, ackInbox backlog, and local listeners with lag alerts', () => {
    const manager = new RelayManager();
    manager.registerNode('default', 'n1', {}, 10_000, 3, 1_000);
    manager.subscribe('default', 'n1', 'ep1', 'jobs.>', 1_000);

    const received: RelayMessage<unknown>[] = [];
    const lagEvents: Array<{ backlog: number; dropped: number; threshold: number }> = [];

    const detach = manager.addEndpointListener(
      'default',
      'n1',
      'ep1',
      (msg) => {
        received.push(msg);
      },
      {
        lagThreshold: 2,
        onLag: (info) => lagEvents.push(info),
      }
    );
    // Throwing listener must be isolated and not break delivery
    const detachBad = manager.addEndpointListener('default', 'n1', 'ep1', () => {
      throw new Error('listener boom');
    });

    for (let i = 1; i <= 5; i++) {
      manager.publish('default', `jobs.${i}`, JSON.stringify({ n: i }), {
        ts: 1_000 + i,
        retainMs: 0,
        maxSize: 1024,
      });
    }

    expect(received).toHaveLength(5);
    expect(received[0]).toMatchObject({
      topic: 'jobs.1',
      data: { n: 1 },
      ts: 1_001,
      retained: false,
    });
    expect(lagEvents.length).toBeGreaterThanOrEqual(4);
    expect(lagEvents[lagEvents.length - 1]).toEqual({ backlog: 3, dropped: 2, threshold: 2 });

    const unread = manager.readInbox('default', 'n1');
    expect(unread.map((e) => e.seq)).toEqual([3, 4, 5]);
    expect(unread.map((e) => e.topic)).toEqual(['jobs.3', 'jobs.4', 'jobs.5']);

    const page = manager.readInbox('default', 'n1', 3, 1);
    expect(page.map((e) => e.seq)).toEqual([4]);

    const hbBeforeAck = manager.heartbeatNode('default', 'n1', 10_000, 1_100);
    expect(hbBeforeAck).toEqual({ backlog: 3, dropped: 2, leaseUntil: 11_100 });

    const acked = manager.ackInbox('default', 'n1', 4);
    expect(acked).toBe(2);
    expect(manager.readInbox('default', 'n1').map((e) => e.seq)).toEqual([5]);
    expect(manager.getNodes('default', 0, -1, 1_100)[0].backlog).toBe(1);

    detach();
    detachBad();
  });

  test('returns admin queries with exact v6 ordering and inclusive slicing', () => {
    const manager = new RelayManager();
    manager.registerNode('prod', 'node-b', { name: 'b' }, 10_000, 100, 100);
    manager.registerNode('prod', 'node-a', { name: 'a' }, 10_000, 100, 100);
    manager.registerNode('prod', 'node-c', { name: 'c' }, 10_000, 100, 200);
    manager.registerNode('alpha', 'n-alpha', {}, 10_000, 100, 100);
    manager.publish('z-retained-only', 'cfg.v1', '{"x":1}', {
      ts: 100,
      retainMs: 500,
      maxSize: 1024,
    });
    manager.publish('expired-only', 'old.v1', '{"x":0}', {
      ts: 100,
      retainMs: 50,
      maxSize: 1024,
    });

    manager.subscribe('prod', 'node-b', 'ep-2', 'b.topic', 200);
    manager.subscribe('prod', 'node-a', 'ep-1', 'z.topic', 200);
    manager.subscribe('prod', 'node-a', 'ep-1', 'a.topic', 200);
    manager.subscribe('prod', 'node-c', 'ep-1', 'a.topic', 200);

    manager.publish('prod', 't.late', '"late"', { ts: 200, retainMs: 900, maxSize: 1024 });
    manager.publish('prod', 't.b', '"b"', { ts: 200, retainMs: 300, maxSize: 1024 });
    manager.publish('prod', 't.a', '"a"', { ts: 200, retainMs: 300, maxSize: 1024 });

    expect(manager.getNodes('prod', 0, -1, 250).map((n) => n.id)).toEqual([
      'node-a',
      'node-b',
      'node-c',
    ]);
    expect(manager.getNodes('prod', 1, 2, 250).map((n) => n.id)).toEqual(['node-b', 'node-c']);

    expect(manager.getSubscriptions('prod')).toEqual([
      { nodeId: 'node-a', endpointId: 'ep-1', pattern: 'a.topic' },
      { nodeId: 'node-a', endpointId: 'ep-1', pattern: 'z.topic' },
      { nodeId: 'node-b', endpointId: 'ep-2', pattern: 'b.topic' },
      { nodeId: 'node-c', endpointId: 'ep-1', pattern: 'a.topic' },
    ]);
    expect(manager.getSubscriptions('prod', { nodeId: 'node-a' }, 0, 0)).toEqual([
      { nodeId: 'node-a', endpointId: 'ep-1', pattern: 'a.topic' },
    ]);
    expect(manager.getSubscriptions('prod', { pattern: 'a.topic' })).toEqual([
      { nodeId: 'node-a', endpointId: 'ep-1', pattern: 'a.topic' },
      { nodeId: 'node-c', endpointId: 'ep-1', pattern: 'a.topic' },
    ]);

    expect(manager.getPatterns('prod')).toEqual([
      { pattern: 'a.topic', subscriptions: 2 },
      { pattern: 'b.topic', subscriptions: 1 },
      { pattern: 'z.topic', subscriptions: 1 },
    ]);
    expect(manager.getPatterns('prod', 1, 1)).toEqual([{ pattern: 'b.topic', subscriptions: 1 }]);

    expect(manager.getRetained('prod', 0, -1, 250).map((r) => r.topic)).toEqual([
      't.a',
      't.b',
      't.late',
    ]);
    expect(manager.getRetained('prod', 0, 1, 250).map((r) => r.topic)).toEqual(['t.a', 't.b']);

    // expired-only has only an expired retained message at t = 250 -> excluded!
    expect(manager.getNamespaces(250)).toEqual(['alpha', 'prod', 'z-retained-only']);

    // Unsubscribe single pattern vs all patterns for endpoint
    manager.unsubscribe('prod', 'node-a', 'ep-1', 'z.topic');
    expect(manager.getSubscriptions('prod', { nodeId: 'node-a' })).toEqual([
      { nodeId: 'node-a', endpointId: 'ep-1', pattern: 'a.topic' },
    ]);
    manager.unsubscribe('prod', 'node-a', 'ep-1');
    expect(manager.getSubscriptions('prod', { nodeId: 'node-a' })).toEqual([]);
  });
});

describe('SQLite Schema v41 Relay persistence and v40 -> v41 migration', () => {
  test('persists nodes, subscriptions, retained, inbox, dropped, and monotonic seq/mid across WAL restart', () => {
    expect(SCHEMA_VERSION).toBe(41);
    const dbPath = makeTempDbPath('wal-restart');

    const storage1 = new SqliteStorage({ path: dbPath });
    let lastMidBeforeRestart = '';
    try {
      const mgr1 = new RelayManager({ storage: storage1 });
      mgr1.registerNode('prod', 'n1', { name: 'alpha', host: 'h1', pid: 42 }, 60_000, 2, 10_000);
      mgr1.heartbeatNode('prod', 'n1', 60_000, 10_500);
      mgr1.subscribe('prod', 'n1', 'ep1', 'orders.>', 10_500);
      mgr1.publish('prod', 'orders.a', '{"a":1}', { ts: 11_000, retainMs: 60_000, maxSize: 1024 });
      mgr1.publish('prod', 'orders.b', '{"b":2}', { ts: 11_001, retainMs: 0, maxSize: 1024 });
      const pub3 = mgr1.publish('prod', 'orders.c', '{"c":3}', {
        ts: 11_002,
        retainMs: 0,
        maxSize: 1024,
      });
      lastMidBeforeRestart = pub3.mid;
      // Overflowed cap=2: seq 1 dropped, seq 2 & 3 remain
      expect(mgr1.getNodes('prod', 0, -1, 11_100)[0]).toMatchObject({
        id: 'n1',
        backlog: 2,
        dropped: 1,
        lastHeartbeat: 10_500,
        subscriptions: 1,
      });
    } finally {
      storage1.close();
    }

    const storage2 = new SqliteStorage({ path: dbPath });
    try {
      const mgr2 = new RelayManager({ storage: storage2 });
      const [node] = mgr2.getNodes('prod', 0, -1, 11_200);
      expect(node).toEqual({
        id: 'n1',
        info: { name: 'alpha', host: 'h1', pid: 42 },
        registeredAt: 10_000,
        leaseUntil: 70_500,
        lastHeartbeat: 10_500,
        backlog: 2,
        dropped: 1,
        subscriptions: 1,
      });
      expect(mgr2.getSubscriptions('prod')).toEqual([
        { nodeId: 'n1', endpointId: 'ep1', pattern: 'orders.>' },
      ]);
      expect(mgr2.getRetained('prod', 0, -1, 11_200).map((r) => r.topic)).toEqual(['orders.a']);

      const inbox = mgr2.readInbox('prod', 'n1');
      expect(inbox.map((e) => [e.seq, e.topic])).toEqual([
        [2, 'orders.b'],
        [3, 'orders.c'],
      ]);

      // Ack all unread entries, then publish again -> seq MUST continue at 4 and mid MUST stay monotonic!
      expect(mgr2.ackInbox('prod', 'n1', 3)).toBe(2);
      const pub4 = mgr2.publish('prod', 'orders.d', '{"d":4}', {
        ts: 11_002,
        retainMs: 0,
        maxSize: 1024,
      });
      expect(pub4.mid > lastMidBeforeRestart).toBe(true);
      expect(mgr2.readInbox('prod', 'n1').map((e) => e.seq)).toEqual([4]);
    } finally {
      storage2.close();
    }
  });

  test('upgrades a real SQLite v40 database to v41 cleanly without losing existing jobs', () => {
    const dbPath = makeTempDbPath('v40-to-v41');

    // Initialize current DB, insert a job row, then downgrade it to exact v40 state (no relay_* tables)
    const initial = new SqliteStorage({ path: dbPath });
    initial.close();

    const raw = new Database(dbPath);
    try {
      raw.run(`
        INSERT INTO jobs (id, queue, data, created_at, run_at, state)
        VALUES ('v40-job-1', 'legacy-q', X'80', 1000, 1000, 'waiting');
        DROP TABLE IF EXISTS relay_inbox;
        DROP TABLE IF EXISTS relay_retained;
        DROP TABLE IF EXISTS relay_subscriptions;
        DROP TABLE IF EXISTS relay_nodes;
        DELETE FROM migrations WHERE version >= 41;
        INSERT OR IGNORE INTO migrations (version, applied_at) VALUES (40, 1000);
      `);
      const before = raw
        .query<{ name: string }, []>(
          "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'relay_%'"
        )
        .all();
      expect(before).toEqual([]);
    } finally {
      raw.close();
    }

    // Reopen with SqliteStorage -> triggers v40 -> v41 migration
    const upgraded = new SqliteStorage({ path: dbPath });
    try {
      const mgr = new RelayManager({ storage: upgraded });
      mgr.registerNode('default', 'post-mig-node', { name: 'ok' }, 30_000, 100, 2_000);
      expect(mgr.getCounts('default', 2_000).nodes).toBe(1);
    } finally {
      upgraded.close();
    }

    const verify = new Database(dbPath, { readonly: true });
    try {
      const version = verify
        .query<{ version: number }, []>('SELECT MAX(version) AS version FROM migrations')
        .get()?.version;
      expect(version).toBe(41);
      const relayTables = verify
        .query<{ name: string }, []>(
          "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'relay_%' ORDER BY name"
        )
        .all()
        .map((r) => r.name);
      expect(relayTables).toEqual([
        'relay_inbox',
        'relay_nodes',
        'relay_retained',
        'relay_subscriptions',
      ]);
      const preservedJob = verify
        .query<{ id: string }, []>("SELECT id FROM jobs WHERE id = 'v40-job-1'")
        .get();
      expect(preservedJob?.id).toBe('v40-job-1');
    } finally {
      verify.close();
    }
  });
});
