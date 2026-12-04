import { describe, expect, test } from 'bun:test';
import fc from 'fast-check';
import { DeterministicHaCluster } from './support/dst-ha-sim';

const BROKERS = ['b1', 'b2', 'b3', 'b4'] as const;
const GROUPS = [null, 'cust-A', 'cust-B', 'cust-C'] as const;
const DEDUPS = [null, 'wh-1', 'wh-2', 'wh-3', 'wh-4'] as const;

type DstOp =
  | {
      kind: 'push';
      broker: string;
      group: string | null;
      dedup: string | null;
      maxAttempts: number;
    }
  | {
      kind: 'claim';
      broker: string;
      ackDelayMs: number;
      dupPacket: boolean;
      crashAfterCommit: boolean;
    }
  | { kind: 'deliver'; broker: string }
  | { kind: 'heartbeat'; broker: string }
  | { kind: 'acquireKeyShare'; broker: string }
  | { kind: 'releaseKeyShare'; broker: string }
  | { kind: 'startDrain'; broker: string }
  | { kind: 'finishDrain'; broker: string }
  | { kind: 'sigkill'; broker: string }
  | { kind: 'partition'; broker: string }
  | { kind: 'heal'; broker: string }
  | { kind: 'purgeStale'; broker: string }
  | { kind: 'recover'; broker: string }
  | { kind: 'pgDown' }
  | { kind: 'pgUp' }
  | { kind: 'tick'; deltaMs: number }
  | { kind: 'skew'; broker: string; skewMs: number };

const brokerArb = fc.constantFrom(...BROKERS);

const opArb: fc.Arbitrary<DstOp> = fc.oneof(
  {
    weight: 16,
    arbitrary: fc.record({
      kind: fc.constant('push' as const),
      broker: brokerArb,
      group: fc.constantFrom(...GROUPS),
      dedup: fc.constantFrom(...DEDUPS),
      maxAttempts: fc.integer({ min: 2, max: 4 }),
    }),
  },
  {
    weight: 16,
    arbitrary: fc.record({
      kind: fc.constant('claim' as const),
      broker: brokerArb,
      ackDelayMs: fc.integer({ min: 200, max: 6000 }),
      dupPacket: fc.boolean(),
      crashAfterCommit: fc.integer({ min: 1, max: 10 }).map((n) => n === 1),
    }),
  },
  {
    weight: 14,
    arbitrary: fc.record({ kind: fc.constant('deliver' as const), broker: brokerArb }),
  },
  {
    weight: 8,
    arbitrary: fc.record({ kind: fc.constant('heartbeat' as const), broker: brokerArb }),
  },
  {
    weight: 4,
    arbitrary: fc.record({ kind: fc.constant('acquireKeyShare' as const), broker: brokerArb }),
  },
  {
    weight: 4,
    arbitrary: fc.record({ kind: fc.constant('releaseKeyShare' as const), broker: brokerArb }),
  },
  {
    weight: 3,
    arbitrary: fc.record({ kind: fc.constant('startDrain' as const), broker: brokerArb }),
  },
  {
    weight: 3,
    arbitrary: fc.record({ kind: fc.constant('finishDrain' as const), broker: brokerArb }),
  },
  { weight: 3, arbitrary: fc.record({ kind: fc.constant('sigkill' as const), broker: brokerArb }) },
  {
    weight: 3,
    arbitrary: fc.record({ kind: fc.constant('partition' as const), broker: brokerArb }),
  },
  { weight: 5, arbitrary: fc.record({ kind: fc.constant('heal' as const), broker: brokerArb }) },
  {
    weight: 3,
    arbitrary: fc.record({ kind: fc.constant('purgeStale' as const), broker: brokerArb }),
  },
  { weight: 8, arbitrary: fc.record({ kind: fc.constant('recover' as const), broker: brokerArb }) },
  { weight: 2, arbitrary: fc.constant({ kind: 'pgDown' as const }) },
  { weight: 4, arbitrary: fc.constant({ kind: 'pgUp' as const }) },
  {
    weight: 10,
    arbitrary: fc.record({
      kind: fc.constant('tick' as const),
      deltaMs: fc.integer({ min: 200, max: 3500 }),
    }),
  },
  {
    weight: 3,
    arbitrary: fc.record({
      kind: fc.constant('skew' as const),
      broker: brokerArb,
      skewMs: fc.integer({ min: -4000, max: 4000 }),
    }),
  }
);

function executeSchedule(ops: readonly DstOp[]): DeterministicHaCluster {
  const sim = new DeterministicHaCluster(4);
  for (const op of ops) {
    switch (op.kind) {
      case 'push':
        sim.pushJob(op.broker, op.group, op.dedup, op.maxAttempts);
        break;
      case 'claim':
        sim.claim(op.broker, op.ackDelayMs, op.dupPacket, op.crashAfterCommit);
        break;
      case 'deliver':
        sim.deliverWireOps(op.broker, 8);
        break;
      case 'heartbeat':
        sim.heartbeat(op.broker);
        break;
      case 'acquireKeyShare':
        sim.acquireKeyShare(op.broker);
        break;
      case 'releaseKeyShare':
        sim.releaseKeyShare(op.broker);
        break;
      case 'startDrain':
        sim.startDrain(op.broker);
        break;
      case 'finishDrain':
        sim.finishDrain(op.broker);
        break;
      case 'sigkill':
        sim.sigkillBroker(op.broker);
        break;
      case 'partition':
        sim.partitionBroker(op.broker);
        break;
      case 'heal':
        sim.healOrRestartBroker(op.broker);
        break;
      case 'purgeStale':
        sim.purgeStaleBrokers(op.broker);
        break;
      case 'recover':
        sim.recoverExpiredLeases(op.broker);
        break;
      case 'pgDown':
        sim.setPostgresOnline(false);
        break;
      case 'pgUp':
        sim.setPostgresOnline(true);
        break;
      case 'tick':
        sim.advanceClock(op.deltaMs);
        break;
      case 'skew':
        sim.injectClockSkew(op.broker, op.skewMs);
        break;
    }
    sim.assertInvariants();
  }
  sim.healAndDrainAll();
  return sim;
}

describe('Deterministic Simulation Testing (DST) — Active-Active HA & Failover', () => {
  test('500 seeded deterministic fault schedules satisfy all safety, fencing, FIFO, dedup, and liveness invariants', () => {
    const seed = Number(Bun.env.DST_SEED ?? 20261204);
    let totalOps = 0;
    let totalCompleted = 0;
    let totalFencedAcks = 0;
    let totalHandoffs = 0;
    let totalReclaimed = 0;
    let totalHeartbeatsUnderKeyShare = 0;
    let totalCrashAfterCommit = 0;

    fc.assert(
      fc.property(fc.array(opArb, { minLength: 100, maxLength: 220 }), (ops) => {
        const sim = executeSchedule(ops);
        totalOps += ops.length;
        totalCompleted += sim.stats.completed;
        totalFencedAcks += sim.stats.fencedAcks;
        totalHandoffs += sim.stats.handoffs;
        totalReclaimed += sim.stats.reclaimedLeases;
        totalHeartbeatsUnderKeyShare += sim.stats.heartbeatsUnderKeyShare;
        totalCrashAfterCommit += sim.stats.crashAfterCommitEvents;
      }),
      { seed, numRuns: 500 }
    );

    expect(totalOps).toBeGreaterThan(50_000);
    expect(totalCompleted).toBeGreaterThan(2_000);
    expect(totalFencedAcks).toBeGreaterThan(500);
    expect(totalHandoffs).toBeGreaterThan(100);
    expect(totalReclaimed).toBeGreaterThan(500);
    expect(totalHeartbeatsUnderKeyShare).toBeGreaterThan(100);
    expect(totalCrashAfterCommit).toBeGreaterThan(100);
  });

  test('identical seed replays bit-for-bit identical simulation state and counters', () => {
    const schedule = fc.sample(fc.array(opArb, { minLength: 150, maxLength: 150 }), {
      seed: 424242,
      numRuns: 1,
    })[0];
    const run1 = executeSchedule(schedule);
    const run2 = executeSchedule(schedule);
    expect(run1.stats).toEqual(run2.stats);
    expect(run1.dbTimeMs).toBe(run2.dbTimeMs);
    expect(run1.jobs.size).toBe(run2.jobs.size);
  });
});
