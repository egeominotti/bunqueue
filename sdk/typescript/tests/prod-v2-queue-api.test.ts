/**
 * RED -> GREEN regressions for TypeScript SDK production-grade v2 Findings #13 & #14:
 * - #13: Wire validation (add/addBulk/getJobCounts), addCron/every default data, option forwarding,
 *        retryCompleted/removeChildDependency return values.
 * - #14: ExtendLockEntry export, zero `any`, LEGACY.md links.
 */

import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { Connection } from '../src/connection.js';
import type { ConnectionLike } from '../src/connection-types.js';
import { CommandError } from '../src/errors.js';
import { FlowProducer } from '../src/flow.js';
import type { ExtendLockEntry as LegacyExtendLockEntry } from '../src/legacy.js';
import { type ExtendLockEntry, Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';

type Cmd = Record<string, unknown>;
const lockEntryParity: LegacyExtendLockEntry = {
  id: 'j',
  token: 't',
  duration: 1000,
} satisfies ExtendLockEntry;

function mockConn(fn: (cmd: Cmd) => Promise<Cmd>) {
  const cmds: Cmd[] = [];
  const conn: ConnectionLike = {
    isConnected: true,
    generation: 1,
    connect: async () => {},
    ping: async () => true,
    close: () => {},
    on() {
      return this;
    },
    async call<R = Cmd>(cmd: Cmd) {
      cmds.push(cmd);
      return (await fn(cmd)) as R;
    },
  };
  return { conn, cmds };
}

describe('Prod v2 #13 & #14: Wire validation, cron default data, option forwarding, return values & LEGACY.md', () => {
  test('#13a/b/d: validates add/addBulk/getJobCounts, defaults cron/every data to {}, returns retryCompleted/removeChildDependency', async () => {
    const { conn, cmds } = mockConn(async (c) => {
      if (c.cmd === 'PUSH') return { ok: true };
      if (c.cmd === 'PUSHB') return { ok: true, ids: ['valid', ''] };
      if (c.cmd === 'GetJobCounts') return { ok: true, counts: null };
      if (c.cmd === 'Cron') return { ok: true, cron: { name: c.name } };
      if (c.cmd === 'RetryCompleted') return { ok: true, count: 4 };
      if (c.cmd === 'RemoveChildDependency') return { ok: true, removed: true };
      return { ok: true };
    });
    const q = new Queue('val-q', { connection: conn });
    await expect(q.add('j', {})).rejects.toBeInstanceOf(CommandError);
    await expect(
      q.addBulk([
        { name: 'a', data: {} },
        { name: 'b', data: {} },
      ])
    ).rejects.toBeInstanceOf(CommandError);
    await expect(q.getJobCounts()).rejects.toBeInstanceOf(CommandError);

    await q.addCron('c-undef', '0 * * * *');
    await q.every('e-undef', 1000);
    await q.addCron('c-null', '0 * * * *', null);
    const crons = cmds.filter((c) => c.cmd === 'Cron');
    expect(crons[0].data).toEqual({});
    expect(crons[1].data).toEqual({});
    expect(crons[2].data).toBeNull();
    expect(await q.retryCompleted('j1')).toBe(4);
    expect(await q.removeChildDependency('c1')).toBe(true);
  });

  test('#13c & #14: option forwarding, ExtendLockEntry & LEGACY.md links', () => {
    const netOpts = {
      connectTimeoutMs: 1234,
      commandTimeoutMs: 4321,
      maxInFlight: 7,
      maxWriteQueueBytes: 99_999,
    };
    const q = new Queue('fwd-q', netOpts);
    const w = new Worker('fwd-w', async () => 'ok', { ...netOpts, autorun: false });
    const fp = new FlowProducer(netOpts);
    try {
      for (const c of [q.connection as Connection, w.connection, fp.connection as Connection]) {
        expect(c.connectTimeoutMs).toBe(1234);
        expect(c.commandTimeoutMs).toBe(4321);
        expect(c.maxWriteQueueBytes).toBe(99_999);
      }
    } finally {
      q.close();
      void w.close(true);
      fp.close();
    }
    expect(lockEntryParity.duration).toBe(1000);
    const legacyMd = readFileSync(join(import.meta.dir, '..', 'LEGACY.md'), 'utf8');
    expect(legacyMd).not.toMatch(/\]\(\.?\/?(?:INVARIANTS|CLAUDE|AGENTS)\.md\)/);
  });
});
