import { describe, expect, test } from 'bun:test';
import { CommandError, ConnectionClosedError } from '../src/errors.js';
import { parseBatchStaleIds, renewDeliveryChunk } from '../src/worker-lock-renewal.js';
import type { ActiveDelivery } from '../src/worker-types.js';
import { Worker } from '../src/worker.js';

describe('legacy TypeScript SDK lockRenewalFailed (#223)', () => {
  test('parseBatchStaleIds handles explicit stale, full success, and older-broker omission', () => {
    expect(parseBatchStaleIds({ ok: true, data: { ok: true, count: 2 } }, ['a', 'b'])).toEqual(
      new Set()
    );
    expect(
      parseBatchStaleIds({ ok: true, data: { ok: true, count: 1, stale: ['b'] } }, ['a', 'b'])
    ).toEqual(new Set(['b']));
    expect(parseBatchStaleIds({ ok: true, data: { ok: true, count: 1 } }, ['a', 'b'])).toBeNull();
  });

  test('emits lockRenewalFailed once per delivery, respects completion race, transient errors, and legacy fallback', async () => {
    const d1: ActiveDelivery = {
      id: 'j1',
      token: 't1',
      cancelled: false,
      handledExternally: false,
    };
    const d2: ActiveDelivery = {
      id: 'j2',
      token: 't2',
      cancelled: false,
      handledExternally: false,
    };
    const active = new Set<ActiveDelivery>([d1, d2]);
    const failed: string[][] = [];
    const renewed: string[][] = [];
    const errors: unknown[] = [];

    // 1. Explicit stale on j2: emits once and sets d2.lockLost = true
    await renewDeliveryChunk(
      [d1, d2],
      active,
      async () => ({ ok: true, data: { ok: true, count: 1, stale: ['j2'] } }),
      () => false,
      (e) => errors.push(e),
      (ids) => failed.push(ids),
      (ids) => renewed.push(ids)
    );
    expect(failed).toEqual([['j2']]);
    expect(renewed).toEqual([['j1']]);
    expect(d2.lockLost).toBe(true);
    expect(errors).toEqual([]);

    // 2. Re-running with d2 still active does NOT re-emit lockRenewalFailed
    await renewDeliveryChunk(
      [d1, d2],
      active,
      async () => ({ ok: true, data: { ok: true, count: 1, stale: ['j2'] } }),
      () => false,
      (e) => errors.push(e),
      (ids) => failed.push(ids),
      (ids) => renewed.push(ids)
    );
    expect(failed).toEqual([['j2']]);
    expect(renewed).toEqual([['j1'], ['j1']]);

    // 3. Race: delivery completes locally during in-flight heartbeat -> zero emission
    const dRace: ActiveDelivery = {
      id: 'j-race',
      token: 'tr',
      cancelled: false,
      handledExternally: false,
    };
    active.add(dRace);
    await renewDeliveryChunk(
      [dRace],
      active,
      async () => {
        active.delete(dRace);
        return { ok: true, data: { ok: true, count: 0, stale: ['j-race'] } };
      },
      () => false,
      (e) => errors.push(e),
      (ids) => failed.push(ids),
      (ids) => renewed.push(ids)
    );
    expect(failed).toEqual([['j2']]);

    // 4. Transient connection error -> onError only, never lockRenewalFailed
    const dNet: ActiveDelivery = {
      id: 'j-net',
      token: 'tn',
      cancelled: false,
      handledExternally: false,
    };
    active.add(dNet);
    await renewDeliveryChunk(
      [dNet],
      active,
      async () => {
        throw new ConnectionClosedError('reset');
      },
      () => false,
      (e) => errors.push(e),
      (ids) => failed.push(ids),
      (ids) => renewed.push(ids)
    );
    expect(errors.length).toBe(1);
    expect(failed).toEqual([['j2']]);
    expect(dNet.lockLost).toBeUndefined();

    // 5. Older broker omits stale with count < ids.length -> fallback probe detects j-old-lost
    const dOldOk: ActiveDelivery = {
      id: 'j-old-ok',
      token: 't-o1',
      cancelled: false,
      handledExternally: false,
    };
    const dOldLost: ActiveDelivery = {
      id: 'j-old-lost',
      token: 't-o2',
      cancelled: false,
      handledExternally: false,
    };
    active.add(dOldOk);
    active.add(dOldLost);
    await renewDeliveryChunk(
      [dOldOk, dOldLost],
      active,
      async (cmd) => {
        if (cmd.cmd === 'JobHeartbeatB') return { ok: true, data: { ok: true, count: 1 } };
        if (cmd.id === 'j-old-lost') throw new CommandError('invalid token');
        return { ok: true };
      },
      () => false,
      (e) => errors.push(e),
      (ids) => failed.push(ids),
      (ids) => renewed.push(ids)
    );
    expect(failed).toEqual([['j2'], ['j-old-lost']]);
    expect(renewed.at(-1)).toEqual(['j-old-ok']);

    // 6. Same-jobId redelivery in one tick: stale old token MUST NOT kill healthy redelivery
    const dDupOld: ActiveDelivery = {
      id: 'j-dup',
      token: 'tok-old',
      cancelled: false,
      handledExternally: false,
    };
    const dDupNew: ActiveDelivery = {
      id: 'j-dup',
      token: 'tok-new',
      cancelled: false,
      handledExternally: false,
    };
    active.add(dDupOld);
    active.add(dDupNew);
    const dupFailed: string[][] = [];
    const dupRenewed: string[][] = [];
    await renewDeliveryChunk(
      [dDupOld, dDupNew],
      active,
      async (cmd) => {
        const toks = (cmd.tokens as string[]) ?? [];
        const ids = (cmd.ids as string[]) ?? [];
        const stale = ids.filter((_, i) => toks[i] === 'tok-old');
        return {
          ok: true,
          data: {
            ok: true,
            count: ids.length - stale.length,
            ...(stale.length > 0 ? { stale } : {}),
          },
        };
      },
      () => false,
      (e) => errors.push(e),
      (ids) => dupFailed.push(ids),
      (ids) => dupRenewed.push(ids)
    );
    expect(dDupOld.lockLost).toBe(true);
    expect(dDupNew.lockLost).toBeFalsy();
    expect(dupFailed).toEqual([['j-dup']]);
    expect(dupRenewed).toEqual([['j-dup']]);

    // 7. Older-broker fallback probe with transient CommandError MUST NOT mark lockLost
    const dProbeErr: ActiveDelivery = {
      id: 'j-probe-err',
      token: 'tok-pe',
      cancelled: false,
      handledExternally: false,
    };
    active.add(dProbeErr);
    const prevErrs = errors.length;
    const prevFailed = failed.length;
    await renewDeliveryChunk(
      [dOldOk, dProbeErr],
      active,
      async (cmd) => {
        if (cmd.cmd === 'JobHeartbeatB') return { ok: true, data: { ok: true, count: 1 } };
        throw new CommandError('Internal server error');
      },
      () => false,
      (e) => errors.push(e),
      (ids) => failed.push(ids),
      (ids) => renewed.push(ids)
    );
    expect(errors.length).toBe(prevErrs + 1);
    expect(failed.length).toBe(prevFailed);
    expect(dProbeErr.lockLost).toBeUndefined();
  });

  test('legacy Worker exposes id and emits paused, resumed, and closing', async () => {
    const worker = new Worker('legacy-lc', async () => 'ok', { autorun: false });
    expect(worker.id).toBe(worker.workerId);
    const events: string[] = [];
    worker.on('paused', () => events.push('paused'));
    worker.on('resumed', () => events.push('resumed'));
    worker.on('closing', (msg) => events.push(`closing:${msg}`));

    worker.pause();
    worker.pause();
    worker.resume();
    worker.resume();
    await worker.close(true);
    expect(events).toEqual(['paused', 'resumed', 'closing:closing queue']);
  });
});
