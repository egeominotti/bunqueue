/** Workerd certification route: v7 Queue group discovery, status, meta, deletion, and maintenance. */

import { GroupStatus, Queue } from 'bunqueue-client';
import { ensure, ensureEqual, queueOpts, uniq } from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

export async function certQueueGroupsV7(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-queue-groups-v7');
  const queue = new Queue<{ value: number }>(uniq('qgv7'), queueOpts(env));

  try {
    const added = await queue.addBulk([
      { name: 'a1', data: { value: 1 }, opts: { group: { id: 'alpha' }, durable: true } },
      { name: 'a2', data: { value: 2 }, opts: { group: { id: 'alpha' }, durable: true } },
      { name: 'b1', data: { value: 3 }, opts: { group: { id: 'beta' }, durable: true } },
      { name: 'b2', data: { value: 4 }, opts: { group: { id: 'beta' }, durable: true } },
      { name: 'g1', data: { value: 5 }, opts: { group: { id: 'gamma' }, durable: true } },
    ]);
    ensure(added.length === 5, 'failed to enqueue grouped jobs');

    await queue.pauseGroup('alpha');

    const groups = await tracker.invoke('Queue', 'getGroups', () => queue.getGroups());
    const sortedGroups = [...groups].sort((l, r) => l.id.localeCompare(r.id));
    ensureEqual(
      sortedGroups,
      [
        { id: 'alpha', status: GroupStatus.Paused },
        { id: 'beta', status: GroupStatus.Waiting },
        { id: 'gamma', status: GroupStatus.Waiting },
      ],
      'getGroups mismatch'
    );

    const groupsCount = await tracker.invoke('Queue', 'getGroupsCount', () =>
      queue.getGroupsCount()
    );
    ensure(groupsCount === 3, `getGroupsCount returned ${groupsCount}`);

    const countsByStatus = await tracker.invoke('Queue', 'getGroupsCountByStatus', () =>
      queue.getGroupsCountByStatus()
    );
    ensureEqual(
      countsByStatus,
      { limited: 0, maxed: 0, paused: 1, waiting: 2 },
      'getGroupsCountByStatus mismatch'
    );

    const pausedGroups = await tracker.invoke('Queue', 'getGroupsByStatus', () =>
      queue.getGroupsByStatus(GroupStatus.Paused)
    );
    ensureEqual(pausedGroups, [{ id: 'alpha', count: 2 }], 'getGroupsByStatus(paused) mismatch');

    const alphaStatus = await tracker.invoke('Queue', 'getGroupStatus', () =>
      queue.getGroupStatus('alpha')
    );
    ensure(alphaStatus === GroupStatus.Paused, `getGroupStatus(alpha) returned ${alphaStatus}`);
    ensure(
      (await queue.getGroupStatus('missing-wk-group')) === null,
      'getGroupStatus(missing) was not null'
    );

    await queue.setGroupConcurrency('beta', 3);
    await queue.setGroupRateLimit('beta', 5, 60_000);
    const meta = await tracker.invoke('Queue', 'getGroupMeta', () => queue.getGroupMeta('beta'));
    ensureEqual(
      meta,
      { concurrency: 3, limit: { max: 5, duration: 60_000 } },
      'getGroupMeta mismatch'
    );
    const removedMeta = await tracker.invoke('Queue', 'removeGroupMeta', () =>
      queue.removeGroupMeta('beta')
    );
    ensure(removedMeta === 1, `removeGroupMeta returned ${removedMeta}`);
    ensureEqual(await queue.getGroupMeta('beta'), {}, 'getGroupMeta after remove not empty');

    await queue.setGroupConcurrency('gamma', 2);
    const deletedConc = await tracker.invoke('Queue', 'deleteGroupConcurrency', () =>
      queue.deleteGroupConcurrency('gamma')
    );
    ensure(deletedConc === 1, `deleteGroupConcurrency returned ${deletedConc}`);
    ensure((await queue.getGroupConcurrency('gamma')) === null, 'concurrency override remained');

    await tracker.invoke('Queue', 'repairMaxedGroup', () => queue.repairMaxedGroup('beta', 4));
    ensure((await queue.getGroupConcurrency('beta')) === 4, 'repairMaxedGroup did not apply cap');

    await tracker.invoke('Queue', 'repairStalledKey', () => queue.repairStalledKey());
    ensure((await queue.getGroupsCount()) === 3, 'repairStalledKey altered pending groups');

    const orphans = await tracker.invoke('Queue', 'removeOrphanedJobs', () =>
      queue.removeOrphanedJobs(10)
    );
    ensure(
      Number.isInteger(orphans) && orphans >= 0,
      `removeOrphanedJobs returned invalid count: ${orphans}`
    );

    await tracker.invoke('Queue', 'deleteGroup', () => queue.deleteGroup('alpha'));
    ensure((await queue.getGroupJobsCount('alpha')) === 0, 'deleteGroup left alpha jobs');
    ensure((await queue.getGroupsCount()) === 2, 'getGroupsCount after deleteGroup mismatch');

    await tracker.invoke('Queue', 'deleteGroups', () => queue.deleteGroups());
    ensure((await queue.getGroupsCount()) === 0, 'deleteGroups left groups behind');

    return { records: tracker.toJSON(), errors: tracker.errors };
  } finally {
    await queue.obliterateAsync().catch(() => {});
    await queue.disconnect().catch(() => {});
  }
}
