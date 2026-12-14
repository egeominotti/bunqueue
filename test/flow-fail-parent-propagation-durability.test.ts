/**
 * Durability of a failParentOnFailure propagation: a parent that its child moves to
 * `failed` commits its own policy record (toward its parent) with its DLQ move, and the
 * startup outbox replay propagates the same way. A broker that dies between "mid failed"
 * and "grandparent updated", or before "mid failed", still resolves the grandparent on
 * the next start. A middle node without a policy keeps the grandparent waiting.
 */
import type { Database } from 'bun:sqlite';
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { jobId, type JobId } from '../src/domain/types/job';

type Policy =
  | 'failParentOnFailure'
  | 'ignoreDependencyOnFailure'
  | 'removeDependencyOnFailure'
  | 'continueParentOnFailure';

const POLICIES: Policy[] = [
  'failParentOnFailure',
  'ignoreDependencyOnFailure',
  'removeDependencyOnFailure',
  'continueParentOnFailure',
];

const QUEUE = 'fpof-propagation-durability';
const directories: string[] = [];
const managers: QueueManager[] = [];

afterEach(() => {
  for (const manager of managers.splice(0)) {
    try {
      manager.shutdown();
    } catch {
      // Already shut down by the scenario.
    }
  }
  for (const directory of directories.splice(0)) {
    rmSync(directory, { recursive: true, force: true });
  }
});

function tempDataPath(): string {
  const directory = mkdtempSync(join(tmpdir(), 'bunqueue-fpof-propagation-durability-'));
  directories.push(directory);
  return join(directory, 'queue.db');
}

function open(dataPath: string): QueueManager {
  const manager = new QueueManager({ dataPath, stallCheckMs: 60_000 });
  managers.push(manager);
  return manager;
}

function close(manager: QueueManager): void {
  managers.splice(managers.indexOf(manager), 1);
  manager.shutdown();
}

function sqliteDb(manager: QueueManager): Database {
  return (manager as unknown as { storage: { db: Database } }).storage.db;
}

function escapeSql(value: string): string {
  return value.replaceAll("'", "''");
}

/**
 * Simulate a broker crash right before `targetId` commits its durable propagation step
 * using native SQLite BEFORE INSERT (dlq) and BEFORE UPDATE (jobs) triggers. Prior
 * transactions (e.g. the leaf's DLQ + flow_failures outbox, and for step 1 the middle
 * node's DLQ + flow_failures outbox) commit normally; `targetId`'s transaction rolls back,
 * so only startup outbox replay can finish propagation on the next start.
 */
function installCrashTriggersForJob(manager: QueueManager, targetId: JobId): void {
  const db = sqliteDb(manager);
  const escapedId = escapeSql(String(targetId));
  db.run(
    `CREATE TEMP TRIGGER bq_test_crash_dlq_insert BEFORE INSERT ON dlq
     WHEN NEW.job_id = '${escapedId}'
     BEGIN
       SELECT RAISE(ABORT, 'simulated crash before parent dlq commit');
     END;`
  );
  db.run(
    `CREATE TEMP TRIGGER bq_test_crash_jobs_update BEFORE UPDATE ON jobs
     WHEN NEW.id = '${escapedId}'
     BEGIN
       SELECT RAISE(ABORT, 'simulated crash before parent state update');
     END;`
  );
}

/** Inspect the durable SQLite state on disk (the state that survives a broker crash). */
function persistedState(manager: QueueManager, id: JobId): string | null {
  const db = sqliteDb(manager);
  const dlqRow = db
    .query<{ job_id: string }, [string]>('SELECT job_id FROM dlq WHERE job_id = ? LIMIT 1')
    .get(String(id));
  if (dlqRow) return 'failed';
  const jobRow = db
    .query<{ state: string }, [string]>('SELECT state FROM jobs WHERE id = ?')
    .get(String(id));
  return jobRow?.state ?? null;
}

interface Chain {
  readonly ids: JobId[];
}

/** A linear chain root <- ... <- leaf; `policies[i]` belongs to node i + 1. */
async function pushChain(
  manager: QueueManager,
  label: string,
  policies: Array<Policy | null>
): Promise<Chain> {
  const ids = [jobId(`${label}-root`)];
  for (let index = 0; index < policies.length; index++) ids.push(jobId(`${label}-n${index + 1}`));
  for (let index = 0; index < ids.length; index++) {
    const childId = ids[index + 1];
    const parentId = ids[index - 1];
    const policy = index === 0 ? null : policies[index - 1];
    await manager.push(QUEUE, {
      ...(policy ? { [policy]: true } : {}),
      customId: String(ids[index]),
      data: parentId ? { __parentId: String(parentId), __parentQueue: QUEUE } : {},
      ...(childId ? { dependsOn: [childId], childrenIds: [childId] } : {}),
      ...(parentId ? { parentId } : {}),
      durable: true,
      maxAttempts: 1,
    });
  }
  return { ids };
}

async function failLeafWithExpectedCrash(
  manager: QueueManager,
  leafId: JobId,
  expectCrash: boolean
): Promise<void> {
  const pulled = await manager.pull(QUEUE);
  expect(pulled?.id).toBe(leafId);
  if (expectCrash) {
    await expect(manager.fail(leafId, 'boom')).rejects.toThrow('simulated crash');
  } else {
    await manager.fail(leafId, 'boom');
  }
  expect(persistedState(manager, leafId)).toBe('failed');
}

async function expectGrandparent(
  manager: QueueManager,
  policy: Policy,
  grandparentId: JobId,
  midId: JobId
): Promise<void> {
  expect(await manager.getJobState(midId)).toBe('failed');
  const state = await manager.getJobState(grandparentId);
  if (policy === 'failParentOnFailure') {
    expect(state).toBe('failed');
    return;
  }
  expect(state).toBe('waiting');
  const key = `${QUEUE}:${String(midId)}`;
  if (policy === 'ignoreDependencyOnFailure') {
    const ignored = await manager.getIgnoredChildrenFailures(grandparentId);
    expect(ignored[key]).toContain('failed: boom');
  }
  if (policy === 'continueParentOnFailure') {
    const failed = await manager.getFailedChildrenValues(grandparentId);
    expect(failed[key]).toContain('failed: boom');
  }
}

const CRASH_POINTS = [
  { name: 'after the middle node failed', steps: 1 },
  { name: 'before the middle node failed', steps: 0 },
] as const;

describe('a propagated flow policy survives a crash', () => {
  for (const crash of CRASH_POINTS) {
    for (const policy of POLICIES) {
      test(`crash ${crash.name}: ${policy} on the middle node`, async () => {
        const dataPath = tempDataPath();
        const crashed = open(dataPath);
        const label = `s${crash.steps}-${policy}`;
        const { ids } = await pushChain(crashed, label, [policy, 'failParentOnFailure']);
        const [grandparentId, midId, leafId] = ids;
        installCrashTriggersForJob(crashed, crash.steps === 0 ? midId : grandparentId);
        await failLeafWithExpectedCrash(crashed, leafId, true);
        expect(persistedState(crashed, midId)).toBe(
          crash.steps === 0 ? 'waiting-children' : 'failed'
        );
        expect(persistedState(crashed, grandparentId)).toBe('waiting-children');
        close(crashed);

        const recovered = open(dataPath);
        await expectGrandparent(recovered, policy, grandparentId, midId);
        close(recovered);

        // A later restart replays the retained records without changing the outcome.
        const again = open(dataPath);
        await expectGrandparent(again, policy, grandparentId, midId);
      }, 15_000);
    }

    test(`crash ${crash.name}: no policy on the middle node keeps it waiting`, async () => {
      const dataPath = tempDataPath();
      const crashed = open(dataPath);
      const { ids } = await pushChain(crashed, `s${crash.steps}-none`, [
        null,
        'failParentOnFailure',
      ]);
      const [grandparentId, midId, leafId] = ids;
      installCrashTriggersForJob(crashed, crash.steps === 0 ? midId : grandparentId);
      await failLeafWithExpectedCrash(crashed, leafId, crash.steps === 0);
      expect(persistedState(crashed, midId)).toBe(
        crash.steps === 0 ? 'waiting-children' : 'failed'
      );
      expect(persistedState(crashed, grandparentId)).toBe('waiting-children');
      close(crashed);

      const recovered = open(dataPath);
      expect(await recovered.getJobState(midId)).toBe('failed');
      expect(await recovered.getJobState(grandparentId)).toBe('waiting-children');
    }, 15_000);
  }

  test('the startup replay propagates failParentOnFailure through four levels', async () => {
    const dataPath = tempDataPath();
    const crashed = open(dataPath);
    const fpof = 'failParentOnFailure' as const;
    const { ids } = await pushChain(crashed, 'deep', [fpof, fpof, fpof]);
    installCrashTriggersForJob(crashed, ids[2]);
    await failLeafWithExpectedCrash(crashed, ids[3], true);
    for (const id of ids.slice(0, 3)) {
      expect(persistedState(crashed, id)).toBe('waiting-children');
    }
    close(crashed);

    const recovered = open(dataPath);
    for (const id of ids) expect(await recovered.getJobState(id)).toBe('failed');
  }, 15_000);
});
