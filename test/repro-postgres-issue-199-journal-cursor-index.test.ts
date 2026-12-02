import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import {
  loadPostgresJournalEventsAfter,
  type PostgresEventJournalCursor,
  type PostgresJournalEvent,
} from '../src/infrastructure/persistence/postgres/eventJournal';
import {
  cleanupPostgresNamespace,
  eventually,
  postgresRaceContext,
  postgresWaitingIds,
} from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-issue-199-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

interface CapturedSqlQuery {
  readonly text: string;
  readonly values: readonly unknown[];
}

interface ExplainPlanNode {
  readonly 'Node Type': string;
  readonly 'Relation Name'?: string;
  readonly 'Index Name'?: string;
  readonly 'Index Cond'?: string;
  readonly 'Actual Rows'?: number;
  readonly 'Actual Loops'?: number;
  readonly 'Shared Hit Blocks'?: number;
  readonly 'Shared Read Blocks'?: number;
  readonly Plans?: readonly ExplainPlanNode[];
}

function captureSqlContext(base: PostgresContext, captured: CapturedSqlQuery[]): PostgresContext {
  const proxy = new Proxy(base.sql, {
    apply(target, thisArg, argArray) {
      const [first, ...values] = argArray as [unknown, ...unknown[]];
      if (Array.isArray(first) && 'raw' in first) {
        const parts = first as TemplateStringsArray;
        let text = parts[0] ?? '';
        for (let i = 1; i < parts.length; i++) {
          text += `$${i}${parts[i] ?? ''}`;
        }
        captured.push({ text, values });
      }
      return Reflect.apply(target, thisArg, argArray);
    },
  });
  return { ...base, sql: proxy };
}

function parseExplainPlan(rows: readonly Record<string, unknown>[]): ExplainPlanNode {
  const raw = rows[0]?.['QUERY PLAN'];
  const parsed = (typeof raw === 'string' ? JSON.parse(raw) : raw) as Array<{
    Plan: ExplainPlanNode;
  }>;
  if (!parsed?.[0]?.Plan) {
    throw new Error(`Unexpected EXPLAIN JSON output: ${JSON.stringify(rows)}`);
  }
  return parsed[0].Plan;
}

function collectPlanNodes(root: ExplainPlanNode): ExplainPlanNode[] {
  const nodes: ExplainPlanNode[] = [];
  const stack: ExplainPlanNode[] = [root];
  while (stack.length > 0) {
    const node = stack.pop()!;
    nodes.push(node);
    if (node.Plans) {
      for (const child of node.Plans) stack.push(child);
    }
  }
  return nodes;
}

async function explainCaptured(
  sql: SQL,
  query: CapturedSqlQuery,
  mode: 'analyze' | 'generic'
): Promise<ExplainPlanNode> {
  const rows =
    mode === 'analyze'
      ? ((await sql.unsafe(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${query.text}`, [
          ...query.values,
        ])) as Record<string, unknown>[])
      : ((await sql.unsafe(`EXPLAIN (GENERIC_PLAN, FORMAT JSON) ${query.text}`)) as Record<
          string,
          unknown
        >[]);
  return parseExplainPlan(rows);
}

function assertBoundedReplayIndexPlan(plan: ExplainPlanNode, maxActualRows?: number): void {
  const nodes = collectPlanNodes(plan);
  const replayScan = nodes.find(
    (node) =>
      node['Index Name'] === 'bunqueue_event_commits_replay_idx' &&
      (node['Node Type'] === 'Index Scan' || node['Node Type'] === 'Index Only Scan')
  );
  expect(replayScan, `Expected replay index scan, got plan: ${JSON.stringify(plan)}`).toBeDefined();
  expect(
    replayScan?.['Index Cond'] ?? '',
    `Expected commit_seq >= index bound, got: ${replayScan?.['Index Cond'] ?? '(none)'}`
  ).toMatch(/commit_seq\s*>=/);

  const seqScans = nodes.filter(
    (node) =>
      node['Node Type'] === 'Seq Scan' &&
      (node['Relation Name'] === 'bunqueue_events' ||
        node['Relation Name'] === 'bunqueue_event_commits')
  );
  expect(seqScans).toEqual([]);

  if (maxActualRows !== undefined) {
    const scannedRows = (replayScan?.['Actual Rows'] ?? 0) * (replayScan?.['Actual Loops'] ?? 1);
    expect(scannedRows).toBeLessThanOrEqual(maxActualRows);
  }
}

async function seedJournalHistory(
  manager: PostgresQueueManager,
  sql: SQL,
  queues: readonly string[],
  commitsPerQueue: number
): Promise<void> {
  const concurrency = 25;
  for (let round = 0; round < commitsPerQueue; round += concurrency) {
    const end = Math.min(round + concurrency, commitsPerQueue);
    const pending: Promise<unknown>[] = [];
    for (let i = round; i < end; i++) {
      for (const queue of queues) {
        pending.push(manager.push(queue, { data: { queue, seq: i } }));
      }
    }
    await Promise.all(pending);
  }
  await sql`ANALYZE bunqueue_event_commits`;
  await sql`ANALYZE bunqueue_events`;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) await cleanupPostgresNamespace(postgresUrl, value);
});

describe('issue #199: PostgreSQL journal read uses commit_seq cursor bound on replay index', () => {
  test.skipIf(!postgresUrl)(
    'bounds replay index scan at cursor commit_seq on tail polls, idle polls, and generic plans',
    async () => {
      const value = namespace('plan');
      const queues = ['q1', 'q2', 'q3', 'q4', 'q5'];
      const manager = new PostgresQueueManager({
        maxQueueEvents: 2_000,
        postgres: {
          url: postgresUrl!,
          namespace: value,
          brokerId: 'plan-broker',
          pollIntervalMs: 500,
        },
      });
      const sql = new SQL(postgresUrl!, { max: 2 });

      try {
        await manager.waitUntilReady();
        // 5 queues x 600 individual commits = 3,000 commits in the namespace.
        await seedJournalHistory(manager, sql, queues, 600);

        // Add multi-event batch commits at the tail so cursor boundaries inside a commit exist.
        await manager.pushBatch('q1', [
          { data: { batch: 1, item: 1 } },
          { data: { batch: 1, item: 2 } },
          { data: { batch: 1, item: 3 } },
          { data: { batch: 1, item: 4 } },
        ]);
        await manager.pushBatch('q2', [
          { data: { batch: 2, item: 1 } },
          { data: { batch: 2, item: 2 } },
          { data: { batch: 2, item: 3 } },
        ]);
        await sql`ANALYZE bunqueue_event_commits`;
        await sql`ANALYZE bunqueue_events`;

        const [{ max_seq: maxSeqRaw, max_id: maxIdRaw }] = await sql<
          Array<{ max_seq: number | string | bigint; max_id: number | string | bigint }>
        >`
          SELECT
            (SELECT MAX(commit_seq) FROM bunqueue_event_commits
             WHERE namespace = ${value} AND commit_seq IS NOT NULL) AS max_seq,
            (SELECT MAX(id) FROM bunqueue_events WHERE namespace = ${value}) AS max_id
        `;
        const maxSeq = Number(maxSeqRaw);
        const maxId = Number(maxIdRaw);
        expect(maxSeq).toBeGreaterThanOrEqual(3_000);

        const baseCtx = postgresRaceContext(manager, sql);
        const captured: CapturedSqlQuery[] = [];
        const spyCtx = captureSqlContext(baseCtx, captured);

        // 1. Normal tail poll (20 commits behind head)
        const tailCursor: PostgresEventJournalCursor = { commitSeq: maxSeq - 20, eventId: 0 };
        const tailEntries = await loadPostgresJournalEventsAfter(spyCtx, tailCursor, 1000);
        expect(tailEntries.length).toBeGreaterThanOrEqual(20);
        const tailQuery = captured.at(-1)!;
        const tailPlan = await explainCaptured(sql, tailQuery, 'analyze');
        assertBoundedReplayIndexPlan(tailPlan, 60);

        // 2. Generic plan (prepared statement) must also preserve the commit_seq >= index bound
        const genericPlan = await explainCaptured(sql, tailQuery, 'generic');
        assertBoundedReplayIndexPlan(genericPlan);

        // 3. Idle broker poll at exact journal head returns [] and still uses bounded index scan
        const idleCursor: PostgresEventJournalCursor = { commitSeq: maxSeq, eventId: maxId };
        const idleEntries = await loadPostgresJournalEventsAfter(spyCtx, idleCursor, 1000);
        expect(idleEntries).toEqual([]);
        const idlePlan = await explainCaptured(sql, captured.at(-1)!, 'analyze');
        assertBoundedReplayIndexPlan(idlePlan, 5);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    },
    60_000
  );

  test.skipIf(!postgresUrl)(
    'preserves exact ordering across (0,0), mid-commit boundaries, pagination, and multi-broker catch-up',
    async () => {
      const value = namespace('semantics');
      const queue = 'journal-semantics';
      const writer = new PostgresQueueManager({
        maxQueueEvents: 500,
        postgres: { url: postgresUrl!, namespace: value, brokerId: 'writer', pollIntervalMs: 50 },
      });
      const reader = new PostgresQueueManager({
        maxQueueEvents: 500,
        postgres: { url: postgresUrl!, namespace: value, brokerId: 'reader', pollIntervalMs: 50 },
      });
      const sql = new SQL(postgresUrl!, { max: 2 });

      try {
        await writer.waitUntilReady();
        await reader.waitUntilReady();

        const first = await writer.push(queue, { data: { step: 'single-1' } });
        const batch = await writer.pushBatch(queue, [
          { data: { step: 'batch-1' } },
          { data: { step: 'batch-2' } },
          { data: { step: 'batch-3' } },
          { data: { step: 'batch-4' } },
        ]);
        const last = await writer.push(queue, { data: { step: 'single-2' } });
        const expectedJobIds = [first.id, ...batch, last.id].map(String).sort();

        const ctx = postgresRaceContext(writer, sql);

        // Start cursor (0, 0) returns all events in (commitSeq, event.id) order.
        const allEntries = await loadPostgresJournalEventsAfter(
          ctx,
          { commitSeq: 0, eventId: 0 },
          1000
        );
        expect(allEntries.length).toBeGreaterThanOrEqual(6);
        for (let i = 1; i < allEntries.length; i++) {
          const prev = allEntries[i - 1]!;
          const curr = allEntries[i]!;
          const ordered =
            curr.commitSeq > prev.commitSeq ||
            (curr.commitSeq === prev.commitSeq && curr.event.id > prev.event.id);
          expect(ordered).toBe(true);
        }

        // Mid-commit cursor: start right after the first event of the 4-job batch commit.
        // A broken `commit_seq >` condition would drop the remaining 3 events of the same commit.
        const byCommit = new Map<number, PostgresJournalEvent[]>();
        for (const entry of allEntries) {
          byCommit.set(entry.commitSeq, [...(byCommit.get(entry.commitSeq) ?? []), entry]);
        }
        const multiCommit = [...byCommit.values()].find((group) => group.length >= 4);
        expect(multiCommit).toBeDefined();
        const midCursor: PostgresEventJournalCursor = {
          commitSeq: multiCommit![0]!.commitSeq,
          eventId: multiCommit![0]!.event.id,
        };
        const afterMid = await loadPostgresJournalEventsAfter(ctx, midCursor, 1000);
        const expectedAfterMid = allEntries.filter(
          (entry) =>
            entry.commitSeq > midCursor.commitSeq ||
            (entry.commitSeq === midCursor.commitSeq && entry.event.id > midCursor.eventId)
        );
        expect(afterMid.map((e) => [e.commitSeq, e.event.id, e.event.jobId])).toEqual(
          expectedAfterMid.map((e) => [e.commitSeq, e.event.id, e.event.jobId])
        );
        // Explicitly verify remaining events from the same commitSeq were returned.
        expect(afterMid.filter((e) => e.commitSeq === midCursor.commitSeq).length).toBe(
          multiCommit!.length - 1
        );

        // Paginated scan with small limit reproduces the exact full stream.
        const paged: PostgresJournalEvent[] = [];
        let cursor: PostgresEventJournalCursor = { commitSeq: 0, eventId: 0 };
        while (true) {
          const chunk = await loadPostgresJournalEventsAfter(ctx, cursor, 2);
          if (chunk.length === 0) break;
          paged.push(...chunk);
          const tail = chunk.at(-1)!;
          cursor = { commitSeq: tail.commitSeq, eventId: tail.event.id };
        }
        expect(paged.map((e) => [e.commitSeq, e.event.id, e.event.jobId])).toEqual(
          allEntries.map((e) => [e.commitSeq, e.event.id, e.event.jobId])
        );

        // End-to-end multi-broker convergence via real PostgresEventStream polling/notifications.
        expect(
          await eventually(
            () => postgresWaitingIds(reader, queue).join() === expectedJobIds.join(),
            5_000
          )
        ).toBe(true);
      } finally {
        await Promise.allSettled([
          writer.shutdownPostgres(),
          reader.shutdownPostgres(),
          sql.close({ timeout: 5 }),
        ]);
      }
    },
    30_000
  );
});
