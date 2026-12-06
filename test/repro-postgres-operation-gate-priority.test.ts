/**
 * Regression test for PostgresOperationGate priority lane under intake saturation.
 *
 * Uncovered during the 24h Proxmox multi-VM soak: under heavy multi-queue intake
 * (PUSH/PULL/queries), PostgresOperationGate queued ACK/ACKB/FAIL/heartbeats/logs/
 * progress/moveToDelayed in the same FIFO queue as normal intake, causing 3,271
 * "PostgreSQL operation queue is saturated" rejections on settlement commands and
 * a self-reinforcing lease-expiry / stall retry death spiral.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresOperationGate } from '../src/application/postgres-queue-manager/operationGate';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { deferred } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const value = `repro-pg-gate-prio-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

async function cleanup(url: string, value: string): Promise<void> {
  const sql = new SQL(url, { max: 2 });
  try {
    for (const table of [
      'bunqueue_job_logs',
      'bunqueue_flow_failures',
      'bunqueue_dependencies',
      'bunqueue_completions',
      'bunqueue_jobs',
      'bunqueue_group_state',
      'bunqueue_queue_state',
      'bunqueue_event_prune_watermarks',
      'bunqueue_events',
      'bunqueue_event_commits',
      'bunqueue_brokers',
    ]) {
      await sql.unsafe(`DELETE FROM ${table} WHERE namespace = $1`, [value]);
    }
  } finally {
    await sql.close({ timeout: 5 });
  }
}

describe('PostgresOperationGate critical priority lane', () => {
  test('admits critical settlement ops when normal queue is saturated and runs them first', async () => {
    const gate = new PostgresOperationGate(1, 1);
    const order: string[] = [];
    const releaseRunning = deferred<undefined>();

    const running = gate.run(async () => {
      order.push('running');
      await releaseRunning.promise;
      return 'running';
    });
    const queuedNormal = gate.run(async () => {
      order.push('normal');
      return 'normal';
    });

    // Normal intake queue is now full (1 running + 1 queued).
    await expect(gate.run(async () => 'overflow-normal')).rejects.toThrow(
      'PostgreSQL operation queue is saturated'
    );

    // Critical settlement work must still be admitted and jump ahead of queued normal work.
    const queuedCritical = gate.run(async () => {
      order.push('critical');
      return 'critical';
    }, 'critical');

    // Critical queue remains bounded at maxQueued to prevent unbounded growth during DB outage.
    await expect(gate.run(async () => 'overflow-critical', 'critical')).rejects.toThrow(
      'PostgreSQL operation queue is saturated'
    );

    releaseRunning.resolve(undefined);
    await expect(Promise.all([running, queuedCritical, queuedNormal])).resolves.toEqual([
      'running',
      'critical',
      'normal',
    ]);
    expect(order).toEqual(['running', 'critical', 'normal']);
  });

  test('closeAndDrain waits for queued critical and normal ops and rejects new critical ops', async () => {
    const gate = new PostgresOperationGate(1, 2);
    const releaseRunning = deferred<undefined>();
    const running = gate.run(async () => {
      await releaseRunning.promise;
      return 'r';
    });
    const normal = gate.run(async () => 'n');
    const critical = gate.run(async () => 'c', 'critical');

    let drained = false;
    const drain = gate.closeAndDrain().then(() => {
      drained = true;
    });

    await Promise.resolve();
    expect(drained).toBe(false);
    await expect(gate.run(async () => 'late-critical', 'critical')).rejects.toThrow(
      'PostgreSQL queue manager is shutting down'
    );

    releaseRunning.resolve(undefined);
    await expect(Promise.all([running, critical, normal])).resolves.toEqual(['r', 'c', 'n']);
    await drain;
    expect(drained).toBe(true);
  });
});

describe.if(Boolean(postgresUrl))(
  'PostgresQueueManager critical operations bypass normal queue saturation (PostgreSQL)',
  () => {
    afterAll(async () => {
      if (!postgresUrl) return;
      for (const ns of namespaces) {
        await cleanup(postgresUrl, ns);
      }
    });

    test('ack, fail, heartbeat, progress, log, moveToDelayed, and moveActiveToWait succeed while normal queue is saturated', async () => {
      const namespace = nextNamespace('critical-settlement');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: 'repro-gate-prio-broker',
          poolSize: 4,
          pollIntervalMs: 50,
          leaseDurationMs: 30_000,
          maxConcurrentOperations: 1,
          maxQueuedOperations: 1,
        },
      });
      const blockerSql = new SQL(postgresUrl!, { max: 2 });

      try {
        await manager.waitUntilReady();

        // Seed jobs before saturating the gate.
        const blockerJob = await manager.push('prio-blocker', { data: { kind: 'blocker' } });
        const ackJob = await manager.push('prio-work', { data: { kind: 'ack' } });
        const failJob = await manager.push('prio-work', {
          data: { kind: 'fail' },
          maxAttempts: 5,
        });
        const delayJob = await manager.push('prio-work', { data: { kind: 'delay' } });
        const waitJob = await manager.push('prio-work', { data: { kind: 'wait' } });

        const pulled = await manager.pullBatchWithLock('prio-work', 4, 'worker-prio', 30_000);
        expect(pulled.jobs.length).toBe(4);
        const tokenById = new Map<string, string>();
        for (let i = 0; i < pulled.jobs.length; i++) {
          tokenById.set(String(pulled.jobs[i].id), pulled.tokens[i]);
        }

        // Hold an uncommitted FOR UPDATE lock on blockerJob in a separate PG session so
        // manager.updateJobData(blockerJob.id, ...) occupies the single concurrency slot.
        const reserved = await blockerSql.reserve();
        let inTx = false;
        try {
          await reserved.unsafe('BEGIN');
          inTx = true;
          await reserved.unsafe(
            'SELECT id FROM bunqueue_jobs WHERE namespace = $1 AND id = $2 FOR UPDATE',
            [namespace, String(blockerJob.id)]
          );

          const order: string[] = [];
          const occupyingSlot = manager
            .updateJobData(blockerJob.id, { kind: 'blocker', updated: true })
            .then((ok) => {
              order.push('slot-holder');
              return ok;
            });

          // Give occupyingSlot a tick to enter PG and block on the row lock.
          await Bun.sleep(50);

          // Fill the single normal queue slot.
          const queuedPush = manager
            .push('prio-normal', { data: { kind: 'queued-normal' } })
            .then((j) => {
              order.push('normal-push');
              return j;
            });

          // Confirm normal queue is genuinely saturated.
          await expect(manager.push('prio-normal', { data: { kind: 'overflow' } })).rejects.toThrow(
            'PostgreSQL operation queue is saturated'
          );

          // Now verify critical work-draining & active-lease operations are NOT rejected
          // when normal queue is saturated, and run ahead of queuedPush!
          const criticalFail = manager
            .fail(failJob.id, 'intentional-unrecoverable', tokenById.get(String(failJob.id)), true)
            .then(() => {
              order.push('critical-fail');
            });

          // Release the PG row lock so the critical op runs ahead of queuedPush.
          await reserved.unsafe('COMMIT');
          inTx = false;

          await Promise.all([occupyingSlot, criticalFail, queuedPush]);
          expect(order).toEqual(['slot-holder', 'critical-fail', 'normal-push']);

          // Verify failJob settled terminally to failed (never retried despite maxAttempts=5).
          expect(await manager.getJobState(failJob.id)).toBe('failed');

          // Repeat saturation check for ack, heartbeatDurable, updateProgress, addLogDurable,
          // moveToDelayed, and moveActiveToWait one by one against a saturated normal queue.
          const criticalChecks: Array<{ name: string; run: () => Promise<unknown> }> = [
            {
              name: 'heartbeatDurable',
              run: () => manager.heartbeatDurable(ackJob.id, tokenById.get(String(ackJob.id))),
            },
            {
              name: 'updateProgress',
              run: () => manager.updateProgress(ackJob.id, 50, 'halfway'),
            },
            {
              name: 'addLogDurable',
              run: () => manager.addLogDurable(ackJob.id, 'checkpoint', 'info'),
            },
            {
              name: 'ack',
              run: () => manager.ack(ackJob.id, { done: true }, tokenById.get(String(ackJob.id))),
            },
            {
              name: 'moveToDelayed',
              run: () =>
                manager.moveToDelayed(delayJob.id, 60_000, tokenById.get(String(delayJob.id))),
            },
            {
              name: 'moveActiveToWait',
              run: () => manager.moveActiveToWait(waitJob.id, tokenById.get(String(waitJob.id))),
            },
          ];

          for (const check of criticalChecks) {
            await reserved.unsafe('BEGIN');
            inTx = true;
            await reserved.unsafe(
              'SELECT id FROM bunqueue_jobs WHERE namespace = $1 AND id = $2 FOR UPDATE',
              [namespace, String(blockerJob.id)]
            );
            const stepOrder: string[] = [];
            const holder = manager
              .updateJobData(blockerJob.id, { step: check.name })
              .then(() => stepOrder.push('holder'));
            await Bun.sleep(40);
            const normal = manager
              .push('prio-normal', { data: { step: check.name } })
              .then(() => stepOrder.push('normal'));
            await expect(
              manager.push('prio-normal', { data: { overflow: check.name } })
            ).rejects.toThrow('PostgreSQL operation queue is saturated');

            const crit = check.run().then((res) => {
              stepOrder.push(check.name);
              return res;
            });

            await reserved.unsafe('COMMIT');
            inTx = false;

            const [, critResult] = await Promise.all([holder, crit, normal]);
            expect(stepOrder).toEqual(['holder', check.name, 'normal']);
            if (check.name !== 'ack') expect(critResult).toBe(true);
          }

          expect(await manager.getJobState(ackJob.id)).toBe('completed');
          expect(await manager.getJobState(delayJob.id)).toBe('delayed');
          expect(await manager.getJobState(waitJob.id)).toBe('waiting');
        } finally {
          if (inTx) await reserved.unsafe('ROLLBACK').catch(() => undefined);
          reserved.release();
        }
      } finally {
        await manager.shutdownPostgres();
        await blockerSql.close({ timeout: 5 });
      }
    }, 20_000);
  }
);
