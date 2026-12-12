/**
 * Act 7: 2-Broker Active-Active PostgreSQL 19 HA + live SIGKILL failover +
 * PostgreSQL FlowProducer trees + PostgreSQL Workflow Engine.
 */
import { FlowProducer, Queue, Worker } from '../../src/client';
import { Engine, Workflow } from '../../src/client/workflow';
import { assert, type OmegaContext, reservePortPair, spawnBroker, waitFor } from './harness';

export async function runAct7PostgresHa(ctx: OmegaContext): Promise<Record<string, unknown>> {
  if (!ctx.pgUrl) {
    assert(
      !ctx.requirePostgres,
      'OMEGA_REQUIRE_POSTGRES=1 is set but BUNQUEUE_TEST_POSTGRES_URL is empty',
      ctx.failures
    );
    return { status: 'SKIPPED_NO_PG_URL' };
  }

  const token = 'omega-pg-tok';
  const portsA = reservePortPair();
  let portsB = reservePortPair();
  while (
    portsB.tcpPort === portsA.tcpPort ||
    portsB.tcpPort === portsA.httpPort ||
    portsB.httpPort === portsA.tcpPort ||
    portsB.httpPort === portsA.httpPort
  ) {
    portsB = reservePortPair();
  }

  const pgBrokerBase = {
    BUNQUEUE_STORAGE_DRIVER: 'postgres',
    BUNQUEUE_POSTGRES_URL: ctx.pgUrl,
    BUNQUEUE_POSTGRES_NAMESPACE: `omega_ha_${Date.now()}`,
    BUNQUEUE_POSTGRES_LEASE_DURATION_MS: '1000',
    BUNQUEUE_POSTGRES_LOCK_TIMEOUT_MS: '5000',
    BUNQUEUE_POSTGRES_POLL_INTERVAL_MS: '25',
    HOST: '127.0.0.1',
    AUTH_TOKENS: token,
  };

  const bA = await spawnBroker(
    {
      ...pgBrokerBase,
      BUNQUEUE_BROKER_ID: 'omega-ha-a',
      TCP_PORT: String(portsA.tcpPort),
      HTTP_PORT: String(portsA.httpPort),
    },
    portsA.httpPort,
    ctx.failures
  );
  const bB = await spawnBroker(
    {
      ...pgBrokerBase,
      BUNQUEUE_BROKER_ID: 'omega-ha-b',
      TCP_PORT: String(portsB.tcpPort),
      HTTP_PORT: String(portsB.httpPort),
    },
    portsB.httpPort,
    ctx.failures
  );

  const connA = {
    host: '127.0.0.1',
    port: portsA.tcpPort,
    token,
    poolSize: 4,
    commandTimeout: 2000,
    autoReconnect: false,
  };
  const connB = { host: '127.0.0.1', port: portsB.tcpPort, token, poolSize: 4 };

  const qA = new Queue<{ seq: number }>('omega-pg-ha', { embedded: false, connection: connA });
  const fpA = new FlowProducer({ embedded: false, connection: connA });

  const pgSeen = new Set<number>();
  const brokerASeen = new Set<number>();
  const brokerBPostKillSeen = new Set<number>();
  const pgFlowChild = new Set<number>();
  const pgFlowParent = new Set<number>();
  let pgFlowViolation = false;
  let brokerAKilled = false;

  let wA: Worker<{ seq: number }> | null = null;
  let wB: Worker<{ seq: number }> | null = null;
  let wFc: Worker<{ t: number }> | null = null;
  let wFp: Worker<{ t: number }> | null = null;
  let pgEng: Engine | null = null;

  try {
    for (let b = 0; b < 3; b++) {
      await qA.addBulk(
        Array.from({ length: 100 }, (_, i) => ({
          name: 'pg',
          data: { seq: b * 100 + i },
          opts: { removeOnComplete: true },
        }))
      );
    }
    for (let t = 0; t < 10; t++) {
      await fpA.add({
        name: `pg-root-${t}`,
        queueName: 'omega-pg-flow-p',
        data: { t },
        children: [{ name: `pg-c-${t}`, queueName: 'omega-pg-flow-c', data: { t } }],
      });
    }

    // Start Broker A worker first so Broker A provably holds & processes active jobs before SIGKILL.
    wA = new Worker<{ seq: number }>(
      'omega-pg-ha',
      async (job) => {
        brokerASeen.add(job.data.seq);
        pgSeen.add(job.data.seq);
        await Bun.sleep(10);
        return { ok: 1 };
      },
      { embedded: false, connection: connA, concurrency: 8, lockDuration: 1200 }
    );
    wA.on('error', () => {});

    await waitFor(
      () => brokerASeen.size >= 40,
      10_000,
      'Broker A processed >= 40 PG HA jobs before SIGKILL',
      ctx.failures
    );

    bA.kill('SIGKILL');
    await bA.exited;
    brokerAKilled = true;
    await Promise.allSettled([wA.close(true), qA.disconnect(), fpA.close()]);
    wA = null;

    // Now start Broker B workers to prove full failover + lease expiry takeover on PostgreSQL!
    wB = new Worker<{ seq: number }>(
      'omega-pg-ha',
      async (job) => {
        if (brokerAKilled) brokerBPostKillSeen.add(job.data.seq);
        pgSeen.add(job.data.seq);
        return { ok: 1 };
      },
      { embedded: false, connection: connB, concurrency: 12, lockDuration: 1200 }
    );
    wFc = new Worker<{ t: number }>(
      'omega-pg-flow-c',
      async (job) => {
        pgFlowChild.add(job.data.t);
        return { ok: 1 };
      },
      { embedded: false, connection: connB, concurrency: 8 }
    );
    wFp = new Worker<{ t: number }>(
      'omega-pg-flow-p',
      async (job) => {
        if (!pgFlowChild.has(job.data.t)) pgFlowViolation = true;
        pgFlowParent.add(job.data.t);
        return { ok: 1 };
      },
      { embedded: false, connection: connB, concurrency: 8 }
    );

    await waitFor(
      () => pgSeen.size === 300,
      25_000,
      'all 300 PG HA jobs via Broker B',
      ctx.failures
    );
    await waitFor(
      () => pgFlowParent.size === 10,
      15_000,
      'all 10 PG FlowProducer trees via Broker B',
      ctx.failures
    );
    assert(
      brokerASeen.size >= 40,
      `Broker A processed too few jobs: ${brokerASeen.size}`,
      ctx.failures
    );
    assert(
      brokerBPostKillSeen.size >= 1,
      `Broker B took over 0 jobs after Broker A SIGKILL`,
      ctx.failures
    );
    assert(!pgFlowViolation, 'PG HA FlowProducer parent ran before child', ctx.failures);

    const pgWf = new Workflow<{ x: number }>('omega-pg-wf')
      .step('s1', async ({ input }) => ({ y: input.x + 7 }))
      .step('s2', async ({ steps }) => ({ z: (steps.s1 as { y: number }).y * 3 }));
    pgEng = new Engine({ postgres: { url: ctx.pgUrl }, embedded: false, connection: connB });
    pgEng.register(pgWf);
    const pgRuns = await Promise.all(
      Array.from({ length: 10 }, (_, i) => pgEng!.start('omega-pg-wf', { x: i }))
    );
    await waitFor(
      async () =>
        (await Promise.all(pgRuns.map((r) => pgEng!.getExecutionAsync(r.id)))).every(
          (e) => e?.state === 'completed'
        ),
      20_000,
      '10 PostgreSQL workflows completed',
      ctx.failures
    );
    for (let i = 0; i < 10; i++) {
      const exec = await pgEng.getExecutionAsync(pgRuns[i].id);
      const actualZ = (exec?.steps.s2?.result as { z?: number } | undefined)?.z;
      const expectedZ = (i + 7) * 3;
      assert(
        actualZ === expectedZ,
        `PG workflow ${i} expected z=${expectedZ}, got ${String(actualZ)}`,
        ctx.failures
      );
    }

    return {
      status: 'PASS',
      brokerAPreKillProcessed: brokerASeen.size,
      brokerBPostKillProcessed: brokerBPostKillSeen.size,
      haJobsCompletedAfterBrokerASigkill: pgSeen.size,
      haFlowTreesCompleted: pgFlowParent.size,
      pgWorkflowsCompleted: 10,
    };
  } finally {
    await Promise.allSettled([
      pgEng?.close(true),
      wA?.close(true),
      wB?.close(),
      wFc?.close(),
      wFp?.close(),
      qA.disconnect(),
      fpA.close(),
    ]);
    try {
      bA.kill('SIGKILL');
    } catch {
      // Already exited.
    }
    bB.kill('SIGTERM');
    await Promise.allSettled([bA.exited, bB.exited]);
  }
}
