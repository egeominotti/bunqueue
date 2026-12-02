import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { executeTopAction } from '../src/cli/top/actions';
import { parseTopArgs } from '../src/cli/top/args';
import { TopTcpClient } from '../src/cli/top/client';
import { createDemoDataSource } from '../src/cli/top/demo';
import { runInteractiveTui, type TopInteractiveIo } from '../src/cli/top/interactive';
import { renderFrame } from '../src/cli/top/render';
import { applySnapshot, createInitialState, reduceKey } from '../src/cli/top/state';
import type { TopDataSource, TopState, WorkflowSnapshot } from '../src/cli/top/types';
import { createTopWorkflowBackend } from '../src/cli/top/workflowSource';
import { shutdownManager } from '../src/client/manager';
import { Engine, Workflow } from '../src/client/workflow';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';

const REPO_ROOT = join(import.meta.dir, '..');
const ENTRY = join(REPO_ROOT, 'src/main.ts');

let qm: QueueManager | null = null;
let server: TcpServer | null = null;
let engine: Engine | null = null;
let tempDir: string | null = null;

afterEach(async () => {
  await engine?.close(true).catch(() => {});
  engine = null;
  server?.stop();
  server = null;
  qm?.shutdown();
  qm = null;
  if (tempDir) {
    rmSync(tempDir, { recursive: true, force: true });
    tempDir = null;
  }
});

async function runTopCli(args: string[]): Promise<{
  exitCode: number;
  stdout: string;
  stderr: string;
}> {
  const env: Record<string, string> = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (
      v !== undefined &&
      ![
        'FORCE_COLOR',
        'NO_COLOR',
        'BQ_TOKEN',
        'BUNQUEUE_TOKEN',
        'BUNQUEUE_WORKFLOW_DB',
        'BUNQUEUE_WORKFLOW_POSTGRES_URL',
        'BUNQUEUE_WORKFLOW_POSTGRES_NAMESPACE',
        'BUNQUEUE_MCP_WORKFLOW_DB',
        'BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL',
      ].includes(k)
    ) {
      env[k] = v;
    }
  }
  const proc = Bun.spawn([process.execPath, '--no-env-file', ENTRY, ...args], {
    cwd: REPO_ROOT,
    env,
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  return { exitCode, stdout, stderr };
}

async function waitFor<T>(
  fn: () => Promise<T | null>,
  label: string,
  timeoutMs = 4000
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await fn();
    if (val !== null) return val;
    await Bun.sleep(25);
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}`);
}

describe('bunqueue top [7] Workflows', () => {
  test('rejects mutually exclusive --workflow-db and --workflow-pg with exit 2', async () => {
    const res = await runTopCli([
      'top',
      '--workflow-db',
      '/tmp/a.db',
      '--workflow-pg',
      'postgres://localhost/test',
      '--once',
    ]);
    expect(res.exitCode).toBe(2);
    expect(res.stderr).toContain('Cannot configure both --workflow-db');
  });

  test('renders simulated workflows in --demo --view workflows (--once and --json)', async () => {
    const plain = await runTopCli(['top', '--demo', '--view', 'workflows', '--once']);
    expect(plain.exitCode).toBe(0);
    expect(plain.stdout).toContain('[7] Wf(5)');
    expect(plain.stdout).toContain('wf-ord-8491');
    expect(plain.stdout).toContain('order-fulfillment');
    expect(plain.stdout).toContain('gate:payment.approved');
    expect(plain.stdout).toContain('comp-stuck');

    const json = await runTopCli(['top', '--demo', '--view', 'workflows', '--json']);
    expect(json.exitCode).toBe(0);
    const parsed = JSON.parse(json.stdout) as { ok: boolean; workflows: WorkflowSnapshot };
    expect(parsed.ok).toBe(true);
    expect(parsed.workflows.configured).toBe(true);
    expect(parsed.workflows.backend).toBe('demo');
    expect(parsed.workflows.summary.total).toBe(5);
    expect(parsed.workflows.summary.waiting).toBe(2);
    expect(parsed.workflows.summary.stuck).toBe(1);
  });

  test('interactive reducer drills into workflow steps and wakes waitFor gate via signal prompt', async () => {
    const opts = parseTopArgs(['--demo', '--view', 'workflows']);
    const demo = createDemoDataSource('2.9.24-demo');
    let state: TopState = createInitialState(opts);
    state = applySnapshot(state, await demo.fetchSnapshot());
    state = { ...state, workflows: await demo.fetchWorkflows!(opts.dlqLimit) };

    const ordIdx = state.workflows!.executions.findIndex((r) => r.id === 'wf-ord-8491');
    expect(ordIdx).toBeGreaterThanOrEqual(0);
    state = { ...state, selectedIndex: ordIdx };

    // Enter drills into Workflow Inspect overlay
    const enterRes = reduceKey(state, { name: 'enter' });
    expect(enterRes.state.inspectWorkflowId).toBe('wf-ord-8491');
    expect(enterRes.action).toEqual({ type: 'inspect-workflow', executionId: 'wf-ord-8491' });
    state = enterRes.state;
    await executeTopAction(
      demo,
      enterRes.action!,
      opts,
      () => state,
      (s) => {
        state = s;
      },
      async () => {},
      () => {}
    );
    expect(state.inspectWorkflowData?.steps.length).toBe(3);
    const inspectFrame = renderFrame(state, 110, 28, false);
    expect(inspectFrame).toContain('Workflow: wf-ord-8491');
    expect(inspectFrame).toContain('authorize-card');

    // Pressing `s` prefills `payment.approved={}` and Enter delivers signal
    const sigPrompt = reduceKey(state, { name: 'char', char: 's' });
    expect(sigPrompt.state.inputPrompt?.kind).toBe('signal-workflow');
    expect(sigPrompt.state.inputPrompt?.value).toBe('payment.approved={}');
    const submitRes = reduceKey(sigPrompt.state, { name: 'enter' });
    expect(submitRes.action).toEqual({
      type: 'signal-workflow',
      executionId: 'wf-ord-8491',
      event: 'payment.approved',
      payload: {},
    });
    state = submitRes.state;
    await executeTopAction(
      demo,
      submitRes.action!,
      opts,
      () => state,
      (s) => {
        state = s;
      },
      async () => {
        state = {
          ...state,
          workflows: await demo.fetchWorkflows!(opts.dlqLimit),
          inspectWorkflowData: await demo.fetchWorkflowDetail!('wf-ord-8491'),
        };
      },
      () => {}
    );
    expect(state.inspectWorkflowData?.execution.state).toBe('completed');
    expect(state.inspectWorkflowData?.signals.some((s) => s.event === 'payment.approved')).toBe(
      true
    );

    // Esc exits overlay back to Workflows table
    const escRes = reduceKey(state, { name: 'escape' });
    expect(escRes.state.inspectWorkflowId).toBeNull();
    demo.close();
  });

  test('inspects and signals a real SQLite Engine workflow over live TCP broker', async () => {
    tempDir = mkdtempSync(join(tmpdir(), 'bq-top-wf-'));
    const brokerDb = join(tempDir, 'broker.db');
    const workflowDb = join(tempDir, 'workflow.db');

    qm = new QueueManager({ dataPath: brokerDb });
    server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const port = server.server.port;

    const wf = new Workflow<{ orderId: string; apiKey: string }>('order-approval')
      .step('reserve', async (ctx) => ({ reserved: ctx.input.orderId }))
      .waitFor('payment.approved', { timeout: 60_000 })
      .step('ship', async (ctx) => ({
        orderId: ctx.input.orderId,
        approval: ctx.signals['payment.approved'],
      }));

    engine = new Engine({
      embedded: false,
      connection: { host: '127.0.0.1', port },
      dataPath: workflowDb,
      queueName: 'wf-top-e2e',
    });
    engine.register(wf);

    const run = await engine.start('order-approval', {
      orderId: 'ord-42',
      apiKey: 'sk_live_secret_do_not_leak_99',
    });

    await waitFor(async () => {
      const ex = await engine!.getExecution(run.id);
      return ex?.state === 'waiting' ? ex : null;
    }, 'execution waiting');

    // Real CLI subprocess inspects the waiting workflow via --workflow-db
    const cli = await runTopCli([
      'top',
      '--host',
      '127.0.0.1',
      '--port',
      String(port),
      '--workflow-db',
      workflowDb,
      '--workflow-queue',
      'wf-top-e2e',
      '--view',
      'workflows',
      '--json',
    ]);
    expect(cli.exitCode).toBe(0);
    const out = JSON.parse(cli.stdout) as { ok: boolean; workflows: WorkflowSnapshot };
    expect(out.ok).toBe(true);
    expect(out.workflows.configured).toBe(true);
    expect(out.workflows.backend).toBe('sqlite');
    expect(out.workflows.signalEnabled).toBe(true);
    expect(out.workflows.executions.length).toBe(1);
    expect(out.workflows.executions[0].id).toBe(run.id);
    expect(out.workflows.executions[0].state).toBe('waiting');
    expect(out.workflows.executions[0].waitEvent).toBe('payment.approved');

    // TopTcpClient + createTopWorkflowBackend inspects (with secret scrubbing) and wakes the real Engine
    const client = new TopTcpClient({ host: '127.0.0.1', port });
    try {
      const backend = createTopWorkflowBackend(
        { sqlitePath: workflowDb, queueName: 'wf-top-e2e' },
        (q, name, data) => client.pushWorkflowStep(q, name, data)
      );
      expect(backend).not.toBeNull();
      client.setWorkflowBackend(backend!);

      const detail = await client.fetchWorkflowDetail!(run.id);
      expect(detail.inputPreview).not.toContain('sk_live_secret_do_not_leak_99');
      expect(detail.inputPreview).toContain('[REDACTED]');

      // Fail-closed: wrong event rejected without modifying state
      await expect(client.signalWorkflow!(run.id, 'wrong.event', {})).rejects.toThrow(
        /waiting for "payment.approved"/
      );

      // Deliver matching signal -> real Engine wakes and runs `ship` step to completion!
      const sigRes = await client.signalWorkflow!(run.id, 'payment.approved', {
        approver: 'alice',
      });
      expect(sigRes.recorded).toBe(true);
      expect(sigRes.resumed).toBe(true);
      expect(sigRes.jobId).toBeTruthy();

      const completed = await waitFor(async () => {
        const ex = await engine!.getExecution(run.id);
        return ex?.state === 'completed' ? ex : null;
      }, 'execution completed after signal');
      expect(completed.steps.ship?.status).toBe('completed');
      expect(completed.steps.ship?.result).toEqual({
        orderId: 'ord-42',
        approval: { approver: 'alice' },
      });
    } finally {
      client.close();
    }
  });

  test('fails closed on missing workflow DB file and refuses signaling embedded DBs', async () => {
    tempDir = mkdtempSync(join(tmpdir(), 'bq-top-wf-fc-'));
    const missingDb = join(tempDir, 'does-not-exist.db');
    expect(() => createTopWorkflowBackend({ sqlitePath: missingDb }, async () => '')).toThrow(
      /does not exist/
    );

    // Embedded Engine puts both `jobs` and `workflow_executions` in the same SQLite file:
    // top can inspect it, but MUST mark signalEnabled=false and refuse signaling.
    shutdownManager();
    const embeddedDb = join(tempDir, 'embedded.db');
    const embeddedEngine = new Engine({ embedded: true, dataPath: embeddedDb });
    try {
      const wf = new Workflow('emb-wf').step('s1', async () => ({ ok: true }));
      embeddedEngine.register(wf);
      const run = await embeddedEngine.start('emb-wf', {});
      const backend = createTopWorkflowBackend({ sqlitePath: embeddedDb }, async () => '');
      expect(backend).not.toBeNull();
      const snap = await backend!.fetchWorkflows(50);
      expect(snap.configured).toBe(true);
      expect(snap.signalEnabled).toBe(false);
      expect(snap.signalUnavailableReason).toContain('embedded queue tables');
      await expect(backend!.signalWorkflow(run.id, 'ev', {})).rejects.toThrow(
        /embedded queue tables/
      );
    } finally {
      await embeddedEngine.close(true).catch(() => {});
      shutdownManager();
    }
  });

  test('explicit --workflow-pg overrides BUNQUEUE_WORKFLOW_DB env and rejects empty flag values', async () => {
    const prevDb = process.env.BUNQUEUE_WORKFLOW_DB;
    const prevPg = process.env.BUNQUEUE_WORKFLOW_POSTGRES_URL;
    try {
      process.env.BUNQUEUE_WORKFLOW_DB = '/tmp/from-env.db';
      delete process.env.BUNQUEUE_WORKFLOW_POSTGRES_URL;
      const pgOverDb = parseTopArgs(['--workflow-pg', 'postgres://127.0.0.1:5432/bq']);
      expect(pgOverDb.workflowPg).toBe('postgres://127.0.0.1:5432/bq');
      expect(pgOverDb.workflowDb).toBeUndefined();

      delete process.env.BUNQUEUE_WORKFLOW_DB;
      process.env.BUNQUEUE_WORKFLOW_POSTGRES_URL = 'postgres://127.0.0.1:5432/env';
      const dbOverPg = parseTopArgs(['--workflow-db', '/tmp/cli.db']);
      expect(dbOverPg.workflowDb).toBe('/tmp/cli.db');
      expect(dbOverPg.workflowPg).toBeUndefined();
    } finally {
      if (prevDb === undefined) delete process.env.BUNQUEUE_WORKFLOW_DB;
      else process.env.BUNQUEUE_WORKFLOW_DB = prevDb;
      if (prevPg === undefined) delete process.env.BUNQUEUE_WORKFLOW_POSTGRES_URL;
      else process.env.BUNQUEUE_WORKFLOW_POSTGRES_URL = prevPg;
    }

    const emptyFlag = await runTopCli(['top', '--workflow-db', '', '--once']);
    expect(emptyFlag.exitCode).toBe(2);
    expect(emptyFlag.stderr).toContain('--workflow-db must not be empty');
  });

  test(':dlq from Workflow Inspect clears workflow overlay and workflow poll errors keep broker LIVE', async () => {
    const opts = parseTopArgs(['--demo', '--view', 'workflows', '--interval', '200']);
    const demo = createDemoDataSource('2.9.24-demo');
    try {
      let state = createInitialState(opts);
      state = applySnapshot(state, await demo.fetchSnapshot());
      state = { ...state, workflows: await demo.fetchWorkflows!(opts.dlqLimit) };
      const entered = reduceKey(state, { name: 'enter' });
      expect(entered.state.inspectWorkflowId).toBeTruthy();

      // Open command palette and execute `:dlq`
      let pal = reduceKey(entered.state, { name: 'char', char: ':' }).state;
      for (const ch of 'dlq') pal = reduceKey(pal, { name: 'char', char: ch }).state;
      const afterDlq = reduceKey(pal, { name: 'enter' }).state;
      expect(afterDlq.view).toBe('dlq');
      expect(afterDlq.inspectWorkflowId).toBeNull();
      expect(afterDlq.inspectWorkflowData).toBeNull();

      // Interactive TUI: workflow poll error sets lastError without flipping broker to RECONNECTING
      let wfCalls = 0;
      const flakySource: TopDataSource = {
        ...demo,
        fetchWorkflows: async () => {
          wfCalls++;
          throw new Error('workflow sqlite busy');
        },
        close: () => demo.close(),
      };
      const frames: string[] = [];
      const inputHandlers: Array<(chunk: Buffer | string) => void> = [];
      const io: TopInteractiveIo = {
        color: false,
        getSize: () => ({ cols: 110, rows: 28 }),
        write: (text) => frames.push(text),
        resumeInput: () => {},
        pauseInput: () => {},
        onInput: (fn) => {
          inputHandlers.push(fn);
        },
        offInput: (fn) => {
          const idx = inputHandlers.indexOf(fn);
          if (idx >= 0) inputHandlers.splice(idx, 1);
        },
        onInputEnd: () => {},
        offInputEnd: () => {},
        onResize: () => {},
        offResize: () => {},
        onSignal: () => {},
        offSignal: () => {},
      };
      const tuiPromise = runInteractiveTui(flakySource, opts, io);
      await waitFor(async () => (wfCalls >= 2 ? true : null), 'workflow poll tick');
      for (const fn of [...inputHandlers]) fn('q');
      expect(await tuiPromise).toBe(0);
      const lastRender = frames.filter((f) => f.includes('bunqueue top')).at(-1) ?? '';
      expect(lastRender).toContain('LIVE');
      expect(lastRender).not.toContain('RECONNECTING');
    } finally {
      demo.close();
    }
  });
});
