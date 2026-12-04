import { afterEach, describe, expect, test } from 'bun:test';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { CommandError } from '../src/cli/commands/types';
import { diffSnapshotEvents } from '../src/cli/top/activity';
import { parseTopArgs, renderTopHelp } from '../src/cli/top/args';
import { parseNodeEndpoints } from '../src/cli/top/clusterArgs';
import { TopClusterClient } from '../src/cli/top/clusterClient';
import { mergeClusterSnapshots, type NodePollOutcome } from '../src/cli/top/clusterMerge';
import { parsePaletteCommand } from '../src/cli/top/commandPalette';
import { createDemoDataSource } from '../src/cli/top/demo';
import { parseOverviewAndQueues } from '../src/cli/top/parseReplies';
import { renderFrame } from '../src/cli/top/render';
import { applySnapshot, createInitialState, reduceKey } from '../src/cli/top/state';
import type { TopNodeEndpoint, TopSnapshot } from '../src/cli/top/types';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';

const REPO_ROOT = join(import.meta.dir, '..');
const ENTRY = join(REPO_ROOT, 'src/main.ts');

const managers: QueueManager[] = [];
const servers: TcpServer[] = [];

afterEach(() => {
  while (servers.length > 0) servers.pop()?.stop();
  while (managers.length > 0) managers.pop()?.shutdown();
});

function startBroker(token?: string): { qm: QueueManager; server: TcpServer; port: number } {
  const qm = new QueueManager();
  const server = createTcpServer(qm, {
    hostname: '127.0.0.1',
    port: 0,
    ...(token ? { authTokens: [token] } : {}),
  });
  managers.push(qm);
  servers.push(server);
  return { qm, server, port: server.server.port };
}

async function runTopCli(
  args: string[],
  envOverrides: Record<string, string | undefined> = {}
): Promise<{ exitCode: number; stdout: string; stderr: string }> {
  const env: Record<string, string> = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (
      v !== undefined &&
      ![
        'FORCE_COLOR',
        'NO_COLOR',
        'BQ_TOKEN',
        'BUNQUEUE_TOKEN',
        'BUNQUEUE_NODES',
        'BQ_NODES',
      ].includes(k)
    ) {
      env[k] = v;
    }
  }
  for (const [k, v] of Object.entries(envOverrides)) {
    if (v === undefined) delete env[k];
    else env[k] = v;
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

function makeNodeSnapshot(overrides: Partial<TopSnapshot> = {}): TopSnapshot {
  return {
    connected: true,
    host: '127.0.0.1',
    port: 6789,
    serverVersion: '2.9.25',
    timestamp: 1_700_000_000_000,
    stats: {
      waiting: 10,
      active: 2,
      delayed: 1,
      completed: 100,
      dlq: 1,
      totalPushed: 120,
      totalPulled: 110,
      totalCompleted: 100,
      totalFailed: 1,
      uptime: 500,
    },
    throughput: { pushPerSec: 100, pullPerSec: 95, completePerSec: 90, failPerSec: 2 },
    latency: {
      averages: { pushMs: 0.4, pullMs: 0.3, ackMs: 0.6 },
      percentiles: {
        push: { p50: 0.3, p95: 1.0, p99: 2.0 },
        pull: { p50: 0.2, p95: 0.8, p99: 1.5 },
        ack: { p50: 0.5, p95: 1.2, p99: 2.5 },
      },
    },
    memory: { heapUsed: 30, heapTotal: 64, rss: 70 },
    storage: { diskFull: false, error: null, since: null },
    queues: [
      {
        name: 'billing',
        waiting: 10,
        prioritized: 0,
        delayed: 1,
        active: 2,
        dlq: 1,
        paused: false,
      },
    ],
    workers: {
      total: 1,
      active: 1,
      list: [
        {
          id: 'w1',
          name: 'worker-1',
          queues: ['billing'],
          lastSeen: 1_699_999_999_000,
          activeJobs: 2,
          processedJobs: 100,
          failedJobs: 1,
        },
      ],
    },
    crons: [
      {
        name: 'nightly',
        queue: 'billing',
        schedule: '0 0 * * *',
        repeatEvery: null,
        nextRun: 1_700_003_600_000,
        executions: 4,
      },
    ],
    webhooks: [
      {
        id: 'wh-1',
        url: 'https://hooks.internal/ops',
        events: ['job.failed'],
        queue: 'billing',
        enabled: true,
        successCount: 5,
        failureCount: 0,
        lastTriggered: 1_699_999_990_000,
      },
    ],
    ...overrides,
  };
}

describe('bunqueue top multi-node: endpoint & CLI arg parsing', () => {
  test('parses comma-separated --nodes, repeatable --node, IPv6, labels, and default ports', () => {
    const parsed = parseNodeEndpoints(
      ['az1@10.30.0.71:30678,10.30.0.72,[::1]:6799,az1@10.30.0.71:30678'],
      6789
    );
    expect(parsed).toEqual([
      { id: 'az1', label: 'az1', host: '10.30.0.71', port: 30678 },
      { id: '10.30.0.72:6789', label: '10.30.0.72:6789', host: '10.30.0.72', port: 6789 },
      { id: '[::1]:6799', label: '[::1]:6799', host: '::1', port: 6799 },
    ]);

    const cli = parseTopArgs([
      '--nodes',
      'node-a:6789,node-b:6790',
      '--node',
      'node-c',
      '--view',
      'nodes',
    ]);
    expect(cli.view).toBe('nodes');
    expect(cli.nodes).toEqual([
      { id: 'node-a:6789', label: 'node-a:6789', host: 'node-a', port: 6789 },
      { id: 'node-b:6790', label: 'node-b:6790', host: 'node-b', port: 6790 },
      { id: 'node-c:6789', label: 'node-c:6789', host: 'node-c', port: 6789 },
    ]);
  });

  test('rejects invalid endpoints with CommandError and documents --nodes in help', () => {
    expect(() => parseNodeEndpoints([''], 6789)).toThrow(CommandError);
    expect(() => parseNodeEndpoints(['host:0'], 6789)).toThrow(CommandError);
    expect(() => parseNodeEndpoints(['host:99999'], 6789)).toThrow(CommandError);
    expect(() => parseNodeEndpoints(['host:abc'], 6789)).toThrow(CommandError);
    expect(() => parseNodeEndpoints(['[::1'], 6789)).toThrow(CommandError);
    expect(() => parseNodeEndpoints(['bad\x1blabel@127.0.0.1:6789'], 6789)).toThrow(CommandError);
    expect(() => parseNodeEndpoints(['bad label@127.0.0.1:6789'], 6789)).toThrow(CommandError);
    expect(() => parseNodeEndpoints(['bad\x1b[31mhost:6789'], 6789)).toThrow(CommandError);
    expect(() => parseNodeEndpoints(['host\x07:6789'], 6789)).toThrow(CommandError);
    expect(() => parseNodeEndpoints(['[::1 \x1b]:6789'], 6789)).toThrow(CommandError);
    expect(() => parseNodeEndpoints(['[::1 2]:6789'], 6789)).toThrow(CommandError);
    expect(() => parseTopArgs(['--nodes', ''])).toThrow(CommandError);

    const help = renderTopHelp();
    expect(help).toContain('--nodes');
    expect(help).toContain('nodes');
  });
});

describe('bunqueue top multi-node: pure snapshot aggregation & deduplication', () => {
  test('aggregates shared PostgreSQL cluster without double-counting queues/stats while summing throughput & memory', () => {
    const endpoints: TopNodeEndpoint[] = [
      { id: 'pod-1', label: 'pod-1', host: '10.0.0.1', port: 6789 },
      { id: 'pod-2', label: 'pod-2', host: '10.0.0.2', port: 6789 },
    ];
    const sharedPgNodes = [
      {
        id: 'pg:broker-1',
        label: 'broker-1',
        address: null,
        brokerId: 'broker-1',
        namespace: 'prod',
        version: '2.9.25',
        direct: false,
        status: 'online' as const,
        isSelf: true,
        focused: false,
        rttMs: null,
        uptimeSec: 1200,
        heartbeatAgeMs: 500,
        activeLeases: 7,
        workers: 2,
        throughput: null,
        latencyP99Ms: null,
        memory: null,
        storageError: null,
        error: null,
        queues: null,
      },
      {
        id: 'pg:broker-2',
        label: 'broker-2',
        address: null,
        brokerId: 'broker-2',
        namespace: 'prod',
        version: '2.9.25',
        direct: false,
        status: 'online' as const,
        isSelf: false,
        focused: false,
        rttMs: null,
        uptimeSec: 900,
        heartbeatAgeMs: 400,
        activeLeases: 5,
        workers: 1,
        throughput: null,
        latencyP99Ms: null,
        memory: null,
        storageError: null,
        error: null,
        queues: null,
      },
      {
        id: 'pg:broker-3',
        label: 'broker-3',
        address: null,
        brokerId: 'broker-3',
        namespace: 'prod',
        version: null,
        direct: false,
        status: 'online' as const,
        isSelf: false,
        focused: false,
        rttMs: null,
        uptimeSec: 600,
        heartbeatAgeMs: 900,
        activeLeases: 4,
        workers: 1,
        throughput: null,
        latencyP99Ms: null,
        memory: null,
        storageError: null,
        error: null,
        queues: null,
      },
    ];

    const snap1 = makeNodeSnapshot({
      host: '10.0.0.1',
      throughput: { pushPerSec: 400, pullPerSec: 390, completePerSec: 380, failPerSec: 5 },
      latency: {
        averages: { pushMs: 0.4, pullMs: 0.3, ackMs: 0.5 },
        percentiles: {
          push: { p50: 0.3, p95: 1.0, p99: 2.0 },
          pull: { p50: 0.2, p95: 0.9, p99: 1.8 },
          ack: { p50: 0.4, p95: 1.1, p99: 2.2 },
        },
      },
      memory: { heapUsed: 40, heapTotal: 80, rss: 90 },
      cluster: {
        mode: 'postgres-peers',
        sharedState: true,
        namespace: 'prod',
        focusedNodeId: null,
        directCount: 1,
        onlineCount: 3,
        totalCount: 3,
        nodes: sharedPgNodes,
      },
    });
    const snap2 = makeNodeSnapshot({
      host: '10.0.0.2',
      throughput: { pushPerSec: 600, pullPerSec: 590, completePerSec: 580, failPerSec: 10 },
      latency: {
        averages: { pushMs: 0.8, pullMs: 0.5, ackMs: 0.9 },
        percentiles: {
          push: { p50: 0.7, p95: 2.5, p99: 6.4 },
          pull: { p50: 0.4, p95: 1.9, p99: 4.1 },
          ack: { p50: 0.8, p95: 2.1, p99: 5.5 },
        },
      },
      memory: { heapUsed: 55, heapTotal: 96, rss: 110 },
      cluster: {
        mode: 'postgres-peers',
        sharedState: true,
        namespace: 'prod',
        focusedNodeId: null,
        directCount: 1,
        onlineCount: 3,
        totalCount: 3,
        nodes: sharedPgNodes.map((n) => ({ ...n, isSelf: n.brokerId === 'broker-2' })),
      },
    });

    const outcomes: NodePollOutcome[] = [
      { endpoint: endpoints[0], ok: true, snapshot: snap1, rttMs: 4 },
      { endpoint: endpoints[1], ok: true, snapshot: snap2, rttMs: 6 },
    ];

    const merged = mergeClusterSnapshots(outcomes, null);
    expect(merged.cluster?.mode).toBe('cluster');
    expect(merged.cluster?.sharedState).toBe(true);
    expect(merged.cluster?.namespace).toBe('prod');
    // 2 direct nodes + 1 extra PG peer (broker-3) discovered automatically!
    expect(merged.cluster?.totalCount).toBe(3);
    expect(merged.cluster?.onlineCount).toBe(3);
    expect(merged.cluster?.directCount).toBe(2);

    // Queue counts and stats MUST NOT be double-counted on shared PostgreSQL
    expect(merged.stats.waiting).toBe(10);
    expect(merged.queues).toHaveLength(1);
    expect(merged.queues[0].waiting).toBe(10);

    // Throughput and memory ARE summed across distinct online nodes
    expect(merged.throughput.pushPerSec).toBe(1000);
    expect(merged.throughput.completePerSec).toBe(960);
    expect(merged.throughput.failPerSec).toBe(15);
    expect(merged.memory).toEqual({ heapUsed: 95, heapTotal: 176, rss: 200 });

    // Tail latency uses MAX p95/p99 across nodes
    expect(merged.latency.percentiles.push.p99).toBe(6.4);
    expect(merged.latency.percentiles.ack.p99).toBe(5.5);

    // Direct node carries its matched PG activeLeases; extra peer broker-3 appears as direct=false
    const pod1Row = merged.cluster?.nodes.find((n) => n.id === 'pod-1');
    const peer3Row = merged.cluster?.nodes.find((n) => n.brokerId === 'broker-3');
    expect(pod1Row?.activeLeases).toBe(7);
    expect(pod1Row?.direct).toBe(true);
    expect(peer3Row?.direct).toBe(false);
    expect(peer3Row?.activeLeases).toBe(4);

    // Focusing pod-2 scopes metrics to pod-2 only while preserving cluster node roster
    const focused = mergeClusterSnapshots(outcomes, 'pod-2');
    expect(focused.cluster?.focusedNodeId).toBe('pod-2');
    expect(focused.throughput.pushPerSec).toBe(600);
    expect(focused.memory.rss).toBe(110);
    expect(focused.cluster?.nodes.find((n) => n.id === 'pod-2')?.focused).toBe(true);

    // Duplicate VIP endpoints landing on the exact same brokerId must not double-sum throughput/memory
    const vipDup = mergeClusterSnapshots(
      [
        { endpoint: endpoints[0], ok: true, snapshot: snap1, rttMs: 4 },
        { endpoint: endpoints[1], ok: true, snapshot: snap1, rttMs: 5 },
      ],
      null
    );
    expect(vipDup.throughput.pushPerSec).toBe(400);
    expect(vipDup.memory.rss).toBe(90);
  });

  test('aggregates independent non-shared brokers by summing queues/stats and marks offline nodes cleanly', () => {
    const endpoints: TopNodeEndpoint[] = [
      { id: 'n1', label: 'n1', host: '10.0.0.1', port: 6789 },
      { id: 'n2', label: 'n2', host: '10.0.0.2', port: 6789 },
      { id: 'n3', label: 'n3', host: '10.0.0.3', port: 6789 },
    ];
    const snap1 = makeNodeSnapshot({
      host: '10.0.0.1',
      stats: { ...makeNodeSnapshot().stats, waiting: 15, dlq: 2 },
      queues: [
        {
          name: 'billing',
          waiting: 15,
          prioritized: 0,
          delayed: 0,
          active: 1,
          dlq: 2,
          paused: false,
        },
      ],
    });
    const snap2 = makeNodeSnapshot({
      host: '10.0.0.2',
      stats: { ...makeNodeSnapshot().stats, waiting: 25, dlq: 3 },
      queues: [
        {
          name: 'billing',
          waiting: 20,
          prioritized: 0,
          delayed: 0,
          active: 2,
          dlq: 3,
          paused: false,
        },
        { name: 'emails', waiting: 5, prioritized: 0, delayed: 0, active: 0, dlq: 0, paused: true },
      ],
    });

    const merged = mergeClusterSnapshots(
      [
        { endpoint: endpoints[0], ok: true, snapshot: snap1, rttMs: 2 },
        { endpoint: endpoints[1], ok: true, snapshot: snap2, rttMs: 3 },
        { endpoint: endpoints[2], ok: false, error: 'Connection refused' },
      ],
      null
    );

    expect(merged.cluster?.sharedState).toBe(false);
    expect(merged.cluster?.onlineCount).toBe(2);
    expect(merged.cluster?.totalCount).toBe(3);
    expect(merged.stats.waiting).toBe(40);
    expect(merged.stats.dlq).toBe(5);
    const billing = merged.queues.find((q) => q.name === 'billing');
    const emails = merged.queues.find((q) => q.name === 'emails');
    expect(billing?.waiting).toBe(35);
    expect(billing?.active).toBe(3);
    expect(emails?.paused).toBe(true);
    const offline = merged.cluster?.nodes.find((n) => n.id === 'n3');
    expect(offline?.status).toBe('offline');
    expect(offline?.error).toContain('Connection refused');
  });
});

describe('bunqueue top multi-node: live TopClusterClient, failover, TUI & CLI E2E', () => {
  test('polls multiple live TCP brokers in parallel, survives node crash, supports focus & parallel compact', async () => {
    const b1 = startBroker('cluster-secret');
    const b2 = startBroker('cluster-secret');
    await b1.qm.push('orders', { data: { n: 1 } });
    const jobOnB2 = await b2.qm.push('emails', { data: { n: 2 } });
    const wh2 = b2.qm.webhookManager.add('https://example.com/hook', ['job.failed'], 'emails');

    const client = new TopClusterClient({
      endpoints: [
        { id: 'node-1', label: 'node-1', host: '127.0.0.1', port: b1.port },
        { id: 'node-2', label: 'node-2', host: '127.0.0.1', port: b2.port },
      ],
      token: 'cluster-secret',
    });

    try {
      const snap = await client.fetchSnapshot();
      expect(snap.cluster?.mode).toBe('cluster');
      expect(snap.cluster?.onlineCount).toBe(2);
      expect(snap.cluster?.totalCount).toBe(2);
      expect(snap.queues.map((q) => q.name).sort()).toEqual(['emails', 'orders']);

      // Job inspection & webhook toggle route cleanly to node-2 even from ALL NODES view
      const jobDetail = await client.fetchJobDetail(jobOnB2.id);
      expect(jobDetail.id).toBe(jobOnB2.id);
      await client.toggleWebhook(wh2.id, false);
      expect(b2.qm.webhookManager.list().find((w) => w.id === wh2.id)?.enabled).toBe(false);

      // Focus node-2 -> only node-2's queues appear
      client.setFocusedNode('node-2');
      const focusedSnap = await client.fetchSnapshot();
      expect(focusedSnap.cluster?.focusedNodeId).toBe('node-2');
      expect(focusedSnap.queues.map((q) => q.name)).toEqual(['emails']);

      // Unfocus and compact across all online nodes
      client.setFocusedNode(null);
      await client.compactMemory();

      // Queue-scoped control routes to owning node (emails lives on node-2)
      await client.togglePause('emails', true);
      expect(b2.qm.isPaused('emails')).toBe(true);

      // Kill node-1: cluster polling keeps working on node-2 and marks node-1 offline!
      b1.server.stop();
      const degraded = await client.fetchSnapshot();
      expect(degraded.cluster?.onlineCount).toBe(1);
      expect(degraded.cluster?.totalCount).toBe(2);
      expect(degraded.cluster?.nodes.find((n) => n.id === 'node-1')?.status).toBe('offline');
      expect(degraded.cluster?.nodes.find((n) => n.id === 'node-2')?.status).toBe('online');

      // Operations still work against surviving node-2
      const detail = await client.fetchQueueDetail('emails');
      expect(detail.name).toBe('emails');
      expect(detail.paused).toBe(true);
    } finally {
      client.close();
    }
  });

  test('renders [8] Nodes view, cluster header badge, palette :nodes/:node, and activity node transitions', async () => {
    expect(parsePaletteCommand('nodes')).toEqual({ kind: 'view', view: 'nodes' });
    expect(parsePaletteCommand('cluster')).toEqual({ kind: 'view', view: 'nodes' });
    expect(parsePaletteCommand('node all')).toEqual({ kind: 'focus-node', target: null });
    expect(parsePaletteCommand('node pod-2')).toEqual({ kind: 'focus-node', target: 'pod-2' });

    const demo = createDemoDataSource('2.9.25-demo');
    const snap1 = await demo.fetchSnapshot();
    expect(snap1.cluster?.totalCount).toBeGreaterThanOrEqual(3);

    const opts = parseTopArgs(['--demo', '--view', 'nodes']);
    let state = applySnapshot(createInitialState(opts), snap1);
    const frame = renderFrame(state, 120, 32, false);
    expect(frame).toContain('[8] Nodes');
    expect(frame).toContain('Cluster Nodes');
    expect(frame).toContain('bq-eu-1');
    for (const line of frame.split('\n')) {
      expect(Bun.stringWidth(line)).toBe(120);
    }

    // Enter focuses selected direct node; 'a' resets to ALL NODES
    const focusRes = reduceKey(state, { name: 'enter' });
    expect(focusRes.action).toEqual({
      type: 'focus-node',
      nodeId: snap1.cluster!.nodes[0].id,
    });
    const resetRes = reduceKey(
      { ...focusRes.state, focusedNodeId: snap1.cluster!.nodes[0].id },
      {
        name: 'char',
        char: 'a',
      }
    );
    expect(resetRes.action).toEqual({ type: 'focus-node', nodeId: null });

    // On a standalone 1-node snapshot, Enter in [8] Nodes stays a no-op with an info notice
    const singleOpts = parseTopArgs(['--view', 'nodes']);
    const singleState = applySnapshot(createInitialState(singleOpts), makeNodeSnapshot());
    const singleEnter = reduceKey(singleState, { name: 'enter' });
    expect(singleEnter.action).toBeNull();
    expect(singleEnter.state.notice?.level).toBe('info');

    // Activity feed logs node offline transition
    const snapOffline: TopSnapshot = {
      ...snap1,
      timestamp: snap1.timestamp + 1000,
      cluster: {
        ...snap1.cluster!,
        onlineCount: snap1.cluster!.onlineCount - 1,
        nodes: snap1.cluster!.nodes.map((n, i) =>
          i === 1 ? { ...n, status: 'offline', error: 'ECONNREFUSED' } : n
        ),
      },
    };
    const diff = diffSnapshotEvents(snap1, snapOffline);
    expect(diff.events.some((e) => e.level === 'error' && e.message.includes('offline'))).toBe(
      true
    );
  });

  test('CLI E2E runs `bunqueue top --nodes ... --json` and `BUNQUEUE_NODES` against two live brokers', async () => {
    const b1 = startBroker('e2e-cluster-tok');
    const b2 = startBroker('e2e-cluster-tok');
    await b1.qm.push('q-alpha', { data: { from: 1 } });
    await b2.qm.push('q-beta', { data: { from: 2 } });

    const nodesArg = `n1@127.0.0.1:${b1.port},n2@127.0.0.1:${b2.port}`;
    const res = await runTopCli([
      'top',
      '--json',
      '--nodes',
      nodesArg,
      '--view',
      'nodes',
      '-t',
      'e2e-cluster-tok',
    ]);
    expect(res.exitCode).toBe(0);
    const doc = JSON.parse(res.stdout) as {
      ok: boolean;
      snapshot: TopSnapshot;
    };
    expect(doc.ok).toBe(true);
    expect(doc.snapshot.cluster?.mode).toBe('cluster');
    expect(doc.snapshot.cluster?.onlineCount).toBe(2);
    expect(doc.snapshot.cluster?.nodes.map((n) => n.label)).toEqual(['n1', 'n2']);
    expect(doc.snapshot.queues.map((q) => q.name).sort()).toEqual(['q-alpha', 'q-beta']);

    // Also works via BUNQUEUE_NODES env var without --nodes flag
    const envRes = await runTopCli(['top', '--once', '--view', 'nodes', '-t', 'e2e-cluster-tok'], {
      BUNQUEUE_NODES: nodesArg,
    });
    expect(envRes.exitCode).toBe(0);
    expect(envRes.stdout).toContain('Cluster Nodes');
    expect(envRes.stdout).toContain('n1');
    expect(envRes.stdout).toContain('n2');
  });

  test('regression: uptime normalizes ms->s, offline focus never bleeds primary data, offline PG node never duplicates peer, independent same-queue fans out, and narrow viewport keeps error hint', async () => {
    // 1. Server stats.uptime (ms) normalizes to seconds; empty PG cluster nodes omitted (no CLUSTER 0/0)
    const parsed = parseOverviewAndQueues(
      '127.0.0.1',
      6789,
      '2.9.25',
      {
        data: {
          stats: { waiting: 1, uptime: 65_000 },
          throughput: {},
          latency: { averages: {}, percentiles: {} },
          memory: { heapUsed: 10, heapTotal: 20, rss: 30 },
          workers: { total: 0, active: 0, list: [] },
          crons: [],
          storage: { diskFull: false, error: null, since: null },
          cluster: { mode: 'postgres', namespace: 'prod', brokerId: 'b1', nodes: [] },
        },
      },
      { data: { queues: [] } },
      { ok: true, data: { webhooks: [] } }
    );
    expect(parsed.stats.uptime).toBe(65);
    expect(parsed.cluster).toBeUndefined();

    // 2. Offline focused node must NOT leak primary node data or render green LIVE badge
    const ep1 = { id: 'n1', label: 'n1', host: '10.0.0.1', port: 6789 };
    const ep2 = { id: 'n2', label: 'n2', host: '10.0.0.2', port: 6789 };
    const onlinePrimary = makeNodeSnapshot({
      host: '10.0.0.2',
      stats: {
        waiting: 42,
        active: 5,
        delayed: 1,
        completed: 100,
        dlq: 2,
        totalPushed: 150,
        totalPulled: 105,
        totalCompleted: 100,
        totalFailed: 2,
        uptime: 900,
      },
      queues: [
        {
          name: 'secret-other-node-q',
          waiting: 42,
          prioritized: 0,
          delayed: 1,
          active: 5,
          dlq: 2,
          paused: false,
        },
      ],
    });
    const offlineFocused = mergeClusterSnapshots(
      [
        { endpoint: ep1, ok: false, error: 'Connection refused' },
        { endpoint: ep2, ok: true, snapshot: onlinePrimary, rttMs: 3 },
      ],
      'n1'
    );
    expect(offlineFocused.connected).toBe(false);
    expect(offlineFocused.queues).toEqual([]);
    expect(offlineFocused.stats.waiting).toBe(0);
    expect(offlineFocused.workers.total).toBe(0);
    const focusState = applySnapshot(
      createInitialState(parseTopArgs(['--view', 'queues'])),
      offlineFocused
    );
    expect(focusState.reconnecting).toBe(true);
    expect(focusState.lastError).toContain('Connection refused');
    const focusFrame = renderFrame(focusState, 120, 24, false);
    expect(focusFrame).toContain('OFFLINE');
    expect(focusFrame).not.toContain('◉ LIVE');
    expect(focusFrame).not.toContain('secret-other-node-q');

    // 3. Offline direct PG node with known brokerId must NOT spawn duplicate pg:<brokerId> row or bogus join
    const pgPod2Snap = makeNodeSnapshot({
      host: '10.0.0.2',
      cluster: {
        mode: 'postgres-peers',
        sharedState: true,
        namespace: 'prod',
        focusedNodeId: null,
        directCount: 1,
        onlineCount: 2,
        totalCount: 2,
        nodes: [
          {
            id: 'pg:pod-alpha',
            label: 'pod-alpha',
            address: null,
            brokerId: 'pod-alpha',
            namespace: 'prod',
            version: null,
            direct: false,
            status: 'online',
            isSelf: false,
            focused: false,
            rttMs: null,
            uptimeSec: 120,
            heartbeatAgeMs: 1000,
            activeLeases: 1,
            workers: 1,
            throughput: null,
            latencyP99Ms: null,
            memory: null,
            storageError: null,
            error: null,
            queues: null,
          },
          {
            id: '10.0.0.2:6789',
            label: 'pod-beta',
            address: '10.0.0.2:6789',
            brokerId: 'pod-beta',
            namespace: 'prod',
            version: '2.9.25',
            direct: true,
            status: 'online',
            isSelf: true,
            focused: false,
            rttMs: null,
            uptimeSec: 120,
            heartbeatAgeMs: 500,
            activeLeases: 2,
            workers: 2,
            throughput: null,
            latencyP99Ms: null,
            memory: null,
            storageError: null,
            error: null,
            queues: 1,
          },
        ],
      },
    });
    const pgPod1Snap = makeNodeSnapshot({
      host: '10.0.0.1',
      cluster: {
        ...pgPod2Snap.cluster!,
        nodes: pgPod2Snap.cluster!.nodes.map((n) =>
          n.brokerId === 'pod-alpha'
            ? { ...n, id: '10.0.0.1:6789', address: '10.0.0.1:6789', direct: true, isSelf: true }
            : { ...n, id: 'pg:pod-beta', address: null, direct: false, isSelf: false }
        ),
      },
    });
    const pgBefore = mergeClusterSnapshots(
      [
        { endpoint: ep1, ok: true, snapshot: pgPod1Snap, rttMs: 2 },
        { endpoint: ep2, ok: true, snapshot: pgPod2Snap, rttMs: 2 },
      ],
      null
    );
    const pgAfterDrop = mergeClusterSnapshots(
      [
        { endpoint: ep1, ok: false, error: 'ECONNRESET', brokerId: 'pod-alpha' },
        { endpoint: ep2, ok: true, snapshot: pgPod2Snap, rttMs: 2 },
      ],
      null
    );
    expect(pgAfterDrop.cluster?.totalCount).toBe(2);
    expect(pgAfterDrop.cluster?.onlineCount).toBe(1);
    expect(pgAfterDrop.cluster?.nodes.map((n) => n.id)).toEqual(['n1', 'n2']);
    expect(pgAfterDrop.cluster?.nodes[0].brokerId).toBe('pod-alpha');
    const dropDiff = diffSnapshotEvents(pgBefore, pgAfterDrop);
    expect(dropDiff.events.some((e) => e.message.includes('joined'))).toBe(false);
    expect(dropDiff.events.some((e) => e.message.includes('offline'))).toBe(true);

    // 4. Independent brokers sharing the same queue name fan out pause/resume/drain across ALL owners
    const b1 = startBroker('fanout-tok');
    const b2 = startBroker('fanout-tok');
    await b1.qm.push('shared-billing', { data: { n: 1 } });
    await b1.qm.push('shared-billing', { data: { n: 2 } });
    await b2.qm.push('shared-billing', { data: { n: 3 } });
    await b2.qm.push('shared-billing', { data: { n: 4 } });
    await b2.qm.push('shared-billing', { data: { n: 5 } });
    const fanClient = new TopClusterClient({
      endpoints: [
        { id: 'ind-1', label: 'ind-1', host: '127.0.0.1', port: b1.port },
        { id: 'ind-2', label: 'ind-2', host: '127.0.0.1', port: b2.port },
      ],
      token: 'fanout-tok',
    });
    try {
      const snap = await fanClient.fetchSnapshot();
      expect(snap.stats.uptime).toBeLessThan(60);
      expect(snap.cluster?.nodes.every((n) => n.uptimeSec < 60)).toBe(true);
      await fanClient.togglePause('shared-billing', true);
      expect(b1.qm.isPaused('shared-billing')).toBe(true);
      expect(b2.qm.isPaused('shared-billing')).toBe(true);
      const pausedSnap = await fanClient.fetchSnapshot();
      expect(pausedSnap.queues.find((q) => q.name === 'shared-billing')?.paused).toBe(true);
      const drained = await fanClient.drainQueue('shared-billing');
      expect(drained).toBe(5);
      await fanClient.togglePause('shared-billing', false);
      expect(b1.qm.isPaused('shared-billing')).toBe(false);
      expect(b2.qm.isPaused('shared-billing')).toBe(false);
    } finally {
      fanClient.close();
    }

    // 5. Tight viewport in [8] Nodes still shows the selected offline node's error hint even when rows fill pane
    const tightSnap: TopSnapshot = {
      ...pgAfterDrop,
      cluster: {
        ...pgAfterDrop.cluster!,
        totalCount: 3,
        nodes: [
          ...pgAfterDrop.cluster!.nodes,
          { ...pgAfterDrop.cluster!.nodes[1], id: 'n3', label: 'n3' },
        ],
      },
    };
    const narrowState = applySnapshot(
      createInitialState(parseTopArgs(['--view', 'nodes'])),
      tightSnap
    );
    const narrowFrame = renderFrame(narrowState, 110, 17, false);
    expect(narrowFrame).toContain('ECONNRESET');

    // 6. `:node all` on a standalone single-node state does not dispatch focus-node or wipe history
    let standaloneState = applySnapshot(
      createInitialState(parseTopArgs(['--view', 'queues'])),
      makeNodeSnapshot()
    );
    standaloneState = reduceKey(standaloneState, { name: 'char', char: ':' }).state;
    standaloneState = {
      ...standaloneState,
      inputPrompt: { ...standaloneState.inputPrompt!, value: 'node all' },
    };
    const standaloneAll = reduceKey(standaloneState, { name: 'enter' });
    expect(standaloneAll.action).toBeNull();
    expect(standaloneAll.state.notice?.level).toBe('info');
  });
});
