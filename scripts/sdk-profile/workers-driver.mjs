import { mkdirSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import process from 'node:process';
import { pathToFileURL } from 'node:url';

const ROUTES = [
  '/canonical-queue',
  '/canonical-flow',
  '/canonical-admin',
  '/bulk',
  '/pipeline',
  '/cert-admin',
];

const ROUNDS = 5;
const BURST_PER_ROUND = 3;

function parseArgs(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i++) {
    const k = argv[i];
    if (k.startsWith('--') && i + 1 < argv.length) out[k.slice(2)] = argv[++i];
  }
  return out;
}

const round2 = (v) => Math.round(v * 100) / 100;
const round3 = (v) => Math.round(v * 1000) / 1000;

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}

function buildMetric(name, ops, wallMs, samples, note) {
  const sorted = [...samples].sort((a, b) => a - b);
  const safeWall = Math.max(wallMs, 0.001);
  return {
    name,
    category: 'workers',
    ops,
    wallMs: round2(wallMs),
    opsPerSec: round2((ops / safeWall) * 1000),
    p50Ms: round3(percentile(sorted, 50)),
    p95Ms: round3(percentile(sorted, 95)),
    p99Ms: round3(percentile(sorted, 99)),
    ...(note ? { note } : {}),
  };
}

async function hitRoute(worker, route) {
  const t0 = performance.now();
  const resp = await worker.fetch(`http://w${route}`);
  const body = await resp.json();
  const elapsed = performance.now() - t0;
  if (!resp.ok || !body?.ok) {
    throw new Error(`route ${route} failed (HTTP ${resp.status}): ${body?.error ?? 'not ok'}`);
  }
  return elapsed;
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const workersDir = args['workers-dir'];
  const outPath = args.out;
  if (!workersDir || !outPath) {
    throw new Error('workers-driver requires --workers-dir and --out');
  }

  const req = createRequire(join(workersDir, 'package.json'));
  const wranglerPath = req.resolve('wrangler');
  const { unstable_dev } = await import(pathToFileURL(wranglerPath).href);

  const totalStart = performance.now();
  const workloads = [];
  const errors = [];
  let worker = null;
  let stopPromise = null;
  let starting = false;
  let terminated = false;
  let terminationCode = 0;
  let startupExitTimer = null;

  const clearStartupExitTimer = () => {
    if (startupExitTimer !== null) {
      clearTimeout(startupExitTimer);
      startupExitTimer = null;
    }
  };

  const stopWorker = () => {
    if (!worker) return stopPromise ?? Promise.resolve();
    if (!stopPromise) {
      const active = worker;
      worker = null;
      stopPromise = Promise.resolve(active.stop()).catch(() => {});
    }
    return stopPromise;
  };

  const onSignal = (code) => {
    if (terminated) return;
    terminated = true;
    terminationCode = code;
    if (starting) {
      // Wait for unstable_dev to settle so workerd can be stopped cleanly; cap hang at 5s.
      startupExitTimer = setTimeout(() => process.exit(code), 5_000);
      startupExitTimer.unref?.();
      return;
    }
    void stopWorker().finally(() => process.exit(code));
  };
  const onSigint = () => onSignal(130);
  const onSigterm = () => onSignal(143);
  process.once('SIGINT', onSigint);
  process.once('SIGTERM', onSigterm);

  try {
    starting = true;
    try {
      worker = await unstable_dev('worker-app.ts', {
        config: 'wrangler.toml',
        vars: {
          BQ_HOST: args.host ?? '127.0.0.1',
          BQ_PORT: String(args.port ?? '0'),
          BQ_AUTH_PORT: String(args['auth-port'] ?? '0'),
          BQ_AUTH_TOKEN: args['auth-token'] ?? 'workers-secret',
        },
        experimental: { disableExperimentalWarning: true },
      });
    } finally {
      starting = false;
      clearStartupExitTimer();
    }
    if (terminated) {
      await stopWorker();
      process.exit(terminationCode);
    }

    // Warmup each route once before measuring bursts.
    for (const route of ROUTES) {
      await hitRoute(worker, route);
    }

    const roundTotals = [];
    for (const route of ROUTES) {
      const routeSamples = [];
      const routeStart = performance.now();
      for (let r = 0; r < ROUNDS; r++) {
        const batch = await Promise.all(
          Array.from({ length: BURST_PER_ROUND }, () => hitRoute(worker, route))
        );
        for (const ms of batch) routeSamples.push(ms);
        roundTotals[r] = (roundTotals[r] ?? 0) + batch.reduce((a, b) => a + b, 0);
      }
      const routeWall = performance.now() - routeStart;
      const metric = buildMetric(
        `workers:${route.slice(1)}`,
        routeSamples.length,
        routeWall,
        routeSamples,
        `${ROUNDS} rounds x ${BURST_PER_ROUND} concurrent requests inside workerd`
      );
      workloads.push(metric);
      console.log(
        `[workers] ${metric.name.padEnd(30)} ${String(Math.round(metric.opsPerSec)).padStart(6)} req/s  p50=${metric.p50Ms.toFixed(2)}ms p95=${metric.p95Ms.toFixed(2)}ms p99=${metric.p99Ms.toFixed(2)}ms`
      );
    }

    // Teardown stability check: hit /canonical-admin after all bursts settle.
    const teardownSamples = [];
    const teardownStart = performance.now();
    for (let i = 0; i < 5; i++) {
      teardownSamples.push(await hitRoute(worker, '/canonical-admin'));
    }
    const r1 = roundTotals[0] ?? 1;
    const rN = roundTotals[ROUNDS - 1] ?? r1;
    const roundDriftPct = round2(((rN - r1) / Math.max(r1, 0.001)) * 100);
    workloads.push(
      buildMetric(
        'workers:teardown-stability',
        teardownSamples.length,
        performance.now() - teardownStart,
        teardownSamples,
        `round1-to-round${ROUNDS} latency drift=${roundDriftPct}% (0 errors across ${ROUTES.length * ROUNDS * BURST_PER_ROUND} requests)`
      )
    );
  } catch (error) {
    const detail = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
    errors.push(detail);
    console.error(`[workers] ERROR ${detail}`);
  } finally {
    process.off('SIGINT', onSigint);
    process.off('SIGTERM', onSigterm);
    clearStartupExitTimer();
    await stopWorker();
    if (terminated) process.exit(terminationCode);
  }

  const output = {
    runtime: 'workers',
    runtimeVersion: `workerd (node ${process.version})`,
    platform: `${process.platform}-${process.arch}`,
    workloads,
    leakProof: null,
    errors,
    wallMs: round2(performance.now() - totalStart),
  };

  mkdirSync(dirname(outPath), { recursive: true });
  writeFileSync(outPath, `${JSON.stringify(output, null, 2)}\n`, 'utf8');
  process.exitCode = errors.length > 0 ? 1 : 0;
}

await main();
