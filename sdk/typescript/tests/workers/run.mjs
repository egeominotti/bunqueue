/** Workers e2e runner — spawns two real bunqueue servers (plain + auth),
 * boots the worker inside workerd via wrangler's unstable_dev, hits every
 * route and asserts the JSON assertions computed inside the Workers runtime.
 *
 * Usage: node run.mjs   (requires `bun` for the server and npm-installed deps)
 */

import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { connect, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { unstable_dev } from 'wrangler';
import { BASE_CHECKS, CERT_ROUTES } from './run-checks.mjs';

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..', '..', '..');
const AUTH_TOKEN = 'workers-secret';
const COVERAGE_OUT = process.env.BUNQUEUE_WORKERS_COVERAGE_OUT || '';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function portOpen(port) {
  return new Promise((res) => {
    const s = connect({ host: '127.0.0.1', port }, () => {
      s.destroy();
      res(true);
    });
    s.on('error', () => res(false));
    s.setTimeout(500, () => {
      s.destroy();
      res(false);
    });
  });
}

async function startServer(extraEnv = {}) {
  const reservation = createServer();
  reservation.listen(0, '127.0.0.1');
  await once(reservation, 'listening');
  const port = reservation.address().port;
  await new Promise((resolveClose) => reservation.close(resolveClose));
  const directory = mkdtempSync(join(tmpdir(), 'bunqueue-wk-'));
  const proc = spawn('bun', ['src/main.ts'], {
    cwd: REPO_ROOT,
    env: {
      PATH: process.env.PATH,
      TCP_PORT: String(port),
      HTTP_PORT: '0',
      BUNQUEUE_EMBEDDED: '0',
      BUNQUEUE_DATA_PATH: join(directory, 'bunq.db'),
      ...extraEnv,
    },
    stdio: 'ignore',
  });
  const exited = once(proc, 'exit');
  const stop = async () => {
    if (proc.exitCode === null && proc.signalCode === null) {
      proc.kill('SIGTERM');
      const timer = setTimeout(() => proc.kill('SIGKILL'), 5_000);
      try {
        await exited;
      } finally {
        clearTimeout(timer);
      }
    }
    rmSync(directory, { recursive: true, force: true });
  };
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (await portOpen(port)) return { port, stop };
    if (proc.exitCode !== null) break;
    await sleep(100);
  }
  await stop();
  throw new Error('bunqueue server did not start');
}

function mergeRecords(target, incoming) {
  if (!incoming || typeof incoming !== 'object') return 0;
  let keys = 0;
  for (const [key, list] of Object.entries(incoming)) {
    if (!Array.isArray(list)) continue;
    keys += 1;
    if (!target[key]) target[key] = [];
    target[key].push(...list);
  }
  return keys;
}

let main;
let authSrv;
let worker;
let failed = 0;
const covered = {};
const certErrors = [];

try {
  main = await startServer();
  authSrv = await startServer({ AUTH_TOKENS: AUTH_TOKEN });
  worker = await unstable_dev('worker-app.ts', {
    config: 'wrangler.toml',
    vars: {
      BQ_HOST: '127.0.0.1',
      BQ_PORT: String(main.port),
      BQ_AUTH_PORT: String(authSrv.port),
      BQ_AUTH_TOKEN: AUTH_TOKEN,
    },
    experimental: { disableExperimentalWarning: true },
  });

  for (const [route, check] of Object.entries(BASE_CHECKS)) {
    const started = Date.now();
    try {
      const resp = await worker.fetch(`http://w${route}`);
      const body = await resp.json();
      if (!body.ok) throw new Error(body.error ?? `HTTP ${resp.status}`);
      if (!check(body)) throw new Error(`assertion failed: ${JSON.stringify(body)}`);
      console.log(`PASS workers ${route} (${Date.now() - started}ms)`);
    } catch (err) {
      failed += 1;
      const message = err.message ?? String(err);
      certErrors.push({ contract: route.slice(1), message });
      console.error(`FAIL workers ${route}: ${message}`);
    }
  }

  for (const route of CERT_ROUTES) {
    const started = Date.now();
    try {
      const resp = await worker.fetch(`http://w${route}`);
      const body = await resp.json();
      const keyCount = mergeRecords(covered, body.records);
      const routeErrors = Array.isArray(body.errors) ? body.errors : [];
      if (routeErrors.length > 0) {
        for (const message of routeErrors) {
          certErrors.push({ contract: route.slice(1), message: String(message) });
        }
        throw new Error(routeErrors.join('; '));
      }
      if (!body.ok) throw new Error(body.error ?? `HTTP ${resp.status}`);
      if (keyCount === 0) throw new Error('route recorded 0 coverage keys');
      console.log(`PASS workers ${route} (${keyCount} keys, ${Date.now() - started}ms)`);
    } catch (err) {
      failed += 1;
      const message = err.message ?? String(err);
      if (!certErrors.some((e) => e.contract === route.slice(1))) {
        certErrors.push({ contract: route.slice(1), message });
      }
      console.error(`FAIL workers ${route}: ${message}`);
    }
  }
} finally {
  if (COVERAGE_OUT) {
    mkdirSync(dirname(COVERAGE_OUT), { recursive: true });
    writeFileSync(COVERAGE_OUT, `${JSON.stringify({ covered, errors: certErrors }, null, 2)}\n`);
  }
  if (worker) await worker.stop();
  if (main) await main.stop();
  if (authSrv) await authSrv.stop();
}

const total = Object.keys(BASE_CHECKS).length + CERT_ROUTES.length;
console.log(
  `\n${total - failed}/${total} passed (inside workerd, ${Object.keys(covered).length} keys)`
);
process.exit(failed > 0 ? 1 : 0);
