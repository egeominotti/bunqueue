#!/usr/bin/env bun
/**
 * The Bunqueue Omega Certification Suite (Acts 2-8).
 * Run standalone via `bun run test:omega` or end-to-end with Act 1 Polyglot Relay
 * and PostgreSQL 19 on a clean Debian 13 Proxmox KVM VM via `bun run test:omega:proxmox`.
 */
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { runAct2CrashRecovery } from './act2-crash-recovery';
import { runAct3HostileSandbox } from './act3-hostile-sandbox';
import { runAct4BullmqParity } from './act4-bullmq-parity';
import { runAct5Transports } from './act5-transports';
import { runAct6DurableAiAndCli } from './act6-durable-ai-cli';
import { runAct7PostgresHa } from './act7-postgres-ha';
import { runAct8FinalHygiene } from './act8-hygiene';
import { killTrackedBrokers, type OmegaContext } from './harness';

const workDir = mkdtempSync(join(tmpdir(), 'bq-omega-'));
const outDir = process.env.OMEGA_OUT_DIR
  ? resolve(process.env.OMEGA_OUT_DIR)
  : resolve(process.cwd(), 'artifacts', 'omega-certification');
mkdirSync(outDir, { recursive: true });

const ctx: OmegaContext = {
  workDir,
  outDir,
  pgUrl: process.env.BUNQUEUE_TEST_POSTGRES_URL || '',
  requirePostgres: process.env.OMEGA_REQUIRE_POSTGRES === '1',
  failures: [],
  results: {},
};

const acts: Array<[string, string, (c: OmegaContext) => Promise<Record<string, unknown>>]> = [
  [
    'act2CrashRecovery',
    'ACT 2: Mid-Flight SIGKILL Crash + Cold SQLite WAL Restart',
    runAct2CrashRecovery,
  ],
  [
    'act3HostileSandbox',
    'ACT 3: Hostile SandboxedWorker (process) Chaos Torture',
    runAct3HostileSandbox,
  ],
  [
    'act4BullmqParity',
    'ACT 4: Full BullMQ Parity + Groups + Dynamic Children + Simple Mode',
    runAct4BullmqParity,
  ],
  [
    'act5Transports',
    'ACT 5: HTTP/SSE/WS/HMAC-Webhook/Prometheus/TLS+HotReload/Forwarder',
    runAct5Transports,
  ],
  [
    'act6DurableAiAndCli',
    'ACT 6: Workflow DSL + Saga + AgentJournal + MCP HTTP + Real CLI',
    runAct6DurableAiAndCli,
  ],
  [
    'act7PostgresHa',
    'ACT 7: 2-Broker Active-Active PostgreSQL HA + Live SIGKILL Failover',
    runAct7PostgresHa,
  ],
  [
    'act8FinalHygiene',
    'ACT 8: Final Mathematical Collection & Memory Hygiene Check',
    runAct8FinalHygiene,
  ],
];

let cleaned = false;
function cleanupSync(): void {
  if (cleaned) return;
  cleaned = true;
  killTrackedBrokers();
  rmSync(workDir, { recursive: true, force: true });
}
process.once('SIGINT', () => {
  cleanupSync();
  process.exit(130);
});
process.once('SIGTERM', () => {
  cleanupSync();
  process.exit(143);
});

console.log(`=== OMEGA WORKDIR: ${workDir} ===`);
let exitCode = 0;
try {
  for (const [key, label, fn] of acts) {
    console.log(`\n--- ${label} ---`);
    const res = await fn(ctx);
    ctx.results[key] = res;
    const status = String(res.status ?? 'PASS');
    const actTag = label.split(':')[0];
    console.log(`${actTag} ${status}:`, JSON.stringify(res));
  }
  const skipped = Object.entries(ctx.results)
    .filter(([, r]) => String((r as { status?: string }).status ?? '') !== 'PASS')
    .map(([k]) => k);
  const verdict = skipped.length === 0 ? 'PASS' : 'PASS_WITH_SKIPPED';
  writeFileSync(
    join(outDir, 'omega-acts-2-8.json'),
    JSON.stringify({ verdict, skipped, failures: ctx.failures, results: ctx.results }, null, 2)
  );
  console.log(
    skipped.length === 0
      ? '\n=== OMEGA ACTS 2-8: 100% PASS ==='
      : `\n=== OMEGA ACTS 2-8: ${verdict} (skipped: ${skipped.join(', ')}) ===`
  );
} catch (err) {
  exitCode = 1;
  const msg = err instanceof Error ? err.message : String(err);
  if (!ctx.failures.includes(msg)) ctx.failures.push(msg);
  writeFileSync(
    join(outDir, 'omega-acts-2-8.json'),
    JSON.stringify({ verdict: 'FAIL', failures: ctx.failures, results: ctx.results }, null, 2)
  );
  console.error(err);
} finally {
  cleanupSync();
}
process.exit(exitCode);
