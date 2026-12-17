/**
 * Security hardening regression suite — Wave 2 (Cloud, Backup, PG stallConfig, CLI updater, Core/SandboxedWorker)
 * Written test-first (RED before fixes, GREEN after fixes) with zero mocks.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import {
  chmodSync,
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { TtlChecker } from '../src/client/bunqueue/ttl';
import { SandboxedWorker } from '../src/client/sandboxed/worker';
import { swapBinaryAtomically } from '../src/cli/commands/updateArchive';
import { gunzipAsync, sha256 } from '../src/infrastructure/backup/s3BackupIo';
import { restoreBackup } from '../src/infrastructure/backup/s3BackupOperations';
import { handleCommand as handleCloudCommand } from '../src/infrastructure/cloud/commandHandler';
import { redactData } from '../src/infrastructure/cloud/redact';
import { collectSnapshot } from '../src/infrastructure/cloud/snapshotCollector';
import { expandCronShortcut, describeCron } from '../src/infrastructure/scheduler/cronParser';
import { handleCommand } from '../src/infrastructure/server/handler';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { sanitizeConfigNumbers } from '../src/infrastructure/server/handlers/advanced/configNumbers';
import { startLocalS3Server } from './support/real-s3-server';

const cleanups: Array<() => Promise<void> | void> = [];
afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
});

describe('Security Hardening Wave 2: Cloud, Backup, PG, CLI, Core & SandboxedWorker', () => {
  test('H4 + M3 + M4: Cloud redacts nested fields, remote commands, crons, jobResults; blocks prototype actions; omits activeLocks token', async () => {
    // H4: recursive redaction preserves arrays and strips nested secrets
    const nested = {
      user: { password: 'nested-password-1', tokens: [{ apiKey: 'nested-key-2', ok: true }] },
      list: [{ password: 'array-password-3' }],
      safe: 'visible',
    };
    const redacted = redactData(nested, ['password', 'apiKey']) as Record<string, unknown>;
    expect(Array.isArray(redacted.list)).toBe(true);
    const serializedRedacted = JSON.stringify(redacted);
    expect(serializedRedacted).not.toContain('nested-password-1');
    expect(serializedRedacted).not.toContain('nested-key-2');
    expect(serializedRedacted).not.toContain('array-password-3');
    expect(serializedRedacted).toContain('visible');

    // H4 + M4: snapshots redact cron.data & jobResults and omit raw activeLocks[].token
    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());
    const j1 = await qm.push('cloud-q', {
      data: { user: { password: 'job-secret-99' }, ok: 1 },
    });
    const pulled = await qm.pullWithLock('cloud-q', 'worker-1', 30_000);
    expect(pulled.job).not.toBeNull();
    expect(pulled.token).toBeTruthy();

    // Second job completed with secret in result
    const j2 = await qm.push('cloud-res-q', { data: { apiKey: 'req-secret-88' } });
    const pulled2 = await qm.pullWithLock('cloud-res-q', 'worker-2', 30_000);
    await qm.ack(pulled2.job!.id, { apiKey: 'result-secret-77', status: 'ok' }, pulled2.token!);

    qm.addCron({
      name: 'secret-cron',
      queue: 'cloud-q',
      data: { password: 'cron-secret-66', label: 'daily' },
      repeatEvery: 60_000,
    });

    const snapshot = await collectSnapshot({
      queueManager: qm,
      instanceId: 'inst-sec',
      instanceName: 'sec',
      startedAt: Date.now(),
      sequenceId: 1,
      includeHeavy: true,
      redactFields: ['password', 'apiKey'],
      includeJobData: true,
    });
    const snapText = JSON.stringify(snapshot);
    expect(snapText).not.toContain('job-secret-99');
    expect(snapText).not.toContain('result-secret-77');
    expect(snapText).not.toContain('cron-secret-66');
    expect(snapText).not.toContain(pulled.token!);

    // H4: remote cloud commands honor includeJobData=false & redactFields
    const cmdCtx = {
      includeJobData: true,
      redactFields: ['password', 'apiKey'],
    };
    const getRes = await handleCloudCommand(
      qm,
      { type: 'command', id: 'c1', action: 'job:get', jobId: String(j2.id) },
      cmdCtx
    );
    expect(getRes.success).toBe(true);
    expect(JSON.stringify(getRes)).not.toContain('req-secret-88');
    expect(JSON.stringify(getRes)).not.toContain('result-secret-77');

    const hiddenRes = await handleCloudCommand(
      qm,
      { type: 'command', id: 'c2', action: 'job:result', jobId: String(j2.id) },
      { includeJobData: false, redactFields: [] }
    );
    expect(hiddenRes.success).toBe(true);
    expect(JSON.stringify(hiddenRes)).not.toContain('result-secret-77');

    // M3: prototype properties on COMMANDS must be rejected as unknown commands
    for (const protoAction of ['toString', 'constructor', 'valueOf', '__proto__']) {
      const res = await handleCloudCommand(qm, {
        type: 'command',
        id: `proto-${protoAction}`,
        action: protoAction,
      });
      expect(res.success).toBe(false);
      expect(res.error).toContain('Unknown command');
    }
    expect(j1.id).toBeTruthy();
  });

  test('M5: S3 restore enforces bounded decompression against oversized gzip payloads and rejects traversal keys', async () => {
    const s3Server = startLocalS3Server();
    const dir = mkdtempSync(join(tmpdir(), 'bq-sec-s3-'));
    cleanups.push(async () => {
      await s3Server.stop();
      rmSync(dir, { recursive: true, force: true });
    });
    const dbPath = join(dir, 'live.db');

    // Gzip bomb whose decompressed output exceeds declared metadata.size must fail inside decompression
    const bigPayload = new Uint8Array(64 * 1024).fill(0x41);
    const compressed = Bun.gzipSync(bigPayload);
    const key = 'backups/oversized.db';
    s3Server.putObject(key, compressed);
    s3Server.putObject(
      `${key}.meta.json`,
      new TextEncoder().encode(
        JSON.stringify({
          timestamp: new Date().toISOString(),
          version: '1.0',
          size: 1024, // declares 1 KiB while gzip expands to 64 KiB
          compressedSize: compressed.byteLength,
          checksum: sha256(new Uint8Array(1024)),
          compressed: true,
        })
      )
    );
    const oversized = await restoreBackup(
      key,
      s3Server.createConfig(dbPath),
      s3Server.createClient()
    );
    expect(oversized.success).toBe(false);
    expect(oversized.error).toMatch(/exceeds|size mismatch|decompressed/i);

    // Direct gunzipAsync with maxBytes cap aborts oversized streams
    await expect(
      (gunzipAsync as (d: Uint8Array, maxBytes?: number) => Promise<Uint8Array>)(compressed, 4096)
    ).rejects.toThrow(/exceeds maximum/i);

    // Traversal key must be rejected before accessing S3
    const res = await restoreBackup(
      '../etc/passwd.db',
      s3Server.createConfig(dbPath),
      s3Server.createClient()
    );
    expect(res.success).toBe(false);
    expect(res.error).toMatch(/invalid backup key|traversal/i);
  });

  test('M6: SetStallConfig strips unknown arbitrary keys instead of persisting junk into queue state', () => {
    const sanitized = sanitizeConfigNumbers(
      {
        enabled: false,
        stallInterval: -100,
        maxStalls: 3,
        gracePeriod: 1000,
        maliciousBlob: 'x'.repeat(10_000),
      },
      ['stallInterval', 'maxStalls', 'gracePeriod'],
      ['enabled', 'stallInterval', 'maxStalls', 'gracePeriod']
    );
    expect(sanitized.maliciousBlob).toBeUndefined();
    expect(sanitized.enabled).toBe(false);
    expect(sanitized.stallInterval).toBe(0);
    expect(sanitized.maxStalls).toBe(3);
    expect(sanitized.gracePeriod).toBe(1000);
  });

  test('M7: swapBinaryAtomically does not follow pre-planted .prev or .tmp symlinks', () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-sec-swap-'));
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
    const targetBin = join(dir, 'bunqueue');
    const stagedBin = join(dir, 'staged');
    const victim = join(dir, 'victim-file');

    writeFileSync(targetBin, '#!/bin/sh\necho "bunqueue v2.10.0"\n', 'utf8');
    writeFileSync(stagedBin, '#!/bin/sh\necho "bunqueue v2.10.1"\n', 'utf8');
    writeFileSync(victim, 'UNTOUCHED-VICTIM-DATA', 'utf8');
    chmodSync(targetBin, 0o755);
    chmodSync(stagedBin, 0o755);
    chmodSync(victim, 0o600);

    // Pre-plant symlinks at legacy predictable paths
    symlinkSync(victim, `${targetBin}.prev`);
    symlinkSync(victim, `${targetBin}.tmp.${process.pid}`);

    const ver = swapBinaryAtomically(stagedBin, targetBin, false);
    expect(ver).toBe('bunqueue v2.10.1');
    expect(readFileSync(victim, 'utf8')).toBe('UNTOUCHED-VICTIM-DATA');
    expect(existsSync(`${targetBin}.prev`)).toBe(true); // pre-planted symlink untouched
  });

  test('M9 + L5 + L6: TtlChecker null-proto, watchThread non-object IPC guard, RelayPublish maxSize cap, CRON_SHORTCUTS guard', async () => {
    // M9a: core TtlChecker handles prototype keys safely
    const ttl = new TtlChecker({ defaultTtl: 1000, perName: { normal: 5000 } });
    expect(ttl.getTtl('toString')).toBe(1000);
    expect(ttl.getTtl('constructor')).toBe(1000);
    expect(ttl.isExpired('toString', Date.now() - 2000)).toBe(true);
    ttl.setNameTtl('__proto__', 2500);
    expect(ttl.getTtl('__proto__')).toBe(2500);

    // M9b: real SandboxedWorker thread emitting null/primitive IPC frames survives and processes jobs
    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());
    const procDir = mkdtempSync(join(tmpdir(), 'bq-sec-ipc-'));
    cleanups.push(() => rmSync(procDir, { recursive: true, force: true }));
    const procPath = join(procDir, 'noisy-proc.ts');
    writeFileSync(
      procPath,
      [
        'globalThis.postMessage(null);',
        'globalThis.postMessage("primitive-str");',
        'export default async (job: { data: { n: number } }) => {',
        '  globalThis.postMessage(null);',
        '  return { doubled: job.data.n * 2 };',
        '};',
        '',
      ].join('\n'),
      'utf8'
    );
    const sw = new SandboxedWorker('sec-ipc-q', {
      processor: procPath,
      concurrency: 1,
      manager: qm,
    });
    cleanups.push(async () => {
      await sw.stop(true);
    });
    await sw.start();
    const job = await qm.push('sec-ipc-q', { data: { n: 21 } });
    const wait = await qm.waitForJobCompletion(job.id, 5_000);
    expect(wait).toBe(true);
    expect(qm.getResult(job.id)).toEqual({ doubled: 42 });

    // L6: CRON_SHORTCUTS does not leak Object.prototype methods
    expect(expandCronShortcut('constructor')).toBe('constructor');
    expect(() => describeCron('constructor')).not.toThrow();
    expect(() => describeCron('toString')).not.toThrow();

    // L5: RelayPublish enforces server-side maxSize ceiling
    const ctx: HandlerContext = {
      queueManager: qm,
      authTokens: new Set<string>(),
      authenticated: true,
      clientId: 'relay-sec',
    };
    const oversized = await handleCommand(
      {
        cmd: 'RelayPublish',
        namespace: 'sec-ns',
        topic: 'a.b',
        data: { blob: 'x'.repeat(600 * 1024) },
        maxSize: 10 * 1024 * 1024,
      } as unknown as Parameters<typeof handleCommand>[0],
      ctx
    );
    expect(oversized.ok).toBe(false);
  });
});
