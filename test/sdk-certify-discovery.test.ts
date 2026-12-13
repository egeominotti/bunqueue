import { describe, expect, test } from 'bun:test';
import { cp, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import {
  expectedKeysForCell,
  isCellApplicable,
  verifyCellCoverage,
} from '../scripts/sdk-certify/applicability';
import { discoverSdkSurface } from '../scripts/sdk-certify/discover-surface';
import { scanForTestDoubles, writeCertificationReport } from '../scripts/sdk-certify/report';
import type { CoverageRecord } from './core-e2e/support/tracker';

describe('sdk-certify compiler discovery', () => {
  const entry = resolve(import.meta.dir, '../sdk/typescript/dist/index.d.ts');

  test('discovers canonical classes, additive classes, inherited ConnectionBase, static methods, and values', () => {
    const entries = discoverSdkSurface(entry);
    const byKey = new Map(entries.map((item) => [item.key, item]));
    const keys = new Set(byKey.keys());

    for (const required of [
      'Queue.add',
      'Worker.getNextJob',
      'Worker.RateLimitError',
      'Job.updateProgress',
      'Job.fromId',
      'Job.fromJSON',
      'Job.create',
      'Job.createBulk',
      'Job.addJobLog',
      'BrokerAdmin.getDashboardOverview',
      'BrokerAdmin.waitUntilReady',
      'Connection.connect',
      'Connection.call',
      'Connection.disconnect',
      'ConnectionPool.call',
      'Backoffs.normalize',
      'Backoffs.calculate',
      'AuthError',
      'UnrecoverableError',
      'isUnrecoverableError',
      'defineConfig',
      'consoleLogger',
      'noopLogger',
      'MetricsTime',
      'QueuePro',
      'WorkerPro',
      'QueueEventsPro',
      'UNRECOVERABLE_ERROR_BRAND',
      'MAX_FRAME_SIZE',
      'PROTOCOL_VERSION',
      '__version__',
    ]) {
      expect(keys.has(required)).toBe(true);
    }

    expect(byKey.get('Queue.add')?.kind).toBe('method');
    expect(byKey.get('Backoffs.normalize')?.kind).toBe('static-method');
    expect(byKey.get('Worker.RateLimitError')?.kind).toBe('static-method');
    expect(byKey.get('Job.fromId')?.kind).toBe('static-method');
    expect(byKey.get('defineConfig')?.kind).toBe('function');
    expect(byKey.get('consoleLogger')?.kind).toBe('function');
    expect(byKey.get('isUnrecoverableError')?.kind).toBe('function');
    expect(byKey.get('AuthError')?.kind).toBe('error-class');
    expect(byKey.get('UnrecoverableError')?.kind).toBe('error-class');
    expect(byKey.get('MetricsTime')?.kind).toBe('value');
    expect(byKey.get('QueuePro')?.kind).toBe('value');
    expect(byKey.get('noopLogger')?.kind).toBe('value');
    expect(byKey.get('__version__')?.kind).toBe('value');

    expect([...keys].some((key) => key.startsWith('Workflow.'))).toBe(false);
    expect(keys.has('Connection.addListener')).toBe(false);
    expect(keys.has('Connection.emit')).toBe(false);
    expect(keys.has('Connection.teardown')).toBe(false);
    expect(keys.has('BrokerAdmin.call')).toBe(false);
    expect(keys.has('Queue.addListener')).toBe(false);
    expect(keys.has('Queue.on')).toBe(true);

    const sorted = entries.map((item) => item.key);
    expect(sorted).toEqual([...sorted].sort());
  });

  test('fails closed when any applicable key is missing or unexpected for a cell', () => {
    const entries = discoverSdkSurface(entry);
    const expected = expectedKeysForCell(entries, 'node-tcp');
    expect(expected).toContain('BrokerAdmin.getStats');
    expect(expected).not.toContain('Queue.getJobs');

    const partial = new Set(expected.slice(1));
    const missingCheck = verifyCellCoverage(entries, 'node-tcp', partial);
    expect(missingCheck.ok).toBe(false);
    expect(missingCheck.missing).toEqual([expected[0]]);
    expect(missingCheck.unexpected).toEqual([]);

    const withUnexpected = new Set([...expected, 'Queue.getJobs']);
    const unexpectedCheck = verifyCellCoverage(entries, 'node-tcp', withUnexpected);
    expect(unexpectedCheck.ok).toBe(false);
    expect(unexpectedCheck.missing).toEqual([]);
    expect(unexpectedCheck.unexpected).toEqual(['Queue.getJobs']);

    const exactCheck = verifyCellCoverage(entries, 'node-tcp', new Set(expected));
    expect(exactCheck).toEqual({ missing: [], unexpected: [], ok: true });
  });

  test('bun-embedded excludes only TCP-only surfaces and keeps embedded sync boundaries', () => {
    const entries = discoverSdkSurface(entry);
    const expected = expectedKeysForCell(entries, 'bun-embedded');
    expect(expected).toContain('Queue.getJobs');
    expect(expected).toContain('Bunqueue.count');
    expect(expected).toContain('QueueGroup.listQueues');
    expect(expected).toContain('defineConfig');
    expect(expected).toContain('UnrecoverableError');
    expect(expected).not.toContain('BrokerAdmin.getStats');
    expect(expected).not.toContain('Connection.call');
    expect(expected).not.toContain('ConnectionPool.call');
    expect(expected).not.toContain('TcpConnectionPool.send');

    const adminEntry = entries.find((item) => item.key === 'BrokerAdmin.getStats');
    expect(adminEntry).toBeDefined();
    if (adminEntry) {
      expect(isCellApplicable(adminEntry, 'bun-embedded')).toBe(false);
      expect(isCellApplicable(adminEntry, 'bun-tcp')).toBe(true);
      expect(isCellApplicable(adminEntry, 'deno-tcp')).toBe(true);
      expect(isCellApplicable(adminEntry, 'postgres-tcp')).toBe(true);
    }
  });

  test('workers-tcp enforces per-method coverage and excludes only runtime-impossible methods', () => {
    const entries = discoverSdkSurface(entry);
    const expected = expectedKeysForCell(entries, 'workers-tcp');
    expect(expected).toContain('Queue.add');
    expect(expected).toContain('BrokerAdmin.getStats');
    expect(expected).toContain('Job.updateData');
    expect(expected).toContain('Job.fromId');
    expect(expected).toContain('Connection.call');
    expect(expected).toContain('Bunqueue.add');
    expect(expected).toContain('QueueGroup.listQueuesAsync');
    expect(expected).not.toContain('SandboxedWorker.start');
    expect(expected).not.toContain('Worker.run');
    expect(expected).not.toContain('Forwarder.close');
    expect(expected).not.toContain('QueueEvents.run');
    expect(expected).not.toContain('Queue.forward');
    expect(expected).not.toContain('Queue.streamJob');
    expect(expected).not.toContain('Queue.waitJobUntilFinished');
    expect(expected).not.toContain('Job.waitUntilFinished');
    expect(expected).not.toContain('QueueGroup.getWorker');
    expect(expected).not.toContain('Bunqueue.streamJob');
    expect(expected).not.toContain('Bunqueue.use');
    expect(expected).not.toContain('Bunqueue.trigger');
    expect(expected).not.toContain('Bunqueue.cancel');
    expect(expected).not.toContain('Bunqueue.getSignal');
    expect(expected).not.toContain('Bunqueue.isCancelled');
    expect(expected).not.toContain('Queue.getJobs');
  });

  test('scanForTestDoubles detects forbidden double calls and accepts clean trees', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'sdk-certify-scan-'));
    try {
      const cleanFile = join(dir, 'clean.ts');
      await writeFile(cleanFile, 'export const run = () => Promise.resolve(42);\n');
      expect(await scanForTestDoubles([dir])).toEqual([]);

      const badToken = `${'sp'}${'yOn'}`;
      const badFile = join(dir, 'bad.ts');
      await writeFile(badFile, `export const run = () => ${badToken}(console, 'log');\n`);
      const violations = await scanForTestDoubles([dir]);
      expect(violations).toHaveLength(1);
      expect(violations[0]).toContain('bad.ts:1');

      const sdkCertifyDir = resolve(import.meta.dir, '../scripts/sdk-certify');
      expect(await scanForTestDoubles([sdkCertifyDir])).toEqual([]);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  test('writeCertificationReport writes matrix JSON and em-dash-free Markdown', async () => {
    const outDir = await mkdtemp(join(tmpdir(), 'sdk-certify-report-'));
    try {
      const entries = discoverSdkSurface(entry);
      const sampleRecord: CoverageRecord = {
        contract: 'sample',
        durationMs: 1.5,
        key: 'Queue.add',
        method: 'add',
        mode: 'tcp',
        operation: 'async-success',
        source: 'test/core-e2e/contracts/queue-query-contract.ts:10',
        surface: 'Queue',
      };
      const { mdPath, jsonPath } = await writeCertificationReport(outDir, entries, {
        'node-tcp': { 'Queue.add': [sampleRecord] },
      });
      const [md, rawJson] = await Promise.all([
        readFile(mdPath, 'utf8'),
        readFile(jsonPath, 'utf8'),
      ]);
      expect(md).toContain('# bunqueue-client Certification Matrix');
      expect(md).toContain('| `Queue.add` |');
      expect(md).toContain('MISSING');
      expect(md).toContain('PASS');
      expect(md).toContain('N/A');
      expect(/[\u2013\u2014]/.test(md)).toBe(false);

      const parsed = JSON.parse(rawJson) as {
        ok: boolean;
        totalEntries: number;
        cells: Record<
          string,
          { executed: boolean; status: string; ok: boolean; missing: string[]; covered: number }
        >;
      };
      expect(parsed.ok).toBe(false);
      expect(parsed.totalEntries).toBe(entries.length);
      expect(parsed.cells['node-tcp'].executed).toBe(true);
      expect(parsed.cells['node-tcp'].status).toBe('FAIL');
      expect(parsed.cells['node-tcp'].ok).toBe(false);
      expect(parsed.cells['node-tcp'].covered).toBe(1);
      expect(parsed.cells['node-tcp'].missing.length).toBeGreaterThan(0);
      expect(parsed.cells['bun-embedded'].executed).toBe(false);
      expect(parsed.cells['bun-embedded'].status).toBe('NOT_RUN');
      expect(parsed.cells['bun-embedded'].ok).toBe(false);

      const fullRecords: Record<string, CoverageRecord[]> = Object.fromEntries(
        expectedKeysForCell(entries, 'node-tcp').map((key) => [
          key,
          [{ ...sampleRecord, key, method: key }],
        ])
      );
      const passDir = await mkdtemp(join(tmpdir(), 'sdk-certify-pass-'));
      try {
        const pass = await writeCertificationReport(passDir, entries, { 'node-tcp': fullRecords });
        const passParsed = JSON.parse(await readFile(pass.jsonPath, 'utf8')) as typeof parsed;
        expect(passParsed.ok).toBe(true);
        expect(passParsed.cells['node-tcp'].status).toBe('PASS');
        expect(passParsed.cells['node-tcp'].ok).toBe(true);
        expect(passParsed.cells['bun-embedded'].status).toBe('NOT_RUN');
        expect(passParsed.cells['bun-embedded'].ok).toBe(false);
      } finally {
        await rm(passDir, { recursive: true, force: true });
      }

      const errDir = await mkdtemp(join(tmpdir(), 'sdk-certify-errors-'));
      try {
        const errItem = { contract: 'resilience-chaos', message: 'Queue reconnect loop' };
        const failed = await writeCertificationReport(
          errDir,
          entries,
          { 'node-tcp': fullRecords },
          { 'node-tcp': [errItem] }
        );
        expect(failed.ok).toBe(false);
        const [errMd, errRaw] = await Promise.all([
          readFile(failed.mdPath, 'utf8'),
          readFile(failed.jsonPath, 'utf8'),
        ]);
        const errParsed = JSON.parse(errRaw) as typeof parsed & {
          cells: Record<string, { unexpected: string[]; errors: Array<typeof errItem> }>;
        };
        expect(errParsed.ok).toBe(false);
        expect(errParsed.cells['node-tcp'].missing).toEqual([]);
        expect(errParsed.cells['node-tcp'].unexpected).toEqual([]);
        expect(errParsed.cells['node-tcp'].status).toBe('FAIL');
        expect(errParsed.cells['node-tcp'].ok).toBe(false);
        expect(errParsed.cells['node-tcp'].errors).toEqual([errItem]);
        expect(errMd).toContain('Overall status: **FAIL**');
        expect(errMd).toContain('## Contract Errors');
        expect(/[\u2013\u2014]/.test(errMd)).toBe(false);
      } finally {
        await rm(errDir, { recursive: true, force: true });
      }

      const emptyDir = await mkdtemp(join(tmpdir(), 'sdk-certify-empty-'));
      try {
        const empty = await writeCertificationReport(emptyDir, entries, {});
        const emptyParsed = JSON.parse(await readFile(empty.jsonPath, 'utf8')) as { ok: boolean };
        expect(emptyParsed.ok).toBe(false);
        const zeroEntries = await writeCertificationReport(emptyDir, [], { 'node-tcp': {} });
        const zeroParsed = JSON.parse(
          await readFile(zeroEntries.jsonPath, 'utf8')
        ) as typeof parsed;
        expect(zeroParsed.ok).toBe(false);
        expect(zeroParsed.cells['node-tcp'].ok).toBe(false);
        expect(zeroParsed.cells['node-tcp'].status).toBe('FAIL');
      } finally {
        await rm(emptyDir, { recursive: true, force: true });
      }
    } finally {
      await rm(outDir, { recursive: true, force: true });
    }
  });

  test('fails closed on broken or empty declaration entries and empty surface lists', async () => {
    expect(() => discoverSdkSurface(join(tmpdir(), 'nonexistent-sdk-index.d.ts'))).toThrow(
      'SDK declaration entry not found'
    );
    expect(verifyCellCoverage([], 'node-tcp', new Set())).toEqual({
      missing: [],
      unexpected: [],
      ok: false,
    });

    const dir = await mkdtemp(join(tmpdir(), 'sdk-certify-isolated-'));
    try {
      const brokenEntry = join(dir, 'broken.d.ts');
      await writeFile(brokenEntry, "export * from './missing.js';\n");
      expect(() => discoverSdkSurface(brokenEntry)).toThrow('No public SDK surface entries');

      const distCopy = join(dir, 'node_modules', 'bunqueue-client', 'dist');
      await cp(resolve(import.meta.dir, '../sdk/typescript/dist'), distCopy, { recursive: true });
      expect(discoverSdkSurface(join(distCopy, 'index.d.ts'))).toEqual(discoverSdkSurface(entry));
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});
