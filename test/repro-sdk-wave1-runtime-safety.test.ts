import { describe, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createWrapperScript, cleanupWrapperScript } from '../src/client/sandboxed/wrapper';
import { installClientClosedFilter } from '../src/client/tcp/errors';
import { uuid } from '../sdk/typescript/src/canonical-transport/runtime';

const ROOT = resolve(import.meta.dir, '..');

describe('Wave 1 runtime safety & packaging regressions (W1-4, W1-5, W1-7, W1-8)', () => {
  test('W1-4: createWrapperScript uses file:// URL for processor dynamic import', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-wrapper-url-'));
    let wrapperPath: string | null = null;
    try {
      const proc = join(dir, 'proc.mjs');
      writeFileSync(proc, 'export default async (job) => job.data;');
      wrapperPath = await createWrapperScript('url-test', proc);
      const source = readFileSync(wrapperPath, 'utf8');
      expect(source).toContain('import("file://');
    } finally {
      await cleanupWrapperScript(wrapperPath);
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('W1-4 & W1-5: built dist/index.js has no bare Node built-in imports, no eager node:worker_threads, and no server config loader', () => {
    const bundle = readFileSync(resolve(ROOT, 'sdk/typescript/dist/index.js'), 'utf8');
    const importStmts = [
      ...bundle.matchAll(/\bimport(?:\s+[\s\S]*?|\s*\{[^}]*\})\s*from\s*["']([^"']+)["']/g),
    ]
      .filter((m) => !m[0].includes('__bunqueueParentPort'))
      .map((m) => m[1]);

    // Guard against vacuous match on minified output
    expect(importStmts.length).toBeGreaterThan(0);
    // No top-level node:worker_threads import
    expect(importStmts.some((spec) => spec.includes('worker_threads'))).toBe(false);
    // No bare built-in imports like from "os" or from "events"
    expect(importStmts.some((spec) => /^(os|events|fs|path|net|tls|crypto)$/.test(spec))).toBe(
      false
    );
    // No dead server config loader / s3BackupDefaults dragged into client dist
    expect(bundle).not.toContain('src/config/loader.ts');
    expect(bundle).not.toContain('s3BackupDefaults');
  });

  test('W1-7: installClientClosedFilter is safe when process.listeners/on are missing', () => {
    const origListeners = process.listeners;
    const origOn = process.on;
    try {
      Object.defineProperty(process, 'listeners', { value: undefined, configurable: true });
      Object.defineProperty(process, 'on', { value: undefined, configurable: true });
      expect(() => installClientClosedFilter()).not.toThrow();
    } finally {
      Object.defineProperty(process, 'listeners', { value: origListeners, configurable: true });
      Object.defineProperty(process, 'on', { value: origOn, configurable: true });
    }
  });

  test('W1-7: msgpackProbe initializes lazily on first use, not at module load time', async () => {
    const probePath = JSON.stringify(resolve(ROOT, 'src/shared/msgpackProbe.ts'));
    const viewsPath = JSON.stringify(resolve(ROOT, 'src/shared/msgpackByteViews.ts'));
    const script = `
      const probeMod = await import(${probePath});
      const atLoad = probeMod.moreTypesReadCount();
      const { packWithByteViews } = await import(${viewsPath});
      packWithByteViews({ a: 1 });
      const afterUse = probeMod.moreTypesReadCount();
      console.log(JSON.stringify({ atLoad, afterUse }));
    `;
    const child = Bun.spawn([process.execPath, '-e', script], { stdout: 'pipe', stderr: 'pipe' });
    const [out, err] = await Promise.all([
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
    ]);
    expect(await child.exited).toBe(0);
    expect(err).toBe('');
    const parsed = JSON.parse(out.trim()) as { atLoad: number; afterUse: number };
    expect(parsed.atLoad).toBe(0);
    expect(parsed.afterUse).toBeGreaterThan(0);
  });

  test('W1-8: portable uuid() is strictly monotonic within the same millisecond and on clock rollback', () => {
    const origNow = Date.now;
    let fakeNow = 1_750_000_000_000;
    Date.now = () => fakeNow;
    try {
      const ids: string[] = [];
      for (let i = 0; i < 5000; i++) ids.push(uuid());
      // Simulate clock moving backward by 10 seconds
      fakeNow -= 10_000;
      for (let i = 0; i < 100; i++) ids.push(uuid());

      const v7Regex = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
      for (let i = 0; i < ids.length; i++) {
        expect(ids[i]).toMatch(v7Regex);
        if (i > 0) {
          expect(ids[i] > ids[i - 1]).toBe(true);
        }
      }
    } finally {
      Date.now = origNow;
    }
  });

  test('W1-4: ThreadWorker forwards maxMemory and cleanup() handles already-removed directories', async () => {
    const { ThreadWorker } =
      await import('../sdk/typescript/src/canonical-transport/thread-worker');
    const dir = mkdtempSync(join(tmpdir(), 'bq-thread-mem-'));
    let wrapperPath: string | null = null;
    let worker: InstanceType<typeof ThreadWorker> | undefined;
    try {
      const proc = join(dir, 'proc.mjs');
      writeFileSync(proc, 'export default async (job) => ({ doubled: job.data.n * 2 });');
      wrapperPath = await createWrapperScript('mem-test', proc);
      worker = new ThreadWorker(wrapperPath, { smol: true, maxMemory: 64 });
      const res = await new Promise<unknown>((resDone, rejDone) => {
        worker!.onerror = (e) => rejDone(e.error);
        worker!.onmessage = ({ data }) => {
          const msg = data as { type: string; result?: unknown };
          if (msg.type === 'ready') {
            worker!.postMessage({ type: 'job', job: { id: '1', name: 't', data: { n: 21 } } });
          } else if (msg.type === 'result') {
            resDone(msg.result);
          }
        };
      });
      expect(res).toEqual({ doubled: 42 });
      // Remove internal temp dir early to ensure cleanup() never throws
      const internalDir = (worker as unknown as { directory: string }).directory;
      rmSync(internalDir, { recursive: true, force: true });
      await expect(worker.terminate()).resolves.toBeTypeOf('number');
    } finally {
      await worker?.terminate();
      await cleanupWrapperScript(wrapperPath);
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('W1-8: embedded.ts buffers early onSharedManagerShutdown listeners and forwards getSharedManager args', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-embedded-proxy-'));
    try {
      const embeddedSrc = readFileSync(
        resolve(ROOT, 'sdk/typescript/src/canonical-transport/embedded.ts'),
        'utf8'
      );
      // Copy proxy into isolated temp dir alongside a minimal real backend stub to prove
      // early listener buffering, unsubscribe before/after load, and full arg forwarding.
      writeFileSync(
        join(dir, 'embedded-proxy.ts'),
        embeddedSrc.replace(/^import type .*$/m, 'type Backend = any;')
      );
      writeFileSync(
        join(dir, 'embedded.js'),
        `
        const listeners = new Set();
        export const calls = [];
        export function getSharedManager(...args) {
          calls.push(args);
          return { args };
        }
        export function peekSharedManager() { return null; }
        export function onSharedManagerShutdown(fn) {
          listeners.add(fn);
          return () => listeners.delete(fn);
        }
        export function shutdownManager() {
          for (const fn of [...listeners]) fn('stopped-manager');
        }
        export const dlq = {};
        `
      );
      const proxy = await import(join(dir, 'embedded-proxy.ts'));
      const fired: string[] = [];
      const unsubKept = proxy.onSharedManagerShutdown((m: string) => fired.push(`kept:${m}`));
      const unsubEarly = proxy.onSharedManagerShutdown((m: string) => fired.push(`early:${m}`));
      const unsubLate = proxy.onSharedManagerShutdown((m: string) => fired.push(`late:${m}`));
      // Unsubscribe BEFORE backend loads
      unsubEarly();
      // Trigger lazy backend load with multiple args
      const mgr = proxy.getSharedManager(':memory:', { stallCheckMs: 1234 });
      expect(mgr).toEqual({ args: [':memory:', { stallCheckMs: 1234 }] });
      // Unsubscribe AFTER backend loads
      unsubLate();
      proxy.shutdownManager();
      expect(fired).toEqual(['kept:stopped-manager']);
      unsubKept();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('Packaging: sdk/typescript/package.json omits src from files and declares typesVersions for legacy', () => {
    const pkg = JSON.parse(readFileSync(resolve(ROOT, 'sdk/typescript/package.json'), 'utf8')) as {
      files: string[];
      typesVersions?: Record<string, Record<string, string[]>>;
    };
    expect(pkg.files).not.toContain('src');
    expect(pkg.typesVersions).toEqual({
      '*': {
        legacy: ['./dist/legacy.d.ts'],
      },
    });
  });

  test('Skeptic R2 #1 [SEVERE]: single-delivery worker fast path contains rejections without UnhandledPromiseRejection', async () => {
    const { Queue } = await import('../src/client/queue');
    const { Worker } = await import('../src/client/worker');
    const queueName = `repro-r2-single-${Date.now()}-${Math.random().toString(36).slice(2)}`;
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandled.push(reason);
    };
    process.on('unhandledRejection', onUnhandled);
    const queue = new Queue(queueName, { embedded: true });
    let worker: InstanceType<typeof Worker> | null = null;
    try {
      await queue.add('boom', { v: 1 });
      let sawActive = false;
      worker = new Worker(queueName, async () => 'ok', {
        embedded: true,
        concurrency: 1,
        autorun: false,
      });
      worker.on('active', () => {
        sawActive = true;
        throw new Error('single-delivery-active-boom');
      });
      worker.run();
      const deadline = Date.now() + 2_000;
      while (!sawActive && Date.now() < deadline) await Bun.sleep(10);
      await Bun.sleep(60);
      expect(sawActive).toBe(true);
      expect(unhandled).toEqual([]);
    } finally {
      if (worker) await worker.close(true);
      queue.close();
      process.off('unhandledRejection', onUnhandled);
    }
  });

  test('Skeptic R2 #6 [MINOR]: PublicJob hides internal context from spread and serializes updated returnvalue', async () => {
    const { createPublicJob } = await import('../src/client/jobConversion');
    const { createJob, jobId } = await import('../src/domain/types/job');
    const internal = createJob(jobId('pub-1'), 'q-pub', { data: { k: 1 } }, Date.now());
    const job = createPublicJob({
      job: internal,
      name: 'pub',
      updateProgress: async () => {},
      log: async () => {},
    });
    const spread = { ...job };
    expect(Object.getOwnPropertySymbols(spread)).toEqual([]);
    job.returnvalue = { answer: 42 };
    expect(job.toJSON().returnvalue).toEqual({ answer: 42 });
    expect(job.asJSON().returnvalue).toBe('{"answer":42}');
  });
});
