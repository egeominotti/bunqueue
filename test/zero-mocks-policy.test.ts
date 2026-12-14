/**
 * Fail-closed zero-mock policy guard across the entire repository.
 *
 * Enforces docs/testing.md#zero-mock-testing-policy on every unit, sandbox, and CI run:
 * - Zero third-party mocking libraries across TS, Python, Go, and Rust.
 * - Zero `bun:test` `mock()` imports/calls outside the exact allowlisted OS-crash / bundle-redirect harnesses.
 * - Zero fake/stub bunqueue component helpers, prototype-mocking hacks, or scripted fake TCP brokers.
 * - Zero production test-only mock hooks (`mockTcpScopeIds`, `settle_ack_with_flusher`).
 */

import { describe, expect, test } from 'bun:test';
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import { join, relative, resolve } from 'node:path';

const ROOT = resolve(import.meta.dir, '..');
const SCAN_ROOTS = ['src', 'test', 'sdk', 'scripts', 'bench', 'examples'] as const;
const CODE_EXTENSIONS = new Set(['.ts', '.tsx', '.js', '.mjs', '.cjs', '.py', '.go', '.rs']);
const SKIP_DIRS = new Set([
  '.git',
  '.venv',
  '__pycache__',
  'artifacts',
  'build',
  'coverage',
  'dist',
  'node_modules',
  'target',
  'venv',
]);

// Exact allowlist for the ONLY 2 non-mock OS/module-redirect harnesses in the repo.
const ALLOWED_MOCK_MODULE = new Set([
  'scripts/client-parity/preload.ts',
  'test/repro-s3-restore-interruption.test.ts',
]);

// Exact allowlist for the ONLY pass-through clock-advancer spyOn on a real QueueManager.
const ALLOWED_PASSTHROUGH_SPYON = new Set(['test/support/race-conditions-clock.ts']);

const SELF_PATH = 'test/zero-mocks-policy.test.ts';

interface Rule {
  readonly id: string;
  readonly pattern: RegExp;
  readonly description: string;
  readonly allowPaths?: ReadonlySet<string>;
  readonly scopePrefix?: readonly string[];
}

const RULES: readonly Rule[] = [
  {
    id: 'third-party-mock-lib',
    pattern:
      /\b(?:jest\.(?:fn|mock|spyOn)|vi\.(?:fn|mock|spyOn)|sinon\.(?:stub|mock|spy|fake)|from\s+['"](?:sinon|nock|msw)['"]|import\s+unittest\.mock|from\s+unittest(?:\.mock)?\s+import\s+(?:mock|Mock|MagicMock|AsyncMock|PropertyMock|patch|create_autospec)\b|\b(?:MagicMock|AsyncMock|PropertyMock|create_autospec)\s*\(|\bgomock\b|\bmockall\b)/,
    description: 'Third-party mocking library usage is forbidden',
  },
  {
    id: 'bun-test-mock-import',
    pattern: /import\s*\{[^}]*\bmock\b[^}]*\}\s*from\s*['"]bun:test['"]/,
    description: 'Importing mock() from bun:test is forbidden (use plain arrays/counters)',
    allowPaths: ALLOWED_MOCK_MODULE,
  },
  {
    id: 'bun-test-mock-call',
    pattern: /\bmock\s*\(/,
    description: 'Calling bun:test mock() is forbidden',
    scopePrefix: ['src/', 'test/', 'sdk/typescript/', 'scripts/', 'bench/', 'examples/'],
  },
  {
    id: 'mock-module',
    pattern: /\bmock\.module\s*\(/,
    description: 'mock.module() is forbidden outside allowlisted OS/parity harnesses',
    allowPaths: ALLOWED_MOCK_MODULE,
  },
  {
    id: 'python-pytest-monkeypatch',
    pattern: /\bmonkeypatch\b/,
    description: 'pytest monkeypatch is forbidden in Python SDK tests',
    scopePrefix: ['sdk/python/'],
  },
  {
    id: 'production-test-seams',
    pattern: /\b(?:mockTcpScopeIds|settle_ack_with_flusher)\b/,
    description: 'Production test-only mock seams are forbidden',
  },
  {
    id: 'banned-fake-broker-or-component-helpers',
    pattern:
      /\b(?:FakeWorkerBroker|createMockS3Client|createMockTcp|createMockCtx|createSimpleCtx|createMockShard|createMockWs|createMockTx|createMockContext|startFakeBroker|startMockBroker|startScriptedBroker|startMockServer|startMockGarbageServer|startFrameServer|SlowLeaseBroker|ImmediateCloseTcpClient|spawn_mock_server|spawn_ack_server|read_mock_frame|write_mock_frame|ScriptedConnection|scriptedConn|scriptedConnection|scriptedConnectionWithBodies|scriptedTransport|worker_fakes|SandboxedProbe|mockBatchManager|mockConn|mockConnection|mockServer|stubWorker|StubWorker|StubJob|FakeQueue|FakeQ|FakeSock|FailSock|BlockingFailSock|HighFdSock|FakePoller|FakeDialSock|fakeEvents|fakeFailingQueue|MemoryS3|ModelS3|MockWebSocket|WrongOrderQueueManager|rpcServer|tls_echo_server|fakeBroker|writeFakeFrame|nodeExecutionDeps|fakeDb)\b/,
    description: 'Banned fake broker or mocked component helper symbol',
  },
  {
    id: 'prototype-object-create-mock',
    pattern:
      /\bObject\.create\s*\(\s*(?:PostgresQueueManager|PostgresEventStream|CloudAgent|QueueManager|SqliteStorage|WorkflowStore|storage\b)/,
    description: 'Object.create() prototype mocking of bunqueue classes is forbidden',
  },
  {
    id: 'inline-transport-or-method-monkeypatch',
    pattern:
      /(?:\b(?:S3BackupManager|WorkflowStore|SqliteStorage)\.prototype\.(?:validate|restore|update|loadCronJobs)\s*=|\bsetTcp\s*\(\s*\{|\bproducer\.call\s*=|\.connection\.call\s*=|\bpool\.send\s*=|\bwm\.trigger\s*=|\bmanager\.getStorageStatus\s*=|\bstatements\.set\s*\(|\b(?:store|storage|manager)\.(?:releaseClientJobs|insertJob|insertJobsBatch|commitFlowLink)\s*=|\bsocket!\.write\s*=|cmd:\s*['"]Hold['"])/,
    description: 'Inline transport/storage/prototype method monkey-patching is forbidden',
    scopePrefix: ['test/', 'sdk/', 'scripts/', 'bench/', 'examples/'],
  },
  {
    id: 'throwing-method-stub-override',
    pattern:
      /\b(?:loadJobProjections|loadQueueReadModel|acquireWrite)\s*=\s*(?:async\s*)?\([^)]*\)\s*=>\s*\{[^}]{0,260}throw\s+new\s+Error/,
    description: 'Replacing store/lock methods with throwing stubs is forbidden',
    scopePrefix: ['test/', 'sdk/', 'scripts/', 'bench/', 'examples/'],
  },
  {
    id: 'spyon-bunqueue-component-stub',
    pattern:
      /\bspyOn\s*\(\s*(?:QueueManager|PostgresQueueManager|PostgresEventStream|TcpClient|TcpConnectionPool|Connection|Queue|Worker|SandboxedWorker|Job|SqliteStorage|PostgresStorage|WorkflowStore|S3BackupManager|WriteBuffer|BatchInsertManager|CloudAgent|manager|qm|queue|worker|client|storage|store|tcp|pool|connection|s3Client)(?:\.prototype)?\b[^;\n]{0,160}\.(?:mockImplementation|mockReturnValue|mockResolvedValue|mockRejectedValue)\s*\(/,
    description: 'Stubbing bunqueue components via spyOn().mock*() is forbidden',
    allowPaths: ALLOWED_PASSTHROUGH_SPYON,
    scopePrefix: ['test/', 'sdk/', 'scripts/', 'bench/', 'examples/'],
  },
];

function collectCodeFiles(dir: string, out: string[]): void {
  let entries: string[];
  try {
    entries = readdirSync(dir);
  } catch {
    return;
  }
  for (const name of entries) {
    if (SKIP_DIRS.has(name)) continue;
    const full = join(dir, name);
    let stat;
    try {
      stat = statSync(full);
    } catch {
      continue;
    }
    if (stat.isDirectory()) {
      collectCodeFiles(full, out);
      continue;
    }
    if (!stat.isFile()) continue;
    const dot = name.lastIndexOf('.');
    if (dot === -1 || !CODE_EXTENSIONS.has(name.slice(dot))) continue;
    const rel = relative(ROOT, full).replace(/\\/g, '/');
    if (rel === SELF_PATH) continue;
    out.push(rel);
  }
}

function lineNumberAt(content: string, index: number): number {
  let line = 1;
  for (let i = 0; i < index; i++) {
    if (content.charCodeAt(i) === 10) line++;
  }
  return line;
}

describe('Zero-mock testing policy (fail-closed repository guard)', () => {
  const files: string[] = [];
  for (const root of SCAN_ROOTS) {
    collectCodeFiles(join(ROOT, root), files);
  }
  files.sort();

  test('scans all source, test, script, and polyglot SDK trees', () => {
    expect(files.length).toBeGreaterThan(500);
    expect(files.some((f) => f.startsWith('src/'))).toBe(true);
    expect(files.some((f) => f.startsWith('test/'))).toBe(true);
    expect(files.some((f) => f.startsWith('scripts/'))).toBe(true);
    expect(files.some((f) => f.startsWith('sdk/typescript/'))).toBe(true);
    // Core Docker image (Dockerfile.test) copies only manifest files from non-JS SDKs;
    // full checkouts, CI, and Proxmox VM check all 4 polyglot SDK source trees.
    for (const [sdkDir, marker] of [
      ['sdk/python', 'sdk/python/tests'],
      ['sdk/go', 'sdk/go/client.go'],
      ['sdk/rust', 'sdk/rust/src'],
    ] as const) {
      if (existsSync(join(ROOT, marker))) {
        expect(files.some((f) => f.startsWith(`${sdkDir}/`))).toBe(true);
      }
    }
  });

  test('every allowlisted mock.module harness exists and still justifies its entry', () => {
    for (const rel of ALLOWED_MOCK_MODULE) {
      const text = readFileSync(join(ROOT, rel), 'utf8');
      expect(text).toContain('mock.module(');
    }
    for (const rel of ALLOWED_PASSTHROUGH_SPYON) {
      const text = readFileSync(join(ROOT, rel), 'utf8');
      expect(text).toContain('spyOn(');
      expect(text).toContain('setSystemTime');
    }
  });

  test('retired mock support modules stay deleted', () => {
    const retired = [
      'test/support/fake-worker-broker.ts',
      'test/support/job-proxy-doubles.ts',
      'test/sandboxed-timers-support.ts',
      'sdk/python/tests/worker_fakes.py',
    ];
    for (const rel of retired) {
      expect(files.includes(rel)).toBe(false);
    }
  });

  test('zero banned mocking libraries, fake brokers, or component stubs exist anywhere', () => {
    const violations: string[] = [];

    for (const rel of files) {
      const content = readFileSync(join(ROOT, rel), 'utf8');
      for (const rule of RULES) {
        if (rule.allowPaths?.has(rel)) continue;
        if (rule.scopePrefix && !rule.scopePrefix.some((prefix) => rel.startsWith(prefix))) {
          continue;
        }
        const match = rule.pattern.exec(content);
        if (match) {
          const line = lineNumberAt(content, match.index);
          violations.push(`${rel}:${line} [${rule.id}] ${rule.description} -> ${match[0].trim()}`);
        }
      }
    }

    expect(violations).toEqual([]);
  });
});
