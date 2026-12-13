#!/usr/bin/env bun
/** Run every TCP functional test against a fresh server and SQLite database. */

import { spawn, type Subprocess } from 'bun';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  createSignalShutdown,
  orderFilesByPriority,
  parseConcurrency,
  parsePositiveInt,
  runTimedProcess,
  runWorkerPool,
  safeBaseEnv,
  stopProcess,
} from '../shared/runner-utils';
import { parseTestSummary } from '../shared/test-summary';

const SCRIPTS_DIR = import.meta.dir;
const PROJECT_ROOT = `${SCRIPTS_DIR}/../..`;
const FILE_TIMEOUT_MS = parsePositiveInt(Bun.env.BUNQUEUE_TEST_FILE_TIMEOUT_MS, 180_000);
const SERVER_START_ATTEMPTS = 3;
const SLOW_TCP_FILES = [
  'test-flow-advanced.ts',
  'test-queue-group-advanced.ts',
  'test-cron-advanced.ts',
  'test-sandboxed-worker-advanced.ts',
  'test-worker-scaling.ts',
  'test-websocket.ts',
];

interface ServerHandle {
  process: Subprocess;
  stderr: Promise<string>;
  tempDir: string;
  tcpPort: number;
  httpPort: number;
  stopPromise?: Promise<void>;
}

interface TestResult {
  name: string;
  success: boolean;
  output: string;
  passed: number;
  failed: number;
  timedOut: boolean;
  durationMs: number;
}

const activeServers = new Set<ServerHandle>();
const activeTests = new Set<Subprocess>();
const reservedPorts = new Set<number>();

const shutdown = createSignalShutdown(async () => {
  await Promise.all([...activeTests].map((proc) => stopProcess(proc)));
  activeTests.clear();
  await Promise.all([...activeServers].map((server) => stopServer(server)));
});

export { parseConcurrency };

function reserveFreePort(): number {
  for (let attempt = 0; attempt < 32; attempt++) {
    const listener = Bun.listen({ hostname: '127.0.0.1', port: 0, socket: { data() {} } });
    const port = listener.port;
    listener.stop(true);
    if (!reservedPorts.has(port)) {
      reservedPorts.add(port);
      return port;
    }
  }
  throw new Error('unable to reserve a distinct ephemeral port');
}

async function waitForServer(
  httpPort: number,
  proc: Subprocess,
  maxWaitMs = 15_000
): Promise<void> {
  let exitedCode: number | null = null;
  void proc.exited.then((code) => {
    exitedCode = code;
  });
  const startedAt = Date.now();
  while (Date.now() - startedAt < maxWaitMs) {
    if (exitedCode !== null)
      throw new Error(
        `server exited early with code ${exitedCode} before listening on ${httpPort}`
      );
    try {
      const response = await fetch(`http://127.0.0.1:${httpPort}/health`);
      if (response.ok) return;
    } catch {
      // Server has not bound the port yet.
    }
    await Bun.sleep(50);
  }
  throw new Error(`server failed to start on HTTP port ${httpPort}`);
}

async function stopServer(server: ServerHandle | null): Promise<void> {
  if (!server) return;
  server.stopPromise ??= (async () => {
    activeServers.delete(server);
    await stopProcess(server.process);
    reservedPorts.delete(server.tcpPort);
    reservedPorts.delete(server.httpPort);
    await rm(server.tempDir, { recursive: true, force: true });
  })();
  await server.stopPromise;
}

async function startServerOnce(testFile: string): Promise<ServerHandle> {
  const tempDir = await mkdtemp(join(tmpdir(), 'bunqueue-tcp-'));
  const tcpPort = reserveFreePort();
  let httpPort: number;
  try {
    httpPort = reserveFreePort();
  } catch (error) {
    reservedPorts.delete(tcpPort);
    await rm(tempDir, { recursive: true, force: true });
    throw error;
  }

  const env = {
    ...safeBaseEnv(),
    BUNQUEUE_DATA_PATH: join(tempDir, 'queue.db'),
    HOST: '127.0.0.1',
    HTTP_PORT: String(httpPort),
    LOG_LEVEL: 'error',
    NODE_ENV: 'test',
    TCP_PORT: String(tcpPort),
    ...(testFile === 'test-authentication.ts' && {
      AUTH_TOKENS: 'valid-token-1,valid-token-2',
      TEST_TOKEN: 'valid-token-1',
    }),
  };
  let proc: Subprocess<'ignore', 'ignore', 'pipe'>;
  try {
    proc = spawn([process.execPath, 'run', 'src/main.ts'], {
      cwd: PROJECT_ROOT,
      stdout: 'ignore',
      stderr: 'pipe',
      env,
    });
  } catch (error) {
    reservedPorts.delete(tcpPort);
    reservedPorts.delete(httpPort);
    await rm(tempDir, { recursive: true, force: true });
    throw error;
  }
  const stderr = new Response(proc.stderr).text().catch(() => '');
  const handle: ServerHandle = { process: proc, stderr, tempDir, tcpPort, httpPort };
  activeServers.add(handle);

  try {
    await waitForServer(httpPort, proc);
    return handle;
  } catch (error) {
    await stopServer(handle);
    const serverStderr = (await stderr).trim();
    throw new Error(
      serverStderr ? `${String(error)}\nSERVER STDERR:\n${serverStderr}` : String(error)
    );
  }
}

async function startServer(testFile: string): Promise<ServerHandle> {
  let lastError: unknown;
  for (let attempt = 1; attempt <= SERVER_START_ATTEMPTS; attempt++) {
    if (shutdown.isStopping()) throw new Error('runner stopping');
    try {
      return await startServerOnce(testFile);
    } catch (error) {
      lastError = error;
      if (attempt < SERVER_START_ATTEMPTS) await Bun.sleep(100);
    }
  }
  throw lastError;
}

async function runTest(testFile: string, server: ServerHandle): Promise<TestResult> {
  const startedAt = performance.now();
  const name = testFile.replace('.ts', '').replace('test-', '');
  const env = {
    ...safeBaseEnv(),
    BUNQUEUE_EMBEDDED: '',
    HTTP_PORT: String(server.httpPort),
    NODE_ENV: 'test',
    TCP_PORT: String(server.tcpPort),
    ...(testFile === 'test-authentication.ts' && { TEST_TOKEN: 'valid-token-1' }),
  };
  const { stdout, stderr, exitCode, timedOut } = await runTimedProcess(
    [process.execPath, 'run', testFile],
    { cwd: SCRIPTS_DIR, env, timeoutMs: FILE_TIMEOUT_MS, active: activeTests }
  );
  const output = stdout + (stderr ? `\nSTDERR:\n${stderr}` : '');
  const success = exitCode === 0 && !timedOut;
  const summary = parseTestSummary(output, success ? 0 : 1);
  return {
    name,
    success,
    output,
    passed: summary.passed,
    failed: success ? summary.failed : Math.max(1, summary.failed),
    timedOut,
    durationMs: performance.now() - startedAt,
  };
}

function printResult(testFile: string, result: TestResult, serverStderr = ''): void {
  const block: string[] = [];
  const lines = result.output.split('\n');
  const summaryStart = lines.findIndex((line) => line.includes('=== Summary ==='));
  if (result.success && summaryStart >= 0) block.push(lines.slice(summaryStart).join('\n'));
  if (!result.success) {
    block.push(result.output.trim() || '(no test output)');
    if (serverStderr.trim()) block.push(`SERVER STDERR:\n${serverStderr.trim()}`);
    if (result.timedOut) block.push(`Timed out after ${FILE_TIMEOUT_MS}ms`);
  }
  block.push(
    `TEST_FILE_RESULT ${JSON.stringify({ file: testFile, passed: result.passed, failed: result.failed, durationMs: Math.round(result.durationMs) })}`
  );
  block.push(`\n${result.success ? 'PASSED' : 'FAILED'}: ${testFile}`);
  block.push('-'.repeat(60));
  console.log(block.join('\n'));
}

async function runSingleFile(testFile: string): Promise<TestResult> {
  let server: ServerHandle | null = null;
  let serverStderr = '';
  let result: TestResult;
  try {
    server = await startServer(testFile);
    result = await runTest(testFile, server);
  } catch (error) {
    result = {
      name: testFile.replace('.ts', '').replace('test-', ''),
      success: false,
      output: String(error),
      passed: 0,
      failed: 1,
      timedOut: false,
      durationMs: 0,
    };
  } finally {
    if (server) {
      await stopServer(server);
      serverStderr = await server.stderr;
    }
  }
  printResult(testFile, result, serverStderr);
  return result;
}

async function main(): Promise<void> {
  const concurrency = parseConcurrency(Bun.env.BUNQUEUE_TCP_CONCURRENCY);
  console.log(
    `bunqueue TCP functional tests (fresh server + SQLite per file, concurrency=${concurrency})\n`
  );
  const testFiles = orderFilesByPriority(
    (await readdir(SCRIPTS_DIR)).filter((file) => file.startsWith('test-') && file.endsWith('.ts')),
    SLOW_TCP_FILES
  );
  console.log(`Found ${testFiles.length} test files.\n`);

  const completed = await runWorkerPool(
    testFiles,
    concurrency,
    () => shutdown.isStopping(),
    runSingleFile
  );
  if (shutdown.signalExitCode() !== null) return;
  const failed = completed.filter((result) => !result.success);
  const passedAssertions = completed.reduce((sum, result) => sum + result.passed, 0);
  const failedAssertions = completed.reduce((sum, result) => sum + result.failed, 0);
  console.log('\nTCP FINAL SUMMARY');
  console.log(`Suites: ${completed.length - failed.length}/${completed.length} passed`);
  console.log(`Assertions: ${passedAssertions}/${passedAssertions + failedAssertions} passed`);
  if (failed.length > 0) {
    console.log(`Failed suites: ${failed.map((result) => result.name).join(', ')}`);
  }
  await shutdown.finish(failed.length > 0 ? 1 : 0);
}

if (import.meta.main) {
  shutdown.install();
  main().catch((error) => {
    console.error(error);
    void shutdown.finish(1);
  });
}
