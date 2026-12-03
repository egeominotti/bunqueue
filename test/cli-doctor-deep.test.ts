import { Database } from 'bun:sqlite';
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { parseDoctorArgs, renderDoctorHelp } from '../src/cli/commands/doctorArgs';
import {
  checkHostRuntime,
  checkTcpBroker,
  type DoctorCheck,
} from '../src/cli/commands/doctorChecks';
import {
  checkPostgresStore,
  checkSqliteStore,
  evaluatePostgresVersionCheck,
  scrubPgError,
} from '../src/cli/commands/doctorStoreChecks';
import { createHttpServer, type HttpServer } from '../src/infrastructure/server/http';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';

const REPO_ROOT = join(import.meta.dir, '..');
const ENTRY = join(REPO_ROOT, 'src/main.ts');

let qm: QueueManager | null = null;
let tcp: TcpServer | null = null;
let http: HttpServer | null = null;
let tempDir: string | null = null;

afterEach(() => {
  tcp?.stop();
  tcp = null;
  http?.stop();
  http = null;
  qm?.shutdown();
  qm = null;
  if (tempDir) {
    rmSync(tempDir, { recursive: true, force: true });
    tempDir = null;
  }
});

async function runDoctorCli(args: string[]): Promise<{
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
        'BUNQUEUE_DATA_PATH',
        'DATA_PATH',
        'SQLITE_PATH',
        'BUNQUEUE_POSTGRES_URL',
        'DATABASE_URL',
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

describe('bunqueue doctor deep production checks', () => {
  test('renders dedicated help and rejects invalid flags with exit code 2', async () => {
    const help = await runDoctorCli(['doctor', '--help']);
    expect(help.exitCode).toBe(0);
    expect(help.stdout).toContain('Usage: bunqueue doctor');
    expect(help.stdout).toContain('--deep');
    expect(help.stdout).toContain('--sqlite');
    expect(help.stdout).toContain('--systemd');

    const bad = await runDoctorCli(['doctor', '--unknown-flag']);
    expect(bad.exitCode).toBe(2);
    expect(bad.stderr).toContain('Unknown option for doctor');

    const badPort = await runDoctorCli(['doctor', '--http-port', '99999', '--json']);
    expect(badPort.exitCode).toBe(2);
    expect((JSON.parse(badPort.stderr) as { ok: boolean }).ok).toBe(false);
  });

  test('parseDoctorArgs resolves --deep env fallbacks without mutating explicit flags', () => {
    const parsed = parseDoctorArgs(
      ['--deep', '--sqlite', '/custom/a.db'],
      { BUNQUEUE_DATA_PATH: '/env/b.db', BUNQUEUE_POSTGRES_URL: 'postgres://localhost/bq' },
      'darwin'
    );
    expect(parsed.deep).toBe(true);
    expect(parsed.tcp).toBe(true);
    expect(parsed.sqlitePath).toBe('/custom/a.db');
    expect(parsed.postgresUrl).toBe('postgres://localhost/bq');
    expect(parsed.systemd).toBe(false);
    expect(renderDoctorHelp()).toContain('version (>=17)');
    expect(renderDoctorHelp()).not.toContain('(>=16)');

    const pg16 = evaluatePostgresVersionCheck(160004, '16.4', '127.0.0.1:5432/bq', 4);
    expect(pg16.status).toBe('warn');
    expect(pg16.summary).toContain('older than supported 17+');

    const pg17 = evaluatePostgresVersionCheck(170000, '17.0', '127.0.0.1:5432/bq', 3);
    expect(pg17.status).toBe('pass');
    expect(pg17.summary).toBe('PostgreSQL 17.0 reachable (127.0.0.1:5432/bq)');

    const pg19 = evaluatePostgresVersionCheck(190000, '19.0', '127.0.0.1:5432/bq', 2);
    expect(pg19.status).toBe('pass');

    const pgMissing = evaluatePostgresVersionCheck(undefined, undefined, '127.0.0.1:5432/bq', 1);
    expect(pgMissing.status).toBe('warn');
  });

  test('probes live TCP broker with Auth+Hello+Ping and detects rejected tokens', async () => {
    const token = 'doctor-secret-token';
    qm = new QueueManager();
    tcp = createTcpServer(qm, { hostname: '127.0.0.1', port: 0, authTokens: [token] });
    const port = tcp.server.port;

    const ok = await checkTcpBroker({
      host: '127.0.0.1',
      port,
      token,
      json: false,
      help: false,
      version: false,
    });
    expect(ok.status).toBe('pass');
    expect(ok.summary).toContain('Auth + Ping OK');
    expect(ok.latencyMs).toBeGreaterThanOrEqual(0);

    const rejected = await checkTcpBroker({
      host: '127.0.0.1',
      port,
      token: 'wrong-token',
      json: false,
      help: false,
      version: false,
    });
    expect(rejected.status).toBe('fail');
    expect(rejected.id).toBe('tcp.auth');
  });

  test('audits SQLite WAL mode, non-WAL warning, corrupt files, and missing paths read-only', () => {
    tempDir = mkdtempSync(join(tmpdir(), 'bq-doc-sqlite-'));
    const missing = checkSqliteStore(join(tempDir, 'nope.db'));
    expect(missing).toHaveLength(1);
    expect(missing[0].status).toBe('fail');

    const walDbPath = join(tempDir, 'wal.db');
    const db1 = new Database(walDbPath, { create: true });
    db1.exec(
      'PRAGMA journal_mode=WAL; CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);'
    );
    db1.close();
    const walChecks = checkSqliteStore(walDbPath);
    expect(walChecks.find((c) => c.id === 'sqlite.journal_mode')?.status).toBe('pass');
    expect(walChecks.find((c) => c.id === 'sqlite.integrity')?.status).toBe('pass');
    expect(walChecks.find((c) => c.id === 'sqlite.access')?.status).toBe('pass');

    const rollbackDbPath = join(tempDir, 'delete.db');
    const db2 = new Database(rollbackDbPath, { create: true });
    db2.exec('PRAGMA journal_mode=DELETE; CREATE TABLE t (id INTEGER PRIMARY KEY);');
    db2.close();
    const rollbackChecks = checkSqliteStore(rollbackDbPath);
    expect(rollbackChecks.find((c) => c.id === 'sqlite.journal_mode')?.status).toBe('warn');

    const corruptPath = join(tempDir, 'corrupt.db');
    writeFileSync(corruptPath, 'not a valid sqlite database payload at all');
    const corruptChecks = checkSqliteStore(corruptPath);
    expect(corruptChecks.some((c) => c.status === 'fail')).toBe(true);
  });

  test('runs end-to-end CLI doctor --tcp --sqlite --http-port against live TCP+HTTP+SQLite broker', async () => {
    tempDir = mkdtempSync(join(tmpdir(), 'bq-doc-e2e-'));
    const dbPath = join(tempDir, 'broker.db');
    const token = 'e2e-doctor-token';
    qm = new QueueManager({ dataPath: dbPath });
    tcp = createTcpServer(qm, { hostname: '127.0.0.1', port: 0, authTokens: [token] });
    http = createHttpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const tcpPort = tcp.server.port;
    const httpPort = Number(new URL(http.server.url).port);

    const res = await runDoctorCli([
      'doctor',
      '--host',
      '127.0.0.1',
      '--port',
      String(tcpPort),
      '--token',
      token,
      '--http-port',
      String(httpPort),
      '--tcp',
      '--sqlite',
      dbPath,
      '--json',
    ]);
    const parsed = JSON.parse(res.stdout) as {
      ok: boolean;
      reachable: boolean;
      checks: DoctorCheck[];
    };
    expect(parsed.reachable).toBe(true);
    expect(parsed.checks.find((c) => c.id === 'tcp.ping')?.status).toBe('pass');
    expect(parsed.checks.find((c) => c.id === 'sqlite.journal_mode')?.status).toBe('pass');
    expect(parsed.checks.find((c) => c.id === 'sqlite.integrity')?.status).toBe('pass');

    // Text mode renders the Deep Checks section clearly
    const textRes = await runDoctorCli([
      'doctor',
      '--host',
      '127.0.0.1',
      '--port',
      String(tcpPort),
      '--token',
      token,
      '--http-port',
      String(httpPort),
      '--tcp',
      '--sqlite',
      dbPath,
    ]);
    expect(textRes.stdout).toContain('Deep Checks');
    expect(textRes.stdout).toContain('Auth + Ping OK');
    expect(textRes.stdout).toContain('SQLite journal_mode=wal');

    // Never leaks Postgres passwords in failure summary or detail
    const pgChecks = await checkPostgresStore('postgres://admin:supersecretpw@127.0.0.1:1/bqdb');
    expect(pgChecks[0].status).toBe('fail');
    expect(pgChecks[0].summary).not.toContain('supersecretpw');
    expect(pgChecks[0].detail ?? '').not.toContain('supersecretpw');
    expect(pgChecks[0].summary).toContain('127.0.0.1:1/bqdb');
    expect(
      scrubPgError(
        'failed connecting to postgresql://alice:s3cr3tPass@db.internal:5432/prod (pw=s3cr3tPass)',
        'postgresql://alice:s3cr3tPass@db.internal:5432/prod'
      )
    ).not.toContain('s3cr3tPass');

    // Host runtime returns Bun version check cleanly
    const hostChecks = checkHostRuntime(false);
    expect(hostChecks.find((c) => c.id === 'runtime.bun')?.status).toBe('pass');
  });

  test('fails promptly on immediate-close and silent TCP peers without hanging or exiting 0', async () => {
    const dropServer = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        open(socket) {
          socket.end();
        },
        data() {},
      },
    });
    const silentServer = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        data() {},
      },
    });
    try {
      const dropRes = await checkTcpBroker(
        {
          host: '127.0.0.1',
          port: dropServer.port,
          json: false,
          help: false,
          version: false,
        },
        1500
      );
      expect(dropRes.status).toBe('fail');
      expect(dropRes.id).toBe('tcp.connect');

      const cliDrop = await runDoctorCli([
        'doctor',
        '--host',
        '127.0.0.1',
        '--port',
        String(dropServer.port),
        '--http-port',
        '1',
        '--tcp',
        '--json',
      ]);
      expect(cliDrop.exitCode).toBe(1);
      const parsedDrop = JSON.parse(cliDrop.stdout) as { ok: boolean; checks: DoctorCheck[] };
      expect(parsedDrop.ok).toBe(false);
      expect(parsedDrop.checks.find((c) => c.category === 'tcp')?.status).toBe('fail');

      const started = performance.now();
      const silentRes = await checkTcpBroker(
        {
          host: '127.0.0.1',
          port: silentServer.port,
          json: false,
          help: false,
          version: false,
        },
        300
      );
      expect(silentRes.status).toBe('fail');
      expect(silentRes.detail).toMatch(/timeout|timed out/i);
      expect(performance.now() - started).toBeLessThan(2000);
    } finally {
      dropServer.stop(true);
      silentServer.stop(true);
    }
  });
});
