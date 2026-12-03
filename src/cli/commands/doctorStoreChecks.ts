/** Read-only SQLite and bounded PostgreSQL production checks for `bunqueue doctor`. */

import { SQL } from 'bun';
import { Database } from 'bun:sqlite';
import { accessSync, constants, existsSync, statfsSync, statSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import type { DoctorCheck } from './doctorChecks';

const WAL_WARN_BYTES = 512 * 1024 * 1024;
const DISK_WARN_BYTES = 256 * 1024 * 1024;
const DISK_FAIL_BYTES = 32 * 1024 * 1024;

function errMsg(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

function fmtBytes(bytes: number): string {
  if (bytes >= 1024 ** 3) return `${(bytes / 1024 ** 3).toFixed(2)}GB`;
  if (bytes >= 1024 ** 2) return `${(bytes / 1024 ** 2).toFixed(1)}MB`;
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)}KB`;
  return `${bytes}B`;
}

function sanitizePgTarget(rawUrl: string): string {
  try {
    const parsed = new URL(rawUrl);
    const db = parsed.pathname.replace(/^\//, '') || '(default)';
    return `${parsed.hostname}:${parsed.port || '5432'}/${db}`;
  } catch {
    return '(postgres)';
  }
}

export function scrubPgError(message: string, rawUrl?: string): string {
  let out = message.replace(/(postgres(?:ql)?:\/\/[^:\s/]+:)[^@\s/]+@/gi, '$1[REDACTED]@');
  if (rawUrl) {
    try {
      const pw = new URL(rawUrl).password;
      if (pw && pw.length >= 3) {
        out = out.replaceAll(pw, '[REDACTED]').replaceAll(decodeURIComponent(pw), '[REDACTED]');
      }
    } catch {
      // Malformed URL — regex scrubbing above still applies.
    }
  }
  return out;
}

/** Read-only SQLite production audit: accessibility, WAL mode, quick_check, WAL size, disk free. */
export function checkSqliteStore(rawPath: string): DoctorCheck[] {
  const fullPath = resolve(rawPath);
  const checks: DoctorCheck[] = [];
  if (!existsSync(fullPath)) {
    return [
      {
        id: 'sqlite.file',
        category: 'sqlite',
        status: 'fail',
        summary: `SQLite file not found: ${fullPath}`,
      },
    ];
  }
  let st: ReturnType<typeof statSync>;
  try {
    st = statSync(fullPath);
  } catch (err) {
    return [
      {
        id: 'sqlite.file',
        category: 'sqlite',
        status: 'fail',
        summary: `Cannot stat SQLite file: ${fullPath}`,
        detail: errMsg(err),
      },
    ];
  }
  if (!st.isFile()) {
    return [
      {
        id: 'sqlite.file',
        category: 'sqlite',
        status: 'fail',
        summary: `SQLite path is not a regular file: ${fullPath}`,
      },
    ];
  }
  try {
    accessSync(fullPath, constants.R_OK | constants.W_OK);
    checks.push({
      id: 'sqlite.access',
      category: 'sqlite',
      status: 'pass',
      summary: `SQLite readable & writable (${fmtBytes(st.size)})`,
      detail: fullPath,
    });
  } catch (err) {
    checks.push({
      id: 'sqlite.access',
      category: 'sqlite',
      status: 'fail',
      summary: `SQLite lacks read/write permission: ${fullPath}`,
      detail: errMsg(err),
    });
  }

  const walPath = `${fullPath}-wal`;
  if (existsSync(walPath)) {
    try {
      const walBytes = statSync(walPath).size;
      checks.push({
        id: 'sqlite.wal_size',
        category: 'sqlite',
        status: walBytes > WAL_WARN_BYTES ? 'warn' : 'pass',
        summary:
          walBytes > WAL_WARN_BYTES
            ? `SQLite WAL is large (${fmtBytes(walBytes)} > 512MB, checkpoint may be blocked)`
            : `SQLite WAL size healthy (${fmtBytes(walBytes)})`,
      });
    } catch (err) {
      checks.push({
        id: 'sqlite.wal_size',
        category: 'sqlite',
        status: 'warn',
        summary: `Cannot stat SQLite WAL file`,
        detail: errMsg(err),
      });
    }
  }

  let db: Database | null = null;
  try {
    db = new Database(fullPath, { readonly: true });
    db.exec('PRAGMA busy_timeout = 5000');
    const jm = db.query('PRAGMA journal_mode').get() as { journal_mode?: string } | null;
    const mode = String(jm?.journal_mode ?? 'unknown').toLowerCase();
    checks.push({
      id: 'sqlite.journal_mode',
      category: 'sqlite',
      status: mode === 'wal' ? 'pass' : 'warn',
      summary:
        mode === 'wal'
          ? 'SQLite journal_mode=wal'
          : `SQLite journal_mode=${mode} (WAL recommended for production)`,
    });
    const qc = db.query('PRAGMA quick_check').get() as Record<string, unknown> | null;
    const qcVal = qc ? String(Object.values(qc)[0] ?? '') : '';
    checks.push({
      id: 'sqlite.integrity',
      category: 'sqlite',
      status: qcVal.toLowerCase() === 'ok' ? 'pass' : 'fail',
      summary:
        qcVal.toLowerCase() === 'ok'
          ? 'SQLite PRAGMA quick_check passed'
          : `SQLite quick_check failed: ${qcVal || 'unknown'}`,
    });
  } catch (err) {
    checks.push({
      id: 'sqlite.open',
      category: 'sqlite',
      status: 'fail',
      summary: 'SQLite inspection failed',
      detail: errMsg(err),
    });
  } finally {
    db?.close(true);
  }

  try {
    const fs = statfsSync(dirname(fullPath));
    const freeBytes = Number(fs.bavail) * Number(fs.bsize);
    const status =
      freeBytes < DISK_FAIL_BYTES ? 'fail' : freeBytes < DISK_WARN_BYTES ? 'warn' : 'pass';
    checks.push({
      id: 'sqlite.disk',
      category: 'sqlite',
      status,
      summary: `Disk headroom on SQLite volume: ${fmtBytes(freeBytes)} free`,
    });
  } catch {
    // statfs unavailable on some virtual filesystems.
  }
  return checks;
}

/** Evaluate PostgreSQL major version against the supported minimum (>=17). */
export function evaluatePostgresVersionCheck(
  verNum: number | null | undefined,
  verText: string | null | undefined,
  target: string,
  latencyMs: number
): DoctorCheck {
  const major = Math.floor((verNum ?? 0) / 10000);
  const label = verText ?? major;
  return {
    id: 'postgres.connect',
    category: 'postgres',
    status: major >= 17 ? 'pass' : 'warn',
    summary:
      major >= 17
        ? `PostgreSQL ${label} reachable (${target})`
        : `PostgreSQL ${label} is older than supported 17+ (${target})`,
    latencyMs,
  };
}

/** Bounded PostgreSQL connectivity, server version (>=17), and bunqueue schema check. */
export async function checkPostgresStore(url: string): Promise<DoctorCheck[]> {
  const target = sanitizePgTarget(url);
  const started = performance.now();
  let sql: SQL | null = null;
  try {
    sql = new SQL(url, { max: 1, connectionTimeout: 5, idleTimeout: 5 });
    const [info] = await sql<
      Array<{
        ver_num: number;
        ver_text: string;
        has_jobs: boolean;
        has_wf: boolean;
        has_replay_idx: boolean;
      }>
    >`
      SELECT
        current_setting('server_version_num')::int AS ver_num,
        current_setting('server_version') AS ver_text,
        to_regclass('bunqueue_jobs') IS NOT NULL AS has_jobs,
        to_regclass('bunqueue_workflow_executions') IS NOT NULL AS has_wf,
        to_regclass('bunqueue_event_commits_replay_idx') IS NOT NULL AS has_replay_idx
    `;
    const latencyMs = Math.round(performance.now() - started);
    const checks: DoctorCheck[] = [
      evaluatePostgresVersionCheck(info?.ver_num, info?.ver_text, target, latencyMs),
    ];
    const parts: string[] = [];
    if (info?.has_jobs) parts.push('bunqueue_jobs');
    if (info?.has_wf) parts.push('bunqueue_workflow_executions');
    if (info?.has_replay_idx) parts.push('event_commits_replay_idx');
    checks.push({
      id: 'postgres.schema',
      category: 'postgres',
      status: parts.length > 0 ? 'pass' : 'warn',
      summary:
        parts.length > 0
          ? `PostgreSQL schema present: ${parts.join(', ')}`
          : 'PostgreSQL reachable but no bunqueue tables found yet',
    });
    return checks;
  } catch (err) {
    return [
      {
        id: 'postgres.connect',
        category: 'postgres',
        status: 'fail',
        summary: `PostgreSQL connection failed (${target})`,
        detail: scrubPgError(errMsg(err), url),
        latencyMs: Math.round(performance.now() - started),
      },
    ];
  } finally {
    if (sql) await sql.close({ timeout: 5 }).catch(() => undefined);
  }
}
