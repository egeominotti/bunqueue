/** Deep production diagnostic probes for `bunqueue doctor --deep` (TCP, host runtime, systemd). */

import { accessSync, constants, existsSync, statSync } from 'node:fs';
import type { GlobalOptions } from '../globalOptions';
import { openTopSocket, sendTopFrame, type TopSocketHandle } from '../top/socket';
import type { DoctorCliOptions } from './doctorArgs';
import { checkPostgresStore, checkSqliteStore } from './doctorStoreChecks';

export interface DoctorCheck {
  readonly id: string;
  readonly category: 'tcp' | 'sqlite' | 'postgres' | 'runtime' | 'systemd';
  readonly status: 'pass' | 'warn' | 'fail';
  readonly summary: string;
  readonly detail?: string;
  readonly latencyMs?: number;
}

const TCP_TIMEOUT_MS = 5000;
const MIN_FD_LIMIT = 1024;

function errMsg(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

function failSocket(handle: TopSocketHandle, reason: Error): void {
  handle.closed = true;
  const reject = handle.reject;
  handle.resolve = null;
  handle.reject = null;
  reject?.(reason);
  try {
    handle.close();
  } catch {
    // Socket already closed.
  }
}

/** Verify TCP/TLS handshake, optional Auth, Hello protocol negotiation, and Ping RTT. */
export async function checkTcpBroker(
  options: GlobalOptions,
  timeoutMs = TCP_TIMEOUT_MS
): Promise<DoctorCheck> {
  const started = performance.now();
  const target = `${options.host}:${options.port}${options.tls ? ' (TLS)' : ''}`;
  let sock: TopSocketHandle | null = null;
  try {
    sock = await openTopSocket({
      host: options.host,
      port: options.port,
      tls: options.tls,
      connectTimeoutMs: timeoutMs,
      onDrop: (h, err) => failSocket(h, err),
    });
    const send = (cmd: Record<string, unknown>) =>
      sendTopFrame(sock!, cmd, timeoutMs, (h, err) => failSocket(h, err));

    if (options.token) {
      const auth = await send({ cmd: 'Auth', token: options.token });
      if (!auth.ok) {
        return {
          id: 'tcp.auth',
          category: 'tcp',
          status: 'fail',
          summary: `TCP auth rejected on ${target}`,
          detail: typeof auth.error === 'string' ? auth.error : 'Authentication failed',
          latencyMs: Math.round(performance.now() - started),
        };
      }
    }
    const hello = await send({ cmd: 'Hello', protocolVersion: 2 });
    const ping = await send({ cmd: 'Ping' });
    const latencyMs = Math.round(performance.now() - started);
    if (!ping.ok) {
      return {
        id: 'tcp.ping',
        category: 'tcp',
        status: 'fail',
        summary: `TCP Ping failed on ${target}`,
        detail: typeof ping.error === 'string' ? ping.error : 'Ping returned error',
        latencyMs,
      };
    }
    const ver = typeof hello.version === 'string' ? ` v${hello.version}` : '';
    const authLabel = options.token ? ' + Auth' : '';
    return {
      id: 'tcp.ping',
      category: 'tcp',
      status: 'pass',
      summary: `TCP${options.tls ? '/TLS' : ''}${authLabel} + Ping OK (${target}${ver})`,
      latencyMs,
    };
  } catch (err) {
    return {
      id: 'tcp.connect',
      category: 'tcp',
      status: 'fail',
      summary: `TCP probe failed on ${target}`,
      detail: errMsg(err),
      latencyMs: Math.round(performance.now() - started),
    };
  } finally {
    try {
      sock?.close();
    } catch {
      // Socket already closed.
    }
  }
}

function readOpenFileLimit(): number | 'unlimited' | null {
  if (process.platform === 'win32') return null;
  try {
    const proc = Bun.spawnSync(['/bin/sh', '-c', 'ulimit -n'], { stdout: 'pipe', stderr: 'pipe' });
    if (proc.exitCode !== 0) return null;
    const raw = new TextDecoder().decode(proc.stdout).trim();
    if (raw === 'unlimited') return 'unlimited';
    const n = Number(raw);
    return Number.isFinite(n) ? n : null;
  } catch {
    return null;
  }
}

/** Audit Bun runtime, open file-descriptor limits, and optional Linux systemd hardening. */
export function checkHostRuntime(includeSystemd: boolean): DoctorCheck[] {
  const checks: DoctorCheck[] = [
    {
      id: 'runtime.bun',
      category: 'runtime',
      status: 'pass',
      summary: `Runtime: Bun ${Bun.version} (${process.platform}/${process.arch})`,
    },
  ];

  const fdLimit = readOpenFileLimit();
  if (fdLimit !== null) {
    const low = fdLimit !== 'unlimited' && fdLimit < MIN_FD_LIMIT;
    checks.push({
      id: 'runtime.ulimit',
      category: 'runtime',
      status: low ? 'warn' : 'pass',
      summary: low
        ? `Open file limit is low (ulimit -n = ${fdLimit}, recommend >= ${MIN_FD_LIMIT})`
        : `Open file limit OK (ulimit -n = ${fdLimit})`,
    });
  }

  if (!includeSystemd) return checks;
  if (process.platform !== 'linux') {
    checks.push({
      id: 'systemd.platform',
      category: 'systemd',
      status: 'warn',
      summary: `systemd checks skipped on non-Linux platform (${process.platform})`,
    });
    return checks;
  }

  try {
    const svc = Bun.spawnSync(['systemctl', 'is-active', 'bunqueue.service'], {
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const svcState = new TextDecoder().decode(svc.stdout).trim() || 'unknown';
    checks.push({
      id: 'systemd.service',
      category: 'systemd',
      status: svc.exitCode === 0 && svcState === 'active' ? 'pass' : 'fail',
      summary: `systemd bunqueue.service: ${svcState}`,
    });
  } catch (err) {
    checks.push({
      id: 'systemd.service',
      category: 'systemd',
      status: 'fail',
      summary: 'systemctl is not available on this host',
      detail: errMsg(err),
    });
  }

  const envFile = '/etc/bunqueue/bunqueue.env';
  if (existsSync(envFile)) {
    try {
      const mode = statSync(envFile).mode & 0o777;
      const worldReadable = (mode & 0o007) !== 0;
      checks.push({
        id: 'systemd.env_perms',
        category: 'systemd',
        status: worldReadable ? 'fail' : 'pass',
        summary: worldReadable
          ? `${envFile} is world-accessible (mode 0${mode.toString(8)}, expected 0640 or stricter)`
          : `${envFile} permissions OK (mode 0${mode.toString(8)})`,
      });
    } catch (err) {
      checks.push({
        id: 'systemd.env_perms',
        category: 'systemd',
        status: 'fail',
        summary: `Cannot inspect permissions of ${envFile}`,
        detail: errMsg(err),
      });
    }
  } else {
    checks.push({
      id: 'systemd.env_perms',
      category: 'systemd',
      status: 'warn',
      summary: `${envFile} not found`,
    });
  }

  const dataDir = '/var/lib/bunqueue';
  try {
    accessSync(dataDir, constants.R_OK | constants.W_OK);
    checks.push({
      id: 'systemd.data_dir',
      category: 'systemd',
      status: 'pass',
      summary: `${dataDir} exists and is writable`,
    });
  } catch (err) {
    checks.push({
      id: 'systemd.data_dir',
      category: 'systemd',
      status: 'fail',
      summary: `${dataDir} is missing or not writable`,
      detail: errMsg(err),
    });
  }
  return checks;
}

/** Run all requested deep production diagnostic checks. */
export async function runDeepDoctorChecks(
  opts: DoctorCliOptions,
  globalOpts: GlobalOptions
): Promise<DoctorCheck[]> {
  const tasks: Promise<DoctorCheck[]>[] = [];
  if (opts.tcp) tasks.push(checkTcpBroker(globalOpts).then((c) => [c]));
  if (opts.sqlitePath) tasks.push(Promise.resolve(checkSqliteStore(opts.sqlitePath)));
  if (opts.postgresUrl) tasks.push(checkPostgresStore(opts.postgresUrl));
  if (opts.deep || opts.systemd) tasks.push(Promise.resolve(checkHostRuntime(opts.systemd)));
  const nested = await Promise.all(tasks);
  return nested.flat();
}
