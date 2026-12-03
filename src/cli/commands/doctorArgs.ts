/** Argument parser and dedicated help renderer for `bunqueue doctor`. */

import { existsSync } from 'node:fs';
import { CommandError } from './types';

export interface DoctorCliOptions {
  readonly deep: boolean;
  readonly tcp: boolean;
  readonly sqlitePath?: string;
  readonly postgresUrl?: string;
  readonly systemd: boolean;
  readonly httpPort?: number;
}

function readValue(args: string[], i: number, flag: string): string {
  const next = args[i + 1];
  if (next === undefined || next.startsWith('-')) {
    throw new CommandError(`Missing value for ${flag}`);
  }
  return next;
}

function parsePort(raw: string, flag: string): number {
  if (!/^\d+$/.test(raw)) throw new CommandError(`Invalid port for ${flag}: ${raw}`);
  const port = Number(raw);
  if (port < 1 || port > 65535) {
    throw new CommandError(`Invalid port for ${flag}: ${raw} (must be 1..65535)`);
  }
  return port;
}

/** Parse CLI arguments for `bunqueue doctor [options]`. */
export function parseDoctorArgs(
  args: string[],
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform
): DoctorCliOptions {
  let deep = false;
  let tcp = false;
  let sqlitePath: string | undefined;
  let postgresUrl: string | undefined;
  let systemd = false;
  let httpPort: number | undefined;

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (arg === '--deep') {
      deep = true;
    } else if (arg === '--tcp') {
      tcp = true;
    } else if (arg === '--systemd') {
      systemd = true;
    } else if (arg === '--sqlite' || arg.startsWith('--sqlite=')) {
      sqlitePath = arg.includes('=') ? arg.slice('--sqlite='.length) : readValue(args, i++, arg);
      if (!sqlitePath.trim()) throw new CommandError('Missing path for --sqlite');
    } else if (arg === '--pg' || arg.startsWith('--pg=')) {
      postgresUrl = arg.includes('=') ? arg.slice('--pg='.length) : readValue(args, i++, arg);
      if (!postgresUrl.trim()) throw new CommandError('Missing connection URL for --pg');
    } else if (arg === '--http-port' || arg.startsWith('--http-port=')) {
      const raw = arg.includes('=') ? arg.slice('--http-port='.length) : readValue(args, i++, arg);
      httpPort = parsePort(raw, '--http-port');
    } else {
      throw new CommandError(`Unknown option for doctor: ${arg}`);
    }
  }

  if (deep) {
    tcp = true;
    sqlitePath = sqlitePath ?? env.BUNQUEUE_DATA_PATH ?? env.DATA_PATH ?? env.SQLITE_PATH;
    postgresUrl = postgresUrl ?? env.BUNQUEUE_POSTGRES_URL ?? env.DATABASE_URL;
    if (!systemd && platform === 'linux' && existsSync('/etc/systemd/system/bunqueue.service')) {
      systemd = true;
    }
  }

  return { deep, tcp, sqlitePath, postgresUrl, systemd, httpPort };
}

/** True when any deep production diagnostic probe was requested. */
export function hasDeepDoctorFlags(opts: DoctorCliOptions): boolean {
  return (
    opts.deep || opts.tcp || Boolean(opts.sqlitePath) || Boolean(opts.postgresUrl) || opts.systemd
  );
}

/** Render dedicated help output for `bunqueue doctor --help`. */
export function renderDoctorHelp(): string {
  return `Usage: bunqueue doctor [options]

Run production readiness diagnostics against a bunqueue broker and host.
With no flags, checks client/server version, HTTP /health, DLQ count, and RSS.

Options:
  --deep              Run all deep checks (TCP+TLS+Auth+Ping, host limits, auto-detected SQLite/PG/systemd)
  --tcp               Verify TCP/TLS connectivity, Auth, Hello, and Ping latency
  --sqlite <path>     Inspect SQLite file permissions, WAL journal mode, quick_check, and disk headroom
  --pg <url>          Verify PostgreSQL connectivity, version (>=17), and bunqueue schema/indexes
  --systemd           Audit bunqueue.service status, /etc/bunqueue/bunqueue.env permissions, and /var/lib/bunqueue
  --http-port <port>  Override HTTP health port (default: TCP port + 1)

Global options:
  -H, --host <host>   Broker host (default: localhost)
  -p, --port <port>   Broker TCP port (default: 6789)
  -t, --token <tok>   Auth token for --tcp / --deep (env: BQ_TOKEN, BUNQUEUE_TOKEN)
  --tls               Use TLS for --tcp / --deep (--tls-ca, --tls-no-verify)
  --json              Emit machine-readable JSON report

Examples:
  bunqueue doctor
  bunqueue doctor --deep --host 127.0.0.1 --port 6789 --token "$BQ_TOKEN"
  bunqueue doctor --sqlite /var/lib/bunqueue/bunqueue.db --systemd
  bunqueue doctor --pg "$DATABASE_URL" --json`;
}
