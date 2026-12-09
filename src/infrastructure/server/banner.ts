/**
 * Server startup banner renderer.
 * Pure, dependency-light formatting with truecolor gradient, 16-color fallback,
 * and strict NO_COLOR / pipe plain-text compliance (see colorSupport.ts).
 */

import { basename } from 'node:path';
import type { ResolvedConfig } from '../../config';
import type { S3BackupConfig } from '../backup';
import { POSTGRES_SCHEMA_VERSION } from '../persistence/postgres/schema';
import { stdoutColorEnabled } from '../../shared/colorSupport';
import { SHARD_COUNT } from '../../shared/hash';
import { VERSION } from '../../shared/version';
import { storageDisplay } from './storageManager';
import {
  buildDoctorCommand,
  buildTopCommand,
  formatBrokerId,
  formatEndpointHost,
  formatInterval,
  makePalette,
  redactUrlForBanner,
  renderBrandHeader,
  sanitizeBannerText,
  sanitizeErrorDetail,
  stdoutTruecolorEnabled,
  type Palette,
} from './bannerFormat';

export {
  formatBrokerId,
  formatInterval,
  redactUrlForBanner,
  renderBrandHeader,
  sanitizeBannerText,
  stdoutTruecolorEnabled,
  type BrandHeaderOptions,
} from './bannerFormat';

const RULE = '─'.repeat(66);
const VALUE_COL = 29;

export interface BannerInput {
  readonly config: ResolvedConfig;
  readonly cloudUrl?: string;
  readonly backupConfig?: S3BackupConfig | null;
  readonly postgresBrokerId?: string;
  readonly pid?: number;
  readonly cores?: number;
  readonly bunVersion?: string;
  readonly truecolor?: boolean;
}

function row(
  marker: string,
  label: string,
  valuePlain: string,
  valueStyled: string,
  detailStyled?: string
): string {
  const base = `  ${marker} ${label.padEnd(12)}${valueStyled}`;
  if (!detailStyled) return base;
  const gap = ' '.repeat(Math.max(2, VALUE_COL - valuePlain.length));
  return `${base}${gap}${detailStyled}`;
}

function renderStorageDetail(config: ResolvedConfig, postgresBrokerId?: string): string {
  if (config.storageDriver === 'postgres') {
    const broker = postgresBrokerId ? formatBrokerId(postgresBrokerId) : '';
    return [
      config.postgresUrl ? redactUrlForBanner(config.postgresUrl) : null,
      `schema v${POSTGRES_SCHEMA_VERSION}`,
      broker ? `broker ${broker}` : null,
    ]
      .filter(Boolean)
      .join(' · ');
  }
  return config.storageDriver === 'sqlite' ? 'WAL durable' : 'no disk persistence';
}

function renderBackupRow(
  config: ResolvedConfig,
  backupConfig: S3BackupConfig | null | undefined,
  p: Palette,
  active: string,
  inactive: string,
  warn: string
): string {
  if (!config.s3BackupEnabled) {
    return row(inactive, 'S3 Backup', 'disabled', `${p.dim}disabled${p.reset}`);
  }
  const firstErr = backupConfig?.configErrors?.[0];
  if (firstErr) {
    const cleanErr = sanitizeErrorDetail(firstErr) || 'invalid configuration';
    return row(
      warn,
      'S3 Backup',
      'misconfigured',
      `${p.amber}${p.bold}misconfigured${p.reset}`,
      `${p.amber}${cleanErr}${p.reset}`
    );
  }
  if (!backupConfig) return row(active, 'S3 Backup', 'enabled', `${p.green}enabled${p.reset}`);
  const bucket = sanitizeBannerText(backupConfig.bucket);
  const detail = `s3://${bucket} · every ${formatInterval(backupConfig.intervalMs)} · keep ${backupConfig.retention}`;
  return row(
    active,
    'S3 Backup',
    'enabled',
    `${p.green}enabled${p.reset}`,
    `${p.dim}${detail}${p.reset}`
  );
}

function renderAuthRow(
  config: ResolvedConfig,
  p: Palette,
  active: string,
  inactive: string,
  warn: string
): string {
  const count = config.authTokens.length;
  if (count > 0) {
    const suffix = config.requireAuthForMetrics ? ' · metrics protected' : '';
    const detail = `${count} token${count === 1 ? '' : 's'}${suffix}`;
    return row(
      active,
      'Auth',
      'enabled',
      `${p.green}enabled${p.reset}`,
      `${p.dim}${detail}${p.reset}`
    );
  }
  if (config.requireAuthForMetrics) {
    return row(
      warn,
      'Auth',
      'disabled',
      `${p.amber}disabled${p.reset}`,
      `${p.amber}/prometheus locked (503)${p.reset}`
    );
  }
  return row(
    inactive,
    'Auth',
    'disabled',
    `${p.dim}disabled${p.reset}`,
    `${p.dim}open access${p.reset}`
  );
}

/** Render the server startup banner as a single atomic string. */
export function renderBanner(input: BannerInput, color = stdoutColorEnabled()): string {
  const { config, cloudUrl, backupConfig, postgresBrokerId } = input;
  const truecolor = input.truecolor ?? stdoutTruecolorEnabled();
  const p = makePalette(color, truecolor);
  const pid = input.pid ?? process.pid;
  const cores = input.cores ?? navigator.hardwareConcurrency;
  const bunVersion = sanitizeBannerText(input.bunVersion ?? Bun.version);

  const active = `${p.green}●${p.reset}`;
  const inactive = `${p.dim}○${p.reset}`;
  const info = `${p.cyan}•${p.reset}`;
  const warn = `${p.amber}▲${p.reset}`;
  const arrow = `${p.accent}▸${p.reset}`;
  const section = (title: string): string => `  ${p.section}${p.bold}${title}${p.reset}`;

  const host = formatEndpointHost(config.hostname);
  const tcpSock = config.tcpSocketPath ? sanitizeBannerText(config.tcpSocketPath) : undefined;
  const httpSock = config.httpSocketPath ? sanitizeBannerText(config.httpSocketPath) : undefined;
  const tcpPlain = tcpSock ? `${tcpSock} (unix)` : `${host}:${config.tcpPort}`;
  const tcpStyled = tcpSock
    ? `${p.bold}${tcpSock}${p.reset} ${p.dim}(unix)${p.reset}`
    : `${p.bold}${host}:${config.tcpPort}${p.reset}`;

  const httpScheme = config.tlsCertFile ? 'https' : 'http';
  const httpPlain = httpSock ? `${httpSock} (unix)` : `${httpScheme}://${host}:${config.httpPort}`;
  const httpStyled = httpSock
    ? `${p.bold}${httpSock}${p.reset} ${p.dim}(unix)${p.reset}`
    : `${p.dim}${httpScheme}://${p.reset}${p.bold}${host}:${config.httpPort}${p.reset}`;

  const hasUnix = tcpSock !== undefined || httpSock !== undefined;
  const unixMode = `${tcpSock ? 'TCP' : ''}${tcpSock && httpSock ? '+' : ''}${httpSock ? 'HTTP' : ''}`;
  const unixPlain = hasUnix ? `enabled (${unixMode})` : 'disabled';
  const unixStyled = hasUnix
    ? `${p.green}enabled${p.reset} ${p.dim}(${unixMode})${p.reset}`
    : `${p.dim}disabled${p.reset}`;

  const storagePlain = sanitizeBannerText(storageDisplay(config));
  const storageDetail = renderStorageDetail(config, postgresBrokerId);
  const cleanCert = config.tlsCertFile ? sanitizeBannerText(config.tlsCertFile) : undefined;
  const certLabel = cleanCert ? basename(cleanCert) || cleanCert : undefined;
  const tlsRow = certLabel
    ? row(
        active,
        'TLS',
        'enabled',
        `${p.green}enabled${p.reset}`,
        `${p.dim}${certLabel} · SIGHUP reload${p.reset}`
      )
    : row(inactive, 'TLS', 'disabled', `${p.dim}disabled${p.reset}`);
  const cloudRow = cloudUrl
    ? row(
        active,
        'Cloud',
        'enabled',
        `${p.green}enabled${p.reset}`,
        `${p.dim}→ ${redactUrlForBanner(cloudUrl)}${p.reset}`
      )
    : row(inactive, 'Cloud', 'disabled', `${p.dim}disabled${p.reset}`);

  const shardsPlain = `${SHARD_COUNT} · ${cores} logical CPUs`;
  const shardsStyled = `${p.bold}${SHARD_COUNT}${p.reset} ${p.dim}· ${cores} logical CPUs${p.reset}`;
  const topCmd = buildTopCommand(config);
  const doctorCmd = buildDoctorCommand(config);

  return [
    '',
    renderBrandHeader(color, {
      version: VERSION,
      status: hasUnix ? 'UNIX · SERVER' : 'TCP · HTTP',
      tagline: 'AI agents · LLM rate limits · GPU fleets',
      truecolor,
    }),
    '',
    `  ${p.dim}${RULE}${p.reset}`,
    '',
    section('LISTENERS'),
    row(active, 'TCP', tcpPlain, tcpStyled, `${p.dim}msgpack · binary RPC${p.reset}`),
    row(active, 'HTTP', httpPlain, httpStyled, `${p.dim}REST · SSE · WebSocket${p.reset}`),
    row(hasUnix ? active : inactive, 'Unix socket', unixPlain, unixStyled),
    '',
    section('ENDPOINTS'),
    row(
      info,
      'Probes',
      '/health · /ready · /live',
      '/health · /ready · /live',
      `${p.dim}status & k8s probes${p.reset}`
    ),
    row(
      info,
      'Telemetry',
      '/prometheus · /events · /ws',
      '/prometheus · /events · /ws',
      `${p.dim}metrics & live feed${p.reset}`
    ),
    row(
      info,
      'Streaming',
      '/jobs/:id/stream',
      '/jobs/:id/stream',
      `${p.dim}token SSE replay${p.reset}`
    ),
    '',
    section('RUNTIME'),
    row(info, 'Storage', storagePlain, storagePlain, `${p.dim}${storageDetail}${p.reset}`),
    renderBackupRow(config, backupConfig, p, active, inactive, warn),
    tlsRow,
    renderAuthRow(config, p, active, inactive, warn),
    cloudRow,
    row(
      info,
      'Shards',
      shardsPlain,
      shardsStyled,
      `${p.dim}pid ${pid} · Bun ${bunVersion}${p.reset}`
    ),
    '',
    section('QUICK TOOLS'),
    row(arrow, 'Monitor', topCmd, `${p.bold}${topCmd}${p.reset}`),
    row(arrow, 'Diagnose', doctorCmd, `${p.bold}${doctorCmd}${p.reset}`),
    row(
      arrow,
      'Dashboard',
      'bunx bunqueue-dashboard',
      `${p.bold}bunx bunqueue-dashboard${p.reset}`
    ),
    row(
      arrow,
      'AI / MCP',
      'bunqueue-mcp',
      `${p.bold}bunqueue-mcp${p.reset}`,
      `${p.dim}Model Context Protocol${p.reset}`
    ),
    '',
    `  ${p.dim}${RULE}${p.reset}`,
    '',
  ].join('\n');
}

/** Print the startup banner once atomically to stdout. */
export function printBanner(input: BannerInput): void {
  console.log(renderBanner(input));
}
