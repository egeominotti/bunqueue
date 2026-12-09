/**
 * Pure formatting helpers and shared brand header for the startup banner and CLI help.
 * Intentionally leaf-only (no server/storage imports) so CLI help stays tiny.
 */

import type { ResolvedConfig } from '../../config';
import { stdoutColorEnabled } from '../../shared/colorSupport';

const TRUECOLOR_PROGRAMS = new Set([
  'iterm.app',
  'wezterm',
  'ghostty',
  'vscode',
  'hyper',
  'alacritty',
  'kitty',
]);

// Strip C0/C1 terminal control bytes from untrusted/dynamic banner strings.
const CONTROL_CHARS_RE = /[\u0000-\u001f\u007f-\u009f]/g;
const GOT_VALUE_RE = /\s*\(got [^)]*\)/g;

export interface BrandHeaderOptions {
  readonly indent?: string;
  readonly version?: string;
  readonly status?: string;
  readonly tagline?: string;
  readonly truecolor?: boolean;
}

export interface Palette {
  readonly reset: string;
  readonly bold: string;
  readonly dim: string;
  readonly bunny1: string;
  readonly bunny2: string;
  readonly bunny3: string;
  readonly accent: string;
  readonly section: string;
  readonly green: string;
  readonly amber: string;
  readonly cyan: string;
}

const PLAIN_PALETTE: Palette = {
  reset: '',
  bold: '',
  dim: '',
  bunny1: '',
  bunny2: '',
  bunny3: '',
  accent: '',
  section: '',
  green: '',
  amber: '',
  cyan: '',
};

const ANSI16_PALETTE: Palette = {
  reset: '\x1b[0m',
  bold: '\x1b[1m',
  dim: '\x1b[2m',
  bunny1: '\x1b[35m',
  bunny2: '\x1b[35m',
  bunny3: '\x1b[35m',
  accent: '\x1b[35m',
  section: '\x1b[36m',
  green: '\x1b[32m',
  amber: '\x1b[33m',
  cyan: '\x1b[36m',
};

const TRUECOLOR_PALETTE: Palette = {
  reset: '\x1b[0m',
  bold: '\x1b[1m',
  dim: '\x1b[2m',
  bunny1: '\x1b[38;2;244;114;182m',
  bunny2: '\x1b[38;2;217;70;239m',
  bunny3: '\x1b[38;2;129;140;248m',
  accent: '\x1b[38;2;244;114;182m',
  section: '\x1b[38;2;129;140;248m',
  green: '\x1b[38;2;52;211;153m',
  amber: '\x1b[38;2;251;191;36m',
  cyan: '\x1b[38;2;56;189;248m',
};

export function makePalette(color: boolean, truecolor: boolean): Palette {
  if (!color) return PLAIN_PALETTE;
  return truecolor ? TRUECOLOR_PALETTE : ANSI16_PALETTE;
}

/** Strip ANSI escape sequences and C0/C1 control characters from untrusted/dynamic text. */
export function sanitizeBannerText(value: string): string {
  return Bun.stripANSI(value).replace(CONTROL_CHARS_RE, '');
}

/** Sanitize and bound config error messages so raw credential values never leak. */
export function sanitizeErrorDetail(value: string, maxChars = 96): string {
  const clean = sanitizeBannerText(value).replace(GOT_VALUE_RE, '').trim();
  const chars = [...clean];
  if (chars.length <= maxChars) return clean;
  return `${chars.slice(0, maxChars - 3).join('')}...`;
}

/** Format a bind host for TCP/HTTP endpoints, bracketing bare IPv6 literals. */
export function formatEndpointHost(host: string): string {
  const clean = sanitizeBannerText(host);
  return clean.includes(':') && !clean.startsWith('[') ? `[${clean}]` : clean;
}

/** Detect 24-bit SGR truecolor support from terminal environment variables. */
export function stdoutTruecolorEnabled(
  env: Readonly<Record<string, string | undefined>> = Bun.env
): boolean {
  const ct = env.COLORTERM?.trim().toLowerCase();
  if (ct === 'truecolor' || ct === '24bit') return true;
  const program = env.TERM_PROGRAM?.trim().toLowerCase();
  return program !== undefined && TRUECOLOR_PROGRAMS.has(program);
}

/** Strip credentials, query params, and fragments before printing any URL. */
export function redactUrlForBanner(rawUrl: string): string {
  try {
    const parsed = new URL(rawUrl);
    if (parsed.pathname.includes('@')) return 'configured';
    const path = sanitizeBannerText(parsed.pathname === '/' ? '' : parsed.pathname);
    if (parsed.protocol === 'postgres:' || parsed.protocol === 'postgresql:') {
      if (!parsed.hostname) {
        const db = path.replace(/^\/+/, '');
        return db ? `unix:${db}` : 'unix';
      }
      const port = parsed.port ? `:${parsed.port}` : '';
      return `${sanitizeBannerText(parsed.hostname)}${port}${path}`;
    }
    if (parsed.protocol === 'http:' || parsed.protocol === 'https:') {
      return `${parsed.protocol}//${sanitizeBannerText(parsed.host)}${path}`;
    }
    return `${parsed.protocol}//${sanitizeBannerText(parsed.host)}`;
  } catch {
    return 'configured';
  }
}

export function formatInterval(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return 'custom';
  if (ms >= 3_600_000 && ms % 3_600_000 === 0) return `${ms / 3_600_000}h`;
  if (ms >= 60_000 && ms % 60_000 === 0) return `${ms / 60_000}m`;
  if (ms >= 1_000 && ms % 1_000 === 0) return `${ms / 1_000}s`;
  return `${ms}ms`;
}

export function formatBrokerId(id: string): string {
  const clean = sanitizeBannerText(id).trim();
  if (!clean) return '';
  const chars = [...clean];
  return chars.length > 32 ? `${chars.slice(0, 29).join('')}...` : clean;
}

function isLocalBindHost(host: string): boolean {
  return host === '0.0.0.0' || host === '127.0.0.1' || host === 'localhost' || host === '::';
}

export function buildTopCommand(config: ResolvedConfig): string {
  const parts = ['bunqueue top'];
  const cleanHost = sanitizeBannerText(config.hostname);
  if (!config.tcpSocketPath) {
    if (!isLocalBindHost(cleanHost)) parts.push(`-H ${cleanHost}`);
    if (config.tcpPort !== 6789) parts.push(`-p ${config.tcpPort}`);
  }
  if (config.tlsCertFile) parts.push('--tls');
  if (config.authTokens.length > 0) parts.push('-t <token>');
  return parts.join(' ');
}

export function buildDoctorCommand(config: ResolvedConfig): string {
  const parts = ['bunqueue doctor --deep'];
  const cleanHost = sanitizeBannerText(config.hostname);
  if ((!config.tcpSocketPath || !config.httpSocketPath) && !isLocalBindHost(cleanHost)) {
    parts.push(`--host ${cleanHost}`);
  }
  if (!config.tcpSocketPath && config.tcpPort !== 6789) parts.push(`--port ${config.tcpPort}`);
  const expectedHttpPort = (config.tcpSocketPath ? 6789 : config.tcpPort) + 1;
  if (!config.httpSocketPath && config.httpPort !== expectedHttpPort) {
    parts.push(`--http-port ${config.httpPort}`);
  }
  if (config.tlsCertFile) parts.push('--tls');
  if (config.authTokens.length > 0) parts.push('-t <token>');
  return parts.join(' ');
}

/** Shared bunny brand header used by both the server startup banner and `bunqueue --help`. */
export function renderBrandHeader(
  color = stdoutColorEnabled(),
  options: BrandHeaderOptions = {}
): string {
  const p = makePalette(color, options.truecolor ?? stdoutTruecolorEnabled());
  const indent = options.indent ?? '        ';
  const ver = options.version ? ` ${p.dim}v${sanitizeBannerText(options.version)}${p.reset}` : '';
  const status = options.status
    ? `  ${p.dim}·${p.reset}  ${p.green}${p.bold}${sanitizeBannerText(options.status)}${p.reset}`
    : '';
  const brand = `${p.bold}bunqueue${p.reset}${ver}${status}`;

  if (options.tagline) {
    return [
      `${indent}${p.bunny1}(\\(\\${p.reset}        ${brand}`,
      `${indent}${p.bunny2}( -.-)${p.reset}      One queue. Any language.`,
      `${indent}${p.bunny3}o_(")(")${p.reset}    ${p.cyan}${sanitizeBannerText(options.tagline)}${p.reset}`,
    ].join('\n');
  }
  return [
    `${indent}${p.bunny1}(\\(\\${p.reset}`,
    `${indent}${p.bunny2}( -.-)${p.reset}      ${brand}`,
    `${indent}${p.bunny3}o_(")(")${p.reset}    ${p.dim}One queue. Any language.${p.reset}`,
  ].join('\n');
}
