/** Terminal width-aware padding, sparklines, box drawing, and formatters for `bunqueue top`. */

import { type Palette, createThemePalette } from './themes';
import type { TopTheme } from './types';

export type { Palette } from './themes';

const ANSI_RE = /\x1b\[[0-9;]*m/g;
const SPARK_BLOCKS = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'] as const;

export function createPalette(color: boolean, theme: TopTheme = 'cyber'): Palette {
  return createThemePalette(theme, color);
}

/** Visible terminal column width (ignores SGR ANSI escapes). */
export function visibleWidth(text: string): number {
  return Bun.stringWidth(text);
}

/** Strip SGR escapes when truncating styled text safely. */
export function stripAnsi(text: string): string {
  return text.replace(ANSI_RE, '');
}

/** Truncate plain or styled text so its visible display width never exceeds `maxWidth`. */
export function truncate(text: string, maxWidth: number): string {
  if (maxWidth <= 0) return '';
  if (visibleWidth(text) <= maxWidth) return text;
  if (maxWidth === 1) return '…';
  let out = '';
  let width = 0;
  let hasAnsi = false;
  let i = 0;
  while (i < text.length) {
    if (text[i] === '\x1b' && text[i + 1] === '[') {
      let j = i + 2;
      while (j < text.length && ((text[j] >= '0' && text[j] <= '9') || text[j] === ';')) j += 1;
      if (j < text.length && text[j] === 'm') {
        out += text.slice(i, j + 1);
        hasAnsi = true;
        i = j + 1;
        continue;
      }
    }
    const cp = text.codePointAt(i) ?? 0;
    const step = cp > 0xffff ? 2 : 1;
    const ch = text.slice(i, i + step);
    const w = Bun.stringWidth(ch);
    if (width + w > maxWidth - 1) break;
    out += ch;
    width += w;
    i += step;
  }
  return hasAnsi ? `${out}…\x1b[0m` : `${out}…`;
}

export function padRight(text: string, width: number): string {
  const clipped = visibleWidth(text) > width ? truncate(text, width) : text;
  const pad = Math.max(0, width - visibleWidth(clipped));
  return `${clipped}${' '.repeat(pad)}`;
}

export function padLeft(text: string, width: number): string {
  const clipped = visibleWidth(text) > width ? truncate(text, width) : text;
  const pad = Math.max(0, width - visibleWidth(clipped));
  return `${' '.repeat(pad)}${clipped}`;
}

/** Render a Unicode block sparkline of exact `width` columns. */
export function sparkline(values: readonly number[], width: number): string {
  if (width <= 0) return '';
  const slice = values.slice(-width);
  const padCount = Math.max(0, width - slice.length);
  const max = slice.reduce((acc, v) => (v > acc ? v : acc), 0);
  const prefix = SPARK_BLOCKS[0].repeat(padCount);
  if (max <= 0) return `${prefix}${SPARK_BLOCKS[0].repeat(slice.length)}`;
  const bars = slice
    .map((v) => {
      const ratio = Math.max(0, Math.min(1, v / max));
      const idx = Math.round(ratio * (SPARK_BLOCKS.length - 1));
      return SPARK_BLOCKS[idx];
    })
    .join('');
  return `${prefix}${bars}`;
}

/** Render a compact horizontal load/utilization meter. */
export function meterBar(ratio: number, width: number): string {
  if (width <= 0) return '';
  const clamped = Math.max(0, Math.min(1, Number.isFinite(ratio) ? ratio : 0));
  const filled = Math.round(clamped * width);
  return `${'█'.repeat(filled)}${'░'.repeat(width - filled)}`;
}

export function formatCount(n: number): string {
  if (!Number.isFinite(n)) return '0';
  const abs = Math.abs(n);
  if (abs >= 1_000_000) return `${(Math.round((n / 1_000_000) * 10) / 10).toFixed(1)}M`;
  if (abs >= 10_000) return `${(Math.round((n / 1_000) * 10) / 10).toFixed(1)}k`;
  return Math.round(n).toLocaleString('en-US');
}

export function formatRate(n: number): string {
  if (!Number.isFinite(n) || n <= 0) return '0/s';
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M/s`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}k/s`;
  if (n >= 10) return `${Math.round(n)}/s`;
  return `${n.toFixed(1)}/s`;
}

export function formatMs(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return '0.0';
  if (ms >= 100) return `${Math.round(ms)}`;
  return ms.toFixed(1);
}

export function formatUptime(seconds: number): string {
  if (!Number.isFinite(seconds)) return '0s';
  const s = Math.max(0, Math.floor(seconds));
  const d = Math.floor(s / 86_400);
  const h = Math.floor((s % 86_400) / 3600);
  const m = Math.floor((s % 3600) / 60);
  const rem = s % 60;
  if (d > 0) return `${d}d ${h}h`;
  if (h > 0) return `${h}h ${m}m`;
  if (m > 0) return `${m}m ${rem}s`;
  return `${rem}s`;
}

export function formatRelativeAge(timestampMs: number, nowMs: number): string {
  if (!Number.isFinite(timestampMs) || !Number.isFinite(nowMs)) return '—';
  const diffSec = Math.max(0, Math.floor((nowMs - timestampMs) / 1000));
  if (diffSec < 60) return `${diffSec}s ago`;
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
  if (diffSec < 86_400) return `${Math.floor(diffSec / 3600)}h ago`;
  return `${Math.floor(diffSec / 86_400)}d ago`;
}

export function formatCountdown(targetMs: number, nowMs: number): string {
  if (!Number.isFinite(targetMs) || !Number.isFinite(nowMs)) return '—';
  const diffSec = Math.floor((targetMs - nowMs) / 1000);
  if (diffSec <= 0) return 'due';
  if (diffSec < 60) return `in ${diffSec}s`;
  if (diffSec < 3600) return `in ${Math.floor(diffSec / 60)}m`;
  if (diffSec < 86_400) return `in ${Math.floor(diffSec / 3600)}h`;
  return `in ${Math.floor(diffSec / 86_400)}d`;
}

export function formatClock(timestampMs: number): string {
  if (!Number.isFinite(timestampMs)) return '--:--:--';
  const d = new Date(timestampMs);
  if (Number.isNaN(d.getTime())) return '--:--:--';
  return `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}:${String(d.getSeconds()).padStart(2, '0')}`;
}

export function boxTop(leftTitle: string, rightTitle: string, width: number, p: Palette): string {
  const inner = Math.max(0, width - 2);
  if (inner === 0) return `${p.border}${'─'.repeat(Math.max(0, width))}${p.reset}`;
  const left = leftTitle ? `─ ${leftTitle} ` : '';
  const right = rightTitle ? ` ${rightTitle} ─` : '';
  const fill = Math.max(0, inner - visibleWidth(left) - visibleWidth(right));
  const content = `${left}${p.border}${'─'.repeat(fill)}${p.reset}${right}`;
  const clipped = visibleWidth(content) > inner ? truncate(content, inner) : content;
  const pad = Math.max(0, inner - visibleWidth(clipped));
  return `${p.border}╭${p.reset}${clipped}${p.border}${'─'.repeat(pad)}╮${p.reset}`;
}

export function boxRow(content: string, width: number, p: Palette): string {
  const inner = Math.max(0, width - 2);
  return `${p.border}│${p.reset}${padRight(content, inner)}${p.border}│${p.reset}`;
}

export function boxBottom(width: number, p: Palette): string {
  const inner = Math.max(0, width - 2);
  return `${p.border}╰${'─'.repeat(inner)}╯${p.reset}`;
}
