/**
 * Theme palettes, pure formatters, and styled Braille cell builder for the browser
 * `bunqueue top` simulator. Reuses the exact core math and theme definitions from `src/cli/top/`.
 */

import type { CSSProperties, KeyboardEvent } from 'react';
import { renderBrailleChart } from '../../../../src/cli/top/braille';
import type { KeyEvent, TopTheme } from '../../../../src/cli/top/types';

export interface TopTuiCssVars {
  readonly bg: string;
  readonly surface: string;
  readonly accent: string;
  readonly brand: string;
  readonly border: string;
  readonly cyan: string;
  readonly magenta: string;
  readonly green: string;
  readonly yellow: string;
  readonly red: string;
  readonly gray: string;
  readonly text: string;
  readonly rowSelected: string;
  readonly graphRows: readonly [string, string, string, string];
  readonly failRows: readonly [string, string, string, string];
}

export const TOP_TUI_THEMES: Readonly<Record<TopTheme, TopTuiCssVars>> = {
  cyber: {
    bg: '#090b12',
    surface: '#0f1320',
    accent: '#22d3ee',
    brand: '#ec4899',
    border: '#394359',
    cyan: '#22d3ee',
    magenta: '#d946ef',
    green: '#34d399',
    yellow: '#fbbf24',
    red: '#f87171',
    gray: '#7c8aa6',
    text: '#e6edf7',
    rowSelected: 'rgba(34, 211, 238, 0.12)',
    graphRows: ['#ec4899', '#a78bfa', '#60a5fa', '#22d3ee'],
    failRows: ['#f87171', '#fb7185', '#fb923c', '#f97316'],
  },
  tokyo: {
    bg: '#141624',
    surface: '#1a1d30',
    accent: '#7aa2f7',
    brand: '#bb9af7',
    border: '#414868',
    cyan: '#7dcfff',
    magenta: '#bb9af7',
    green: '#9ece6a',
    yellow: '#e0af68',
    red: '#f7768e',
    gray: '#7882ad',
    text: '#c0caf5',
    rowSelected: 'rgba(122, 162, 247, 0.14)',
    graphRows: ['#bb9af7', '#9aa5ce', '#7aa2f7', '#73daca'],
    failRows: ['#f7768e', '#ff7a93', '#ff9e64', '#e0af68'],
  },
  amber: {
    bg: '#120e07',
    surface: '#1b1409',
    accent: '#fbbf24',
    brand: '#f59e0b',
    border: '#6b532b',
    cyan: '#fcd34d',
    magenta: '#fb923c',
    green: '#a3e635',
    yellow: '#facc15',
    red: '#f87171',
    gray: '#a89166',
    text: '#fef3c7',
    rowSelected: 'rgba(251, 191, 36, 0.13)',
    graphRows: ['#fef08a', '#fbbf24', '#f59e0b', '#d97706'],
    failRows: ['#ef4444', '#f87171', '#f97316', '#ea580c'],
  },
  mono: {
    bg: '#0c0c0d',
    surface: '#141416',
    accent: '#f4f4f5',
    brand: '#ffffff',
    border: '#4a4a52',
    cyan: '#e4e4e7',
    magenta: '#d4d4d8',
    green: '#d4d4d8',
    yellow: '#e4e4e7',
    red: '#ff8282',
    gray: '#8a8a94',
    text: '#f4f4f5',
    rowSelected: 'rgba(244, 244, 245, 0.11)',
    graphRows: ['#ffffff', '#d4d4d8', '#a1a1aa', '#71717a'],
    failRows: ['#ff8282', '#f87171', '#ef6464', '#c95c5c'],
  },
};

export interface BrailleCell {
  readonly ch: string;
  readonly color: string;
  readonly dim?: boolean;
}

/** Build 4 rows of colored Braille cells directly from the real `renderBrailleChart` output. */
export function buildBrowserBrailleRows(
  primary: readonly number[],
  fail: readonly number[],
  width: number,
  theme: TopTheme
): BrailleCell[][] {
  const palette = TOP_TUI_THEMES[theme];
  const rawRows = renderBrailleChart(primary, fail, width, 4, false, theme);
  const subCols = width * 2;
  const resample = (arr: readonly number[]) => {
    const slice = arr.slice(-subCols);
    const pad = Math.max(0, subCols - slice.length);
    const out = new Array<number>(subCols).fill(0);
    for (let i = 0; i < slice.length; i++) {
      out[pad + i] = Number.isFinite(slice[i]) && slice[i] > 0 ? slice[i] : 0;
    }
    return out;
  };
  const pVals = resample(primary);
  const fVals = resample(fail);
  let rawMax = 0;
  for (let i = 0; i < subCols; i++) {
    if (pVals[i] > rawMax) rawMax = pVals[i];
    if (fVals[i] > rawMax) rawMax = fVals[i];
  }
  const scale = rawMax > 0 ? rawMax : 1;

  return rawRows.map((rowStr, rowIdx) => {
    const rowTopSub = rowIdx * 4;
    const cells: BrailleCell[] = [];
    for (let col = 0; col < rowStr.length; col++) {
      const ch = rowStr[col];
      const li = col * 2;
      const ri = li + 1;
      const fLeft =
        fVals[li] <= 0 ? 0 : Math.max(1, Math.min(16, Math.round((fVals[li] / scale) * 16)));
      const fRight =
        fVals[ri] <= 0 ? 0 : Math.max(1, Math.min(16, Math.round((fVals[ri] / scale) * 16)));
      const rowBottomFromBottom = 16 - (rowTopSub + 4);
      const hasFail = fLeft > rowBottomFromBottom || fRight > rowBottomFromBottom;
      const isIdleBaseline =
        rowIdx === 3 && pVals[li] === 0 && pVals[ri] === 0 && fVals[li] === 0 && fVals[ri] === 0;
      if (ch === '\u2800') {
        cells.push({ ch, color: 'transparent' });
      } else if (isIdleBaseline) {
        cells.push({ ch, color: palette.gray, dim: true });
      } else {
        cells.push({
          ch,
          color: hasFail ? palette.failRows[rowIdx] : palette.graphRows[rowIdx],
        });
      }
    }
    return cells;
  });
}

export function fmtCount(n: number): string {
  if (!Number.isFinite(n)) return '0';
  const abs = Math.abs(n);
  if (abs >= 1_000_000) return `${(Math.round((n / 1_000_000) * 10) / 10).toFixed(1)}M`;
  if (abs >= 10_000) return `${(Math.round((n / 1_000) * 10) / 10).toFixed(1)}k`;
  return Math.round(n).toLocaleString('en-US');
}

export function fmtRate(n: number): string {
  if (!Number.isFinite(n) || n <= 0) return '0/s';
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M/s`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}k/s`;
  if (n >= 10) return `${Math.round(n)}/s`;
  return `${n.toFixed(1)}/s`;
}

export function fmtMs(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return '0.0';
  if (ms >= 100) return `${Math.round(ms)}`;
  return ms.toFixed(1);
}

export function fmtUptime(seconds: number): string {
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

export function fmtRelAge(timestampMs: number, nowMs: number): string {
  if (!Number.isFinite(timestampMs) || !Number.isFinite(nowMs)) return '—';
  const diffSec = Math.max(0, Math.floor((nowMs - timestampMs) / 1000));
  if (diffSec < 60) return `${diffSec}s ago`;
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
  if (diffSec < 86_400) return `${Math.floor(diffSec / 3600)}h ago`;
  return `${Math.floor(diffSec / 86_400)}d ago`;
}

export function fmtCountdown(targetMs: number, nowMs: number): string {
  if (!Number.isFinite(targetMs) || !Number.isFinite(nowMs)) return '—';
  const diffSec = Math.floor((targetMs - nowMs) / 1000);
  if (diffSec <= 0) return 'due';
  if (diffSec < 60) return `in ${diffSec}s`;
  if (diffSec < 3600) return `in ${Math.floor(diffSec / 60)}m`;
  if (diffSec < 86_400) return `in ${Math.floor(diffSec / 3600)}h`;
  return `in ${Math.floor(diffSec / 86_400)}d`;
}

export function fmtClock(timestampMs: number): string {
  if (!Number.isFinite(timestampMs)) return '--:--:--';
  const d = new Date(timestampMs);
  if (Number.isNaN(d.getTime())) return '--:--:--';
  return `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}:${String(d.getSeconds()).padStart(2, '0')}`;
}

export function mapDomKey(e: KeyboardEvent<HTMLDivElement>): KeyEvent | null {
  if (e.metaKey || (e.ctrlKey && e.key !== 'l')) return null;
  if (e.ctrlKey && e.key === 'l') return { name: 'ctrl-l' };
  const map: Readonly<Record<string, KeyEvent>> = {
    ArrowUp: { name: 'up' },
    ArrowDown: { name: 'down' },
    ArrowLeft: { name: 'left' },
    ArrowRight: { name: 'right' },
    PageUp: { name: 'pageup' },
    PageDown: { name: 'pagedown' },
    Home: { name: 'home' },
    End: { name: 'end' },
    Enter: { name: 'enter' },
    Escape: { name: 'escape' },
    Backspace: { name: 'backspace' },
    ' ': { name: 'space' },
  };
  if (Object.hasOwn(map, e.key)) return map[e.key];
  if (e.key.length === 1 && !e.altKey) return { name: 'char', char: e.key };
  return null;
}

export function themeCssVars(theme: TopTheme): CSSProperties {
  const tv = TOP_TUI_THEMES[theme];
  return {
    '--tt-bg': tv.bg,
    '--tt-surface': tv.surface,
    '--tt-accent': tv.accent,
    '--tt-brand': tv.brand,
    '--tt-border': tv.border,
    '--tt-cyan': tv.cyan,
    '--tt-magenta': tv.magenta,
    '--tt-green': tv.green,
    '--tt-yellow': tv.yellow,
    '--tt-red': tv.red,
    '--tt-gray': tv.gray,
    '--tt-text': tv.text,
    '--tt-row-sel': tv.rowSelected,
  } as CSSProperties;
}
