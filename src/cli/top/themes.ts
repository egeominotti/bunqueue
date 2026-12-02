/** Curated truecolor themes and gradient helpers for `bunqueue top`. */

import type { TopTheme } from './types';

export const TOP_THEMES: readonly TopTheme[] = ['cyber', 'tokyo', 'amber', 'mono'];

export type Rgb = readonly [number, number, number];

export interface Palette {
  readonly reset: string;
  readonly bold: string;
  readonly dim: string;
  readonly inverse: string;
  readonly accent: string;
  readonly brand: string;
  readonly border: string;
  readonly cyan: string;
  readonly magenta: string;
  readonly green: string;
  readonly yellow: string;
  readonly red: string;
  readonly blue: string;
  readonly gray: string;
  readonly bgAlert: string;
}

interface ThemeStops {
  readonly accent: Rgb;
  readonly brand: Rgb;
  readonly border: Rgb;
  readonly cyan: Rgb;
  readonly magenta: Rgb;
  readonly green: Rgb;
  readonly yellow: Rgb;
  readonly red: Rgb;
  readonly blue: Rgb;
  readonly gray: Rgb;
  readonly graphTop: Rgb;
  readonly graphMid: Rgb;
  readonly graphBot: Rgb;
  readonly failTop: Rgb;
  readonly failBot: Rgb;
}

const THEME_STOPS: Readonly<Record<TopTheme, ThemeStops>> = {
  cyber: {
    accent: [34, 211, 238],
    brand: [236, 72, 153],
    border: [82, 96, 122],
    cyan: [34, 211, 238],
    magenta: [217, 70, 239],
    green: [52, 211, 153],
    yellow: [251, 191, 36],
    red: [248, 113, 113],
    blue: [96, 165, 250],
    gray: [110, 122, 145],
    graphTop: [236, 72, 153],
    graphMid: [129, 140, 248],
    graphBot: [34, 211, 238],
    failTop: [248, 113, 113],
    failBot: [251, 146, 60],
  },
  tokyo: {
    accent: [122, 162, 247],
    brand: [187, 154, 247],
    border: [86, 95, 137],
    cyan: [125, 207, 255],
    magenta: [187, 154, 247],
    green: [158, 206, 106],
    yellow: [224, 175, 104],
    red: [247, 118, 142],
    blue: [122, 162, 247],
    gray: [108, 118, 156],
    graphTop: [187, 154, 247],
    graphMid: [122, 162, 247],
    graphBot: [115, 218, 202],
    failTop: [247, 118, 142],
    failBot: [255, 158, 100],
  },
  amber: {
    accent: [251, 191, 36],
    brand: [245, 158, 11],
    border: [120, 96, 54],
    cyan: [252, 211, 77],
    magenta: [251, 146, 60],
    green: [163, 230, 53],
    yellow: [250, 204, 21],
    red: [248, 113, 113],
    blue: [253, 186, 116],
    gray: [148, 128, 92],
    graphTop: [254, 240, 138],
    graphMid: [251, 191, 36],
    graphBot: [217, 119, 6],
    failTop: [239, 68, 68],
    failBot: [249, 115, 22],
  },
  mono: {
    accent: [245, 245, 245],
    brand: [255, 255, 255],
    border: [115, 115, 115],
    cyan: [229, 229, 229],
    magenta: [212, 212, 212],
    green: [212, 212, 212],
    yellow: [229, 229, 229],
    red: [255, 130, 130],
    blue: [200, 200, 200],
    gray: [130, 130, 130],
    graphTop: [255, 255, 255],
    graphMid: [195, 195, 195],
    graphBot: [125, 125, 125],
    failTop: [255, 130, 130],
    failBot: [190, 100, 100],
  },
};

const PLAIN_PALETTE: Palette = {
  reset: '',
  bold: '',
  dim: '',
  inverse: '',
  accent: '',
  brand: '',
  border: '',
  cyan: '',
  magenta: '',
  green: '',
  yellow: '',
  red: '',
  blue: '',
  gray: '',
  bgAlert: '',
};

export function fgRgb(rgb: Rgb): string {
  return `\x1b[38;2;${rgb[0]};${rgb[1]};${rgb[2]}m`;
}

export function lerpRgb(a: Rgb, b: Rgb, t: number): Rgb {
  const c = Number.isFinite(t) ? Math.max(0, Math.min(1, t)) : 0;
  return [
    Math.round(a[0] + (b[0] - a[0]) * c),
    Math.round(a[1] + (b[1] - a[1]) * c),
    Math.round(a[2] + (b[2] - a[2]) * c),
  ];
}

export function createThemePalette(theme: TopTheme, color: boolean): Palette {
  if (!color) return PLAIN_PALETTE;
  const s = THEME_STOPS[theme];
  return {
    reset: '\x1b[0m',
    bold: '\x1b[1m',
    dim: '\x1b[2m',
    inverse: '\x1b[7m',
    accent: fgRgb(s.accent),
    brand: fgRgb(s.brand),
    border: fgRgb(s.border),
    cyan: fgRgb(s.cyan),
    magenta: fgRgb(s.magenta),
    green: fgRgb(s.green),
    yellow: fgRgb(s.yellow),
    red: fgRgb(s.red),
    blue: fgRgb(s.blue),
    gray: fgRgb(s.gray),
    bgAlert: '\x1b[41;97m',
  };
}

/** Vertical RGB gradient stop for Braille throughput/failure rows (0 = top peak, 1 = bottom). */
export function graphRowColor(
  theme: TopTheme,
  rowRatio: number,
  variant: 'primary' | 'fail'
): string {
  const s = THEME_STOPS[theme];
  const t = Number.isFinite(rowRatio) ? Math.max(0, Math.min(1, rowRatio)) : 0;
  if (variant === 'fail') return fgRgb(lerpRgb(s.failTop, s.failBot, t));
  if (t < 0.5) return fgRgb(lerpRgb(s.graphTop, s.graphMid, t * 2));
  return fgRgb(lerpRgb(s.graphMid, s.graphBot, (t - 0.5) * 2));
}

/** Heat-gradient color for horizontal load/memory bars (0 = cool, 1 = hot). */
export function heatColor(theme: TopTheme, ratio: number, color: boolean): string {
  if (!color) return '';
  const s = THEME_STOPS[theme];
  const t = Number.isFinite(ratio) ? Math.max(0, Math.min(1, ratio)) : 0;
  if (t < 0.5) return fgRgb(lerpRgb(s.green, s.yellow, t * 2));
  return fgRgb(lerpRgb(s.yellow, s.red, (t - 0.5) * 2));
}

export function parseTheme(raw: string): TopTheme | null {
  const normalized = raw.trim().toLowerCase() as TopTheme;
  return TOP_THEMES.includes(normalized) ? normalized : null;
}

export function nextTheme(current: TopTheme): TopTheme {
  return TOP_THEMES[(TOP_THEMES.indexOf(current) + 1) % TOP_THEMES.length];
}
