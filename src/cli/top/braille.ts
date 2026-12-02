/**
 * High-resolution 2x4 subpixel Unicode Braille area charts and stacked bars for `bunqueue top`.
 * Each character cell encodes 2 horizontal time columns x 4 vertical height levels (U+2800..U+28FF).
 */

import { type Palette, graphRowColor, heatColor } from './themes';
import type { TopTheme } from './types';

// Braille dot bit masks indexed by sub-row (0 = top, 3 = bottom) for left and right dot columns.
const LEFT_BITS = [0x01, 0x02, 0x04, 0x40] as const;
const RIGHT_BITS = [0x08, 0x10, 0x20, 0x80] as const;

function resampleTail(values: readonly number[], slots: number): number[] {
  if (slots <= 0) return [];
  const slice = values.slice(-slots);
  const pad = Math.max(0, slots - slice.length);
  const out = new Array<number>(slots).fill(0);
  for (let i = 0; i < slice.length; i++) {
    const v = slice[i];
    out[pad + i] = Number.isFinite(v) && v > 0 ? v : 0;
  }
  return out;
}

/**
 * Render a `height`-row x `width`-column Braille area graph of `primary` (e.g. push/done rate)
 * with optional `fail` spike overlay colored distinctly when failures occur.
 */
export function renderBrailleChart(
  primary: readonly number[],
  fail: readonly number[],
  width: number,
  height: number,
  color: boolean,
  theme: TopTheme
): string[] {
  if (width <= 0 || height <= 0) return [];
  const subCols = width * 2;
  const subRows = height * 4;
  const pVals = resampleTail(primary, subCols);
  const fVals = resampleTail(fail, subCols);

  let maxVal = 0;
  for (let i = 0; i < subCols; i++) {
    if (pVals[i] > maxVal) maxVal = pVals[i];
    if (fVals[i] > maxVal) maxVal = fVals[i];
  }
  const scale = maxVal > 0 ? maxVal : 1;

  const pHeights = pVals.map((v) =>
    v <= 0 ? 0 : Math.max(1, Math.min(subRows, Math.round((v / scale) * subRows)))
  );
  const fHeights = fVals.map((v) =>
    v <= 0 ? 0 : Math.max(1, Math.min(subRows, Math.round((v / scale) * subRows)))
  );

  const lines: string[] = [];
  for (let row = 0; row < height; row++) {
    const rowTopSub = row * 4;
    const rowRatio = height === 1 ? 0.5 : row / (height - 1);
    const primaryAnsi = color ? graphRowColor(theme, rowRatio, 'primary') : '';
    const failAnsi = color ? graphRowColor(theme, rowRatio, 'fail') : '';
    const baseAnsi = color ? '\x1b[2m' : '';
    const reset = color ? '\x1b[0m' : '';

    let line = '';
    for (let col = 0; col < width; col++) {
      const li = col * 2;
      const ri = li + 1;
      let mask = 0;
      let isFailCell = false;

      for (let dr = 0; dr < 4; dr++) {
        // Vertical pixel index from bottom (0 = bottom-most dot, subRows - 1 = top-most dot)
        const fromBottom = subRows - 1 - (rowTopSub + dr);
        if (fromBottom < pHeights[li]) mask |= LEFT_BITS[dr];
        if (fromBottom < pHeights[ri]) mask |= RIGHT_BITS[dr];
        if (fromBottom < fHeights[li]) {
          mask |= LEFT_BITS[dr];
          isFailCell = true;
        }
        if (fromBottom < fHeights[ri]) {
          mask |= RIGHT_BITS[dr];
          isFailCell = true;
        }
      }

      // Subtle dotted baseline on bottom row when series is idle
      const idleBaseline = mask === 0 && row === height - 1;
      const glyph = String.fromCharCode(
        0x2800 + (idleBaseline ? LEFT_BITS[3] | RIGHT_BITS[3] : mask)
      );

      if (!color) {
        line += glyph;
      } else if (idleBaseline) {
        line += `${baseAnsi}${glyph}${reset}`;
      } else if (mask === 0) {
        line += glyph;
      } else {
        line += `${isFailCell ? failAnsi : primaryAnsi}${glyph}${reset}`;
      }
    }
    lines.push(line);
  }
  return lines;
}

/** Render a smooth heat-gradient horizontal bar of exact `width` columns. */
export function renderHeatBar(
  ratio: number,
  width: number,
  theme: TopTheme,
  color: boolean
): string {
  if (width <= 0) return '';
  const clamped = Math.max(0, Math.min(1, Number.isFinite(ratio) ? ratio : 0));
  const filled = Math.round(clamped * width);
  if (!color) return `${'█'.repeat(filled)}${'░'.repeat(width - filled)}`;
  let out = '';
  for (let i = 0; i < filled; i++) {
    out += `${heatColor(theme, width <= 1 ? clamped : i / (width - 1), true)}█`;
  }
  if (filled < width) out += `\x1b[2m${'░'.repeat(width - filled)}`;
  return `${out}\x1b[0m`;
}

/** Render a proportional multi-segment stacked horizontal bar of exact `width` columns. */
export function renderStackedBar(
  segments: readonly { readonly value: number; readonly color: string }[],
  width: number,
  p: Palette
): string {
  if (width <= 0) return '';
  const nonZero = segments.filter((s) => Number.isFinite(s.value) && s.value > 0);
  const total = nonZero.reduce((sum, s) => sum + s.value, 0);
  if (total <= 0) return `${p.dim}${'░'.repeat(width)}${p.reset}`;

  let remaining = width;
  let out = '';
  nonZero.forEach((seg, idx) => {
    const share =
      idx === nonZero.length - 1
        ? remaining
        : Math.min(remaining, Math.max(1, Math.round((seg.value / total) * width)));
    remaining -= share;
    if (share > 0) out += `${seg.color}${'█'.repeat(share)}${p.reset}`;
  });
  if (remaining > 0) out += `${p.dim}${'░'.repeat(remaining)}${p.reset}`;
  return out;
}
