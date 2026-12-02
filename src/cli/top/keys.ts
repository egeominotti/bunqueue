/** Raw terminal key sequence decoder for `bunqueue top`. */

import type { KeyEvent } from './types';

const CSI_SINGLE: Readonly<Record<string, KeyEvent>> = {
  A: { name: 'up' },
  B: { name: 'down' },
  C: { name: 'right' },
  D: { name: 'left' },
  H: { name: 'home' },
  F: { name: 'end' },
  Z: { name: 'shift-tab' },
};

const CSI_TILDE: Readonly<Record<string, KeyEvent>> = {
  '1~': { name: 'home' },
  '4~': { name: 'end' },
  '5~': { name: 'pageup' },
  '6~': { name: 'pagedown' },
  '7~': { name: 'home' },
  '8~': { name: 'end' },
};

const SS3_MAP: Readonly<Record<string, KeyEvent>> = {
  A: { name: 'up' },
  B: { name: 'down' },
  C: { name: 'right' },
  D: { name: 'left' },
  H: { name: 'home' },
  F: { name: 'end' },
};

/** Decode raw terminal stdin bytes into structured KeyEvents without leaking unrecognized escapes. */
export function parseKeyChunk(chunk: string): KeyEvent[] {
  const events: KeyEvent[] = [];
  let i = 0;
  while (i < chunk.length) {
    const ch = chunk[i];
    if (ch === '\x03') {
      events.push({ name: 'ctrl-c' });
      i += 1;
    } else if (ch === '\x0c') {
      events.push({ name: 'ctrl-l' });
      i += 1;
    } else if (ch === '\r' || ch === '\n') {
      events.push({ name: 'enter' });
      i += 1;
    } else if (ch === '\t') {
      events.push({ name: 'tab' });
      i += 1;
    } else if (ch === '\x7f' || ch === '\x08') {
      events.push({ name: 'backspace' });
      i += 1;
    } else if (ch === ' ') {
      events.push({ name: 'space' });
      i += 1;
    } else if (ch === '\x1b') {
      const next = chunk[i + 1];
      if (next === undefined) {
        events.push({ name: 'escape' });
        i += 1;
      } else if (next === '[') {
        let j = i + 2;
        while (j < chunk.length && chunk.charCodeAt(j) >= 0x20 && chunk.charCodeAt(j) <= 0x3f) {
          j += 1;
        }
        if (j < chunk.length && chunk.charCodeAt(j) >= 0x40 && chunk.charCodeAt(j) <= 0x7e) {
          const body = chunk.slice(i + 2, j + 1);
          const mapped = CSI_SINGLE[body] ?? CSI_TILDE[body];
          if (mapped) events.push(mapped);
          i = j + 1;
        } else {
          i = chunk.length;
        }
      } else if (next === 'O' && i + 2 < chunk.length) {
        const mapped = SS3_MAP[chunk[i + 2]];
        if (mapped) events.push(mapped);
        i += 3;
      } else if (next === '\x1b') {
        events.push({ name: 'escape' });
        i += 2;
      } else {
        // Alt+key or unrecognized 2-byte escape sequence: consume cleanly without firing bare hotkeys.
        i += 2;
      }
    } else {
      const cp = chunk.codePointAt(i) ?? 0;
      const step = cp > 0xffff ? 2 : 1;
      if (cp >= 0x20 && (cp < 0x7f || cp > 0x9f)) {
        events.push({ name: 'char', char: chunk.slice(i, i + step) });
      }
      i += step;
    }
  }
  return events;
}
