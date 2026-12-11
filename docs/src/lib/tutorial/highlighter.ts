import type { HighlightToken, HighlightTokenKind } from './types';

export interface CodeTok {
  kind: 'ws' | 'comment' | 'str' | 'ident' | 'op';
  text: string;
}

const KEYWORDS = new Set(
  'import export from const let var async await function return new if else for of in while do switch case default break continue try catch finally throw class extends implements type interface as true false null undefined void typeof instanceof'.split(
    ' '
  )
);
const BUILTIN_TYPES = new Set(
  'string number boolean unknown any never object bigint symbol Promise Record Array Map Set Error Date Queue Worker QueueEvents Bunqueue FlowProducer UnrecoverableError Workflow Engine Job'.split(
    ' '
  )
);
const TYPE_ARG_BAD = new Set([';', '&&', '||', '===', '!==', '==', '!=']);
const TOK_RE =
  /\/\/[^\n]*|\/\*[\s\S]*?\*\/|'(?:\\[\s\S]|[^'\\])*'|"(?:\\[\s\S]|[^"\\])*"|`(?:\\[\s\S]|[^`\\])*`|\b0x[\da-fA-F_]+\b|\b\d[\d_]*(?:\.[\d_]+)?(?:[eE][+-]?\d+)?\b|[A-Za-z_$][\w$]*|===|!==|\.\.\.|=>|==|!=|<=|>=|&&|\|\||\?\?|\?\.|\s+|./g;

export function tokenizeTs(code: string): CodeTok[] {
  const out: CodeTok[] = [];
  for (const m of code.matchAll(TOK_RE)) {
    const t = m[0];
    const c = t[0]!;
    const kind: CodeTok['kind'] =
      t.startsWith('//') || t.startsWith('/*')
        ? 'comment'
        : c === "'" || c === '"' || c === '`'
          ? 'str'
          : /\s/.test(c)
            ? 'ws'
            : /[A-Za-z_$]/.test(c)
              ? 'ident'
              : 'op';
    out.push({ kind, text: t });
  }
  return out;
}

export const nextSig = (toks: CodeTok[], i: number): number => {
  while (i < toks.length && (toks[i]!.kind === 'ws' || toks[i]!.kind === 'comment')) i++;
  return i;
};

export const prevSig = (toks: CodeTok[], i: number): number => {
  while (i >= 0 && (toks[i]!.kind === 'ws' || toks[i]!.kind === 'comment')) i--;
  return i;
};

export const matchClose = (toks: CodeTok[], open: number, l: string, r: string): number => {
  for (let i = open, d = 0; i < toks.length; i++) {
    if (toks[i]!.kind === 'str' || toks[i]!.kind === 'comment') continue;
    if (toks[i]!.text === l) d++;
    else if (toks[i]!.text === r && --d === 0) return i;
  }
  return -1;
};

export function skipType(toks: CodeTok[], i: number, stops: Set<string>, nl = false): number {
  let a = 0;
  let p = 0;
  let b = 0;
  let k = 0;
  for (; i < toks.length; i++) {
    const tok = toks[i]!;
    if (tok.kind === 'ws') {
      if (nl && !a && !p && !b && !k && tok.text.includes('\n')) return i;
      continue;
    }
    if (tok.kind === 'comment' || tok.kind === 'str') continue;
    const t = tok.text;
    if (!a && !p && !b && !k && stops.has(t)) return i;
    if (t === '<') a++;
    else if (t === '>' && a > 0) a--;
    else if (t === '(') p++;
    else if (t === ')' && p > 0) p--;
    else if (t === '{') b++;
    else if (t === '}' && b > 0) b--;
    else if (t === '[') k++;
    else if (t === ']' && k > 0) k--;
  }
  return i;
}

export function matchTypeArgs(toks: CodeTok[], lt: number): number {
  for (let i = lt, a = 0, n = 0; i < toks.length; i++) {
    const tok = toks[i]!;
    if (tok.kind === 'str' || tok.kind === 'comment') continue;
    const t = tok.text;
    if (a === 1 && n === 0 && TYPE_ARG_BAD.has(t)) return -1;
    if (t === '<') a++;
    else if (t === '>' && --a === 0) return i;
    else if ('({['.includes(t)) n++;
    else if (')}]'.includes(t) && n > 0) n--;
  }
  return -1;
}

export function instrumentLoops(js: string): string {
  const toks = tokenizeTs(js);
  const out: string[] = [];
  let pendingDo = 0;
  for (let i = 0; i < toks.length;) {
    const t = toks[i]!;
    if (t.kind === 'ident' && t.text === 'do' && toks[nextSig(toks, i + 1)]?.text === '{') {
      const b = nextSig(toks, i + 1);
      for (let k = i; k <= b; k++) out.push(toks[k]!.text);
      out.push(' __bqTick(); ');
      pendingDo++;
      i = b + 1;
      continue;
    }
    if (t.kind === 'ident' && (t.text === 'while' || t.text === 'for')) {
      if (t.text === 'while' && toks[prevSig(toks, i - 1)]?.text === '}' && pendingDo > 0) {
        pendingDo--;
        out.push(t.text);
        i++;
        continue;
      }
      let open = nextSig(toks, i + 1);
      if (t.text === 'for' && toks[open]?.text === 'await') open = nextSig(toks, open + 1);
      const close = toks[open]?.text === '(' ? matchClose(toks, open, '(', ')') : -1;
      const body = close >= 0 ? nextSig(toks, close + 1) : -1;
      if (body >= 0) {
        if (toks[body]?.text === '{' || toks[body]?.text === ';') {
          const end = toks[body]!.text === '{' ? body : body - 1;
          for (let k = i; k <= end; k++) out.push(toks[k]!.text);
          out.push(toks[body]!.text === '{' ? ' __bqTick(); ' : '{ __bqTick(); }');
          i = body + 1;
          continue;
        }
        let sEnd = body;
        let d = 0;
        for (; sEnd < toks.length; sEnd++) {
          const tx = toks[sEnd]!.text;
          if (tx === '(' || tx === '[' || tx === '{') d++;
          else if (tx === ')' || tx === ']' || tx === '}') d = Math.max(0, d - 1);
          else if (d === 0 && tx === ';') break;
        }
        for (let k = i; k < body; k++) out.push(toks[k]!.text);
        out.push('{ __bqTick(); ');
        for (let k = body; k <= Math.min(sEnd, toks.length - 1); k++) out.push(toks[k]!.text);
        out.push(' }');
        i = sEnd + 1;
        continue;
      }
    }
    out.push(t.text);
    i++;
  }
  return out.join('');
}

export function highlightTypeScript(code: string): HighlightToken[][] {
  const lines: HighlightToken[][] = [[]];
  const toks = tokenizeTs(code);
  for (let i = 0; i < toks.length; i++) {
    const tok = toks[i]!;
    let kind: HighlightTokenKind = 'plain';
    if (tok.kind === 'comment') kind = 'comment';
    else if (tok.kind === 'str') kind = 'string';
    else if (tok.kind === 'ident') {
      const c0 = tok.text[0]!;
      const nx = toks[i + 1]?.kind === 'ws' ? toks[i + 2] : toks[i + 1];
      if (KEYWORDS.has(tok.text)) kind = 'keyword';
      else if (BUILTIN_TYPES.has(tok.text) || (c0 >= 'A' && c0 <= 'Z')) kind = 'type';
      else if (nx?.text === '(') kind = 'fn';
    } else if (tok.kind === 'op') {
      if (/^\d/.test(tok.text)) kind = 'number';
      else if (/^[=+\-*/%<>!&|?:.]+$/.test(tok.text) && tok.text !== '.') kind = 'op';
    }
    const parts = tok.text.split('\n');
    for (let p = 0; p < parts.length; p++) {
      if (p > 0) lines.push([]);
      const seg = parts[p] ?? '';
      if (!seg) continue;
      const line = lines[lines.length - 1]!;
      const last = line[line.length - 1];
      if (last && last.kind === kind) last.text += seg;
      else line.push({ kind, text: seg });
    }
  }
  return lines;
}

export const tsTools = {
  tokenizeTs,
  nextSig,
  prevSig,
  matchClose,
  skipType,
  matchTypeArgs,
  instrumentLoops,
};
