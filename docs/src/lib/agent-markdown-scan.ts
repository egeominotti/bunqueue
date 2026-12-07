/**
 * Balanced multiline JSX tag and attribute expression scanners used by
 * `agent-markdown-jsx.ts` and `agent-markdown.ts`.
 */

export interface ScannedTag {
  indent: string;
  tag: string;
  attrs: string;
  selfClose: boolean;
  endIndex: number;
}

/**
 * Scans an opening or self-closing JSX/HTML tag starting at `source[startIndex]`,
 * tracking nested `{...}` expressions and quoted strings across any number of lines.
 * Returns null if the line is not a standalone opening/self-closing tag (for example
 * `<h2>Title</h2>` or `<Aside>Inline</Aside>`).
 */
export function scanOpeningTag(source: string[], startIndex: number): ScannedTag | null {
  const first = source[startIndex];
  const head = /^(\s*)<([A-Za-z][A-Za-z0-9]*)(?=[\s/>]|$)/.exec(first);
  if (!head) return null;

  const indent = head[1];
  const tag = head[2];
  let quote: '"' | "'" | '`' | null = null;
  let escape = false;
  let braceDepth = 0;
  let lineIdx = startIndex;
  let col = head[0].length;
  let attrs = '';

  while (lineIdx < source.length) {
    const line = source[lineIdx];
    for (; col < line.length; col++) {
      const ch = line[col];
      if (quote) {
        attrs += ch;
        if (escape) escape = false;
        else if (ch === '\\') escape = true;
        else if (ch === quote) quote = null;
        continue;
      }
      if (ch === '"' || ch === "'" || ch === '`') {
        quote = ch;
        attrs += ch;
        continue;
      }
      if (ch === '{') {
        braceDepth++;
        attrs += ch;
        continue;
      }
      if (ch === '}' && braceDepth > 0) {
        braceDepth--;
        attrs += ch;
        continue;
      }
      if (ch === '>' && braceDepth === 0) {
        if (line.slice(col + 1).trim() !== '') return null;
        const trimmed = attrs.trimEnd();
        const selfClose = trimmed.endsWith('/');
        return {
          indent,
          tag,
          attrs: selfClose ? trimmed.slice(0, -1).trimEnd() : trimmed,
          selfClose,
          endIndex: lineIdx,
        };
      }
      attrs += ch;
    }
    lineIdx++;
    col = 0;
    attrs += '\n';
  }

  return null;
}

/** Extracts a named string attribute (`name="..."`, `name='...'`, or `name={'...'}`), skipping quoted values. */
export function extractStringProp(attrs: string, name: string): string | undefined {
  let i = 0;
  const len = attrs.length;
  while (i < len) {
    while (i < len && /\s/.test(attrs[i])) i++;
    if (i >= len) break;
    const keyStart = i;
    while (i < len && /[\w:-]/.test(attrs[i])) i++;
    const key = attrs.slice(keyStart, i);
    while (i < len && /\s/.test(attrs[i])) i++;
    if (attrs[i] !== '=') {
      if (i === keyStart) i++;
      continue;
    }
    i++;
    while (i < len && /\s/.test(attrs[i])) i++;
    if (i >= len) break;
    let value: string | undefined;
    if (attrs[i] === '"' || attrs[i] === "'") {
      const q = attrs[i++];
      const valStart = i;
      while (i < len && attrs[i] !== q) {
        if (attrs[i] === '\\' && i + 1 < len) i += 2;
        else i++;
      }
      value = attrs.slice(valStart, i);
      if (i < len) i++;
    } else if (attrs[i] === '{') {
      let depth = 1;
      let q: '"' | "'" | '`' | null = null;
      let esc = false;
      const braceStart = ++i;
      while (i < len && depth > 0) {
        const ch = attrs[i++];
        if (q) {
          if (esc) esc = false;
          else if (ch === '\\') esc = true;
          else if (ch === q) q = null;
        } else if (ch === '"' || ch === "'" || ch === '`') q = ch;
        else if (ch === '{') depth++;
        else if (ch === '}') depth--;
      }
      const inner = attrs.slice(braceStart, i - 1).trim();
      const lit = /^(?:"([^"]*)"|'([^']*)')$/.exec(inner);
      value = lit?.[1] ?? lit?.[2];
    }
    if (key === name && value !== undefined) return value;
  }
  return undefined;
}

/** Extracts the raw balanced `{...}` expression body for a named JSX prop. */
export function extractBracedProp(attrs: string, name: string): string | undefined {
  const re = new RegExp(`\\b${name}\\s*=\\s*\\{`);
  const match = re.exec(attrs);
  if (!match) return undefined;
  let depth = 1;
  let quote: '"' | "'" | '`' | null = null;
  let escape = false;
  const start = match.index + match[0].length;
  for (let i = start; i < attrs.length; i++) {
    const ch = attrs[i];
    if (quote) {
      if (escape) escape = false;
      else if (ch === '\\') escape = true;
      else if (ch === quote) quote = null;
      continue;
    }
    if (ch === '"' || ch === "'" || ch === '`') {
      quote = ch;
      continue;
    }
    if (ch === '{') depth++;
    else if (ch === '}') {
      depth--;
      if (depth === 0) return attrs.slice(start, i);
    }
  }
  return undefined;
}

/** Scans JS string literals inside a slice (e.g. `['a', 'b']`) unescaping common escapes. */
export function scanStringLiterals(expr: string): string[] {
  const out: string[] = [];
  let i = 0;
  while (i < expr.length) {
    const ch = expr[i];
    if (ch !== "'" && ch !== '"') {
      i++;
      continue;
    }
    const q = ch;
    i++;
    let buf = '';
    while (i < expr.length && expr[i] !== q) {
      if (expr[i] === '\\' && i + 1 < expr.length) {
        buf += expr[i + 1];
        i += 2;
      } else {
        buf += expr[i];
        i++;
      }
    }
    i++;
    out.push(buf);
  }
  return out;
}

/** Extracts top-level `{ ... }` object slices inside a JS array expression. */
export function scanTopLevelObjects(expr: string): string[] {
  const out: string[] = [];
  let quote: '"' | "'" | '`' | null = null;
  let escape = false;
  let depth = 0;
  let objStart = -1;

  for (let i = 0; i < expr.length; i++) {
    const ch = expr[i];
    if (quote) {
      if (escape) escape = false;
      else if (ch === '\\') escape = true;
      else if (ch === quote) quote = null;
      continue;
    }
    if (ch === '"' || ch === "'" || ch === '`') {
      quote = ch;
      continue;
    }
    if (ch === '{') {
      if (depth === 0) objStart = i;
      depth++;
    } else if (ch === '}' && depth > 0) {
      depth--;
      if (depth === 0 && objStart >= 0) {
        out.push(expr.slice(objStart, i + 1));
        objStart = -1;
      }
    }
  }
  return out;
}

export function extractObjectStringField(obj: string, field: string): string | undefined {
  const re = new RegExp(`\\b${field}\\s*:\\s*(?:'((?:\\\\.|[^'])*)'|"((?:\\\\.|[^"])*)")`);
  const m = re.exec(obj);
  const raw = m?.[1] ?? m?.[2];
  return raw?.replace(/\\(['"\\])/g, '$1');
}
