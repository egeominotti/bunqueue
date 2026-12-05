import { DOC_ISO_DIAGRAMS, type DocIsoId } from '../data/isoDiagrams';
import { renderBenchTableMarkdown } from './benchMarkdown';

/**
 * Balanced multiline JSX tag scanner and Markdown renderers for documentation
 * diagram/card primitives used by `toAgentMarkdown()`.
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
        if (escape) {
          escape = false;
        } else if (ch === '\\') {
          escape = true;
        } else if (ch === quote) {
          quote = null;
        }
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

/** Extracts a named string attribute (`name="..."`, `name='...'`, or `name={'...'}`). */
export function extractStringProp(attrs: string, name: string): string | undefined {
  const re = new RegExp(
    `\\b${name}\\s*=\\s*(?:"([^"]*)"|'([^']*)'|\\{\\s*(?:"([^"]*)"|'([^']*)')\\s*\\})`
  );
  const match = re.exec(attrs);
  return match?.slice(1).find((value) => value !== undefined);
}

/** Extracts the raw balanced `{...}` expression body for a named JSX prop. */
function extractBracedProp(attrs: string, name: string): string | undefined {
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
function scanStringLiterals(expr: string): string[] {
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
function scanTopLevelObjects(expr: string): string[] {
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

function extractObjectStringField(obj: string, field: string): string | undefined {
  const re = new RegExp(`\\b${field}\\s*:\\s*(?:'((?:\\\\.|[^'])*)'|"((?:\\\\.|[^"])*)")`);
  const m = re.exec(obj);
  const raw = m?.[1] ?? m?.[2];
  return raw?.replace(/\\(['"\\])/g, '$1');
}

const DIAGRAM_TAGS = new Set([
  'ArchDiagram',
  'FlowDiagram',
  'StateDiagram',
  'SequenceDiagram',
  'MetricBars',
  'K8sIsoDiagram',
  'OpsIsoDiagram',
  'DocIsoDiagram',
  'BenchIsoDiagram',
  'BenchIsoChart',
  'BenchMetricBars',
  'BenchScorecard',
]);

function plainDiagramText(value: string): string {
  return value
    .replace(/<[^>]+>/g, '')
    .replace(/&#(\d+);/g, (_m, dec) => String.fromCharCode(Number(dec)))
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#39;|&apos;/g, "'");
}

/** Renders self-closing docs primitives (`TldrCard`, `DecisionGrid`, 2D diagrams) to Markdown. */
export function renderPrimitiveSelfClosing(
  tag: string,
  attrs: string,
  indent: string
): string[] | null {
  if (tag === 'TldrCard') {
    const title = extractStringProp(attrs, 'title') ?? 'In 30 seconds';
    const itemsExpr = extractBracedProp(attrs, 'items');
    const items = itemsExpr ? scanStringLiterals(itemsExpr) : [];
    if (!items.length) return null;
    return ['', `${indent}**${title}**`, '', ...items.map((item) => `${indent}- ${item}`), ''];
  }

  if (tag === 'DecisionGrid') {
    const cardsExpr = extractBracedProp(attrs, 'cards') ?? extractBracedProp(attrs, 'items');
    const objects = cardsExpr ? scanTopLevelObjects(cardsExpr) : [];
    const lines = objects
      .map((obj) => {
        const title = extractObjectStringField(obj, 'title');
        const summary =
          extractObjectStringField(obj, 'summary') ?? extractObjectStringField(obj, 'description');
        const href = extractObjectStringField(obj, 'href');
        if (!title) return null;
        const heading = href ? `[${title}](${href})` : `**${title}**`;
        return `${indent}- ${heading}${summary ? `: ${summary}` : ''}`;
      })
      .filter((line): line is string => line !== null);
    return lines.length ? ['', ...lines, ''] : null;
  }

  if (tag === 'BenchCompareTable') {
    const mode = extractStringProp(attrs, 'mode') ?? 'memory';
    return renderBenchTableMarkdown(mode, indent);
  }

  if (DIAGRAM_TAGS.has(tag)) {
    let title = extractStringProp(attrs, 'title');
    let caption = extractStringProp(attrs, 'caption');
    if (tag === 'DocIsoDiagram') {
      const id = extractStringProp(attrs, 'id') as DocIsoId | undefined;
      const spec = id ? DOC_ISO_DIAGRAMS[id] : undefined;
      if (spec) {
        title = title ?? spec.title;
        caption = caption ?? spec.caption;
      }
    }
    const cleanTitle = title ? plainDiagramText(title) : undefined;
    const cleanCaption = caption ? plainDiagramText(caption) : undefined;
    const label = tag.replace(/([a-z])([A-Z])/g, '$1 $2').toLowerCase();
    const parts = [cleanTitle ? `Interactive ${label}: ${cleanTitle}` : `Interactive ${label}`];
    if (cleanCaption) parts.push(cleanCaption.replace(/\.$/, ''));
    parts.push('open the HTML page to view it.');
    return ['', `${indent}*[${parts.join(' - ')}]*`, ''];
  }

  return null;
}
