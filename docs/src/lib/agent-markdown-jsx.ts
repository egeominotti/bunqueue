import apiVersions from '../data/apiVersions.json';
import { DOC_ISO_DIAGRAMS, type DocIsoId } from '../data/isoDiagrams';
import {
  extractBracedProp,
  extractObjectStringField,
  extractStringProp,
  scanOpeningTag,
  scanStringLiterals,
  scanTopLevelObjects,
  type ScannedTag,
} from './agent-markdown-scan';
import { renderBenchTableMarkdown } from './benchMarkdown';

export { extractStringProp, scanOpeningTag, type ScannedTag };

/**
 * Markdown renderers for documentation diagram/card primitives used by `toAgentMarkdown()`.
 */

const DIAGRAM_TAGS = new Set([
  'ArchDiagram',
  'FlowDiagram',
  'StateDiagram',
  'SequenceDiagram',
  'K8sIsoDiagram',
  'OpsIsoDiagram',
  'DocIsoDiagram',
  'BenchIsoDiagram',
  'BenchIsoChart',
  'BenchMetricBars',
  'BenchScorecard',
]);

function escapeTableCell(value: string): string {
  return plainDiagramText(value).replace(/\|/g, '\\|').replace(/\s+/g, ' ').trim();
}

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

function renderMetricBars(attrs: string, indent: string): string[] | null {
  const title = extractStringProp(attrs, 'title');
  const unit = extractStringProp(attrs, 'unit');
  const caption = extractStringProp(attrs, 'caption');
  const rowsExpr = extractBracedProp(attrs, 'rows');
  const objects = rowsExpr ? scanTopLevelObjects(rowsExpr) : [];
  const parsedRows = objects
    .map((obj) => ({
      label: extractObjectStringField(obj, 'label'),
      display: extractObjectStringField(obj, 'display'),
      sub: extractObjectStringField(obj, 'sub') ?? extractObjectStringField(obj, 'note'),
    }))
    .filter((r): r is { label: string; display: string; sub: string | undefined } =>
      Boolean(r.label && r.display)
    );
  if (!parsedRows.length) return null;
  const hasSub = parsedRows.some((r) => Boolean(r.sub));
  const lines: string[] = [''];
  if (title) {
    lines.push(
      `${indent}**${plainDiagramText(title)}${unit ? ` (${plainDiagramText(unit)})` : ''}**`,
      ''
    );
  }
  lines.push(
    hasSub ? `${indent}| Metric | Value | Detail |` : `${indent}| Metric | Value |`,
    hasSub ? `${indent}|---|---|---|` : `${indent}|---|---|`
  );
  for (const r of parsedRows) {
    lines.push(
      hasSub
        ? `${indent}| ${escapeTableCell(r.label)} | ${escapeTableCell(r.display)} | ${escapeTableCell(r.sub ?? '')} |`
        : `${indent}| ${escapeTableCell(r.label)} | ${escapeTableCell(r.display)} |`
    );
  }
  if (caption) lines.push('', `${indent}*${plainDiagramText(caption)}*`);
  lines.push('');
  return lines;
}

/** Renders self-closing docs primitives (`TldrCard`, `DecisionGrid`, `MetricBars`, 2D diagrams) to Markdown. */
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

  if (tag === 'ApiVersionsList') {
    const { versions, current } = apiVersions;
    return [
      '',
      ...versions.map((v) => {
        const label = v === 'dev' ? 'dev (unreleased)' : v;
        const suffix = v === current ? ' (current)' : '';
        return `${indent}- [${label}](/reference/${v}/)${suffix}`;
      }),
      '',
    ];
  }

  if (tag === 'MetricBars') return renderMetricBars(attrs, indent);

  if (tag === 'DecisionGrid') {
    const cardsExpr = extractBracedProp(attrs, 'cards') ?? extractBracedProp(attrs, 'items');
    const objects = cardsExpr ? scanTopLevelObjects(cardsExpr) : [];
    const lines = objects
      .map((obj) => {
        const title = extractObjectStringField(obj, 'title');
        const summary =
          extractObjectStringField(obj, 'summary') ?? extractObjectStringField(obj, 'description');
        const bestFor = extractObjectStringField(obj, 'bestFor');
        const avoidWhen = extractObjectStringField(obj, 'avoidWhen');
        const href = extractObjectStringField(obj, 'href');
        if (!title) return null;
        const heading = href ? `[${title}](${href})` : `**${title}**`;
        const details: string[] = [];
        if (summary) details.push(summary);
        if (bestFor) details.push(`Best for: ${bestFor}`);
        if (avoidWhen) details.push(`Skip if: ${avoidWhen}`);
        return `${indent}- ${heading}${details.length ? `: ${details.join(' ')}` : ''}`;
      })
      .filter((line): line is string => line !== null);
    return lines.length ? ['', ...lines, ''] : null;
  }

  if (tag === 'BenchCompareTable') {
    return renderBenchTableMarkdown(extractStringProp(attrs, 'mode') ?? 'memory', indent);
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
