import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { rehypeTableLabels } from '../docs/src/lib/rehypeTableLabels';

interface Node {
  type: string;
  tagName?: string;
  value?: string;
  properties?: Record<string, unknown>;
  children?: Node[];
}

const el = (
  tagName: string,
  children: Node[] = [],
  properties: Record<string, unknown> = {}
): Node => ({
  type: 'element',
  tagName,
  properties,
  children,
});
const text = (value: string): Node => ({ type: 'text', value });

function table(headers: string[], rows: string[][]): Node {
  return el('table', [
    el('thead', [
      el(
        'tr',
        headers.map((header) => el('th', [text(header)]))
      ),
    ]),
    el(
      'tbody',
      rows.map((row) =>
        el(
          'tr',
          row.map((cell) => el('td', [text(cell)]))
        )
      )
    ),
  ]);
}

const cells = (node: Node): Node[] =>
  node.tagName === 'td' ? [node] : (node.children ?? []).flatMap(cells);

describe('rehypeTableLabels', () => {
  test('wraps tables in docs-table-scroll, labels each cell, and keeps table roles', () => {
    const tree = el('root', [table(['Variable', 'Default'], [['TCP_PORT', '6789']])]);
    rehypeTableLabels()(tree);

    const [wrapper] = tree.children ?? [];
    expect(wrapper.tagName).toBe('div');
    expect(wrapper.properties?.className).toEqual(['docs-table-scroll']);

    const [labelled] = wrapper.children ?? [];
    expect(labelled.tagName).toBe('table');
    expect(labelled.properties?.role).toBe('table');
    expect(cells(labelled).map((td) => [td.properties?.role, td.properties?.dataLabel])).toEqual([
      ['cell', 'Variable'],
      ['cell', 'Default'],
    ]);
  });

  test('leaves long index tables as tables: no labels, so phones scroll them', () => {
    const rows = Array.from({ length: 41 }, (_, i) => [`CMD${i}`, 'description']);
    const tree = el('root', [table(['Command', 'Description'], rows)]);
    rehypeTableLabels()(tree);

    const [wrapper] = tree.children ?? [];
    expect(wrapper.tagName).toBe('div');
    expect(wrapper.properties?.className).toEqual(['docs-table-scroll']);
    expect(cells(wrapper).some((td) => td.properties?.dataLabel !== undefined)).toBe(false);
  });

  test('skips labeling tables without a header row while still wrapping for scroll', () => {
    const tree = el('root', [el('table', [el('tbody', [el('tr', [el('td', [text('x')])])])])]);
    rehypeTableLabels()(tree);

    const [wrapper] = tree.children ?? [];
    expect(wrapper.tagName).toBe('div');
    expect(wrapper.properties?.className).toEqual(['docs-table-scroll']);
    expect(cells(tree)[0].properties?.dataLabel).toBeUndefined();
  });

  test('is idempotent and skips tables inside .not-content', () => {
    const wrapped = el('root', [table(['Key'], [['val']])]);
    rehypeTableLabels()(wrapped);
    rehypeTableLabels()(wrapped);
    expect(wrapped.children?.[0]?.tagName).toBe('div');
    expect(wrapped.children?.[0]?.children?.[0]?.tagName).toBe('table');

    const widget = el('root', [
      el('div', [table(['Col'], [['cell']])], { className: ['not-content'] }),
    ]);
    rehypeTableLabels()(widget);
    expect(widget.children?.[0]?.children?.[0]?.tagName).toBe('table');
    expect(cells(widget)[0].properties?.dataLabel).toBeUndefined();
  });

  test('docs-tables.css keeps real native tables on mobile without card-stacking or .not-content leaks', () => {
    const css = readFileSync(join(import.meta.dir, '../docs/src/styles/docs-tables.css'), 'utf8');
    expect(css).not.toContain('grid-template-columns');
    expect(css).not.toContain('clip-path: inset(50%)');
    expect(css).not.toContain('content: attr(data-label)');
    expect(css).toContain('display: table');
    expect(css).toContain('overflow-x: auto');
  });
});
