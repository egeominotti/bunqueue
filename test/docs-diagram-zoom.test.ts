import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const ROOT = resolve(import.meta.dir, '..');
const ZOOM_SCRIPT = readFileSync(resolve(ROOT, 'docs/public/bq-diagram-zoom.js'), 'utf8');
const ISO_CSS = readFileSync(resolve(ROOT, 'docs/src/styles/k8s-iso.css'), 'utf8');
const BLOG_POST = readFileSync(
  resolve(ROOT, 'docs/src/content/docs/blog/cutting-memory-footprint-60-percent.md'),
  'utf8'
);

interface FakeAttr {
  name: string;
  localName: string;
  namespaceURI: string | null;
  value: string;
}

type Listener = (event: Record<string, unknown>) => void;

class FakeClassList {
  private readonly items = new Set<string>();
  constructor(initial = '') {
    this.setFromString(initial);
  }
  setFromString(value: string): void {
    this.items.clear();
    for (const part of value.split(/\s+/).filter(Boolean)) this.items.add(part);
  }
  toString(): string {
    return Array.from(this.items).join(' ');
  }
  add(...names: string[]): void {
    for (const n of names) this.items.add(n);
  }
  remove(...names: string[]): void {
    for (const n of names) this.items.delete(n);
  }
  contains(name: string): boolean {
    return this.items.has(name);
  }
  toggle(name: string, force?: boolean): boolean {
    if (force === undefined) {
      if (this.items.has(name)) {
        this.items.delete(name);
        return false;
      }
      this.items.add(name);
      return true;
    }
    if (force) this.items.add(name);
    else this.items.delete(name);
    return force;
  }
}

class FakeNode {
  readonly tagName: string;
  readonly classList: FakeClassList;
  readonly attrs = new Map<string, FakeAttr>();
  readonly listeners = new Map<string, Listener[]>();
  readonly style: Record<string, string> = {};
  childNodes: FakeNode[] = [];
  parentNode: FakeNode | null = null;
  hidden = false;
  title = '';
  type = '';
  scrollLeft = 0;
  scrollTop = 0;
  clientWidth = 1000;
  clientHeight = 700;
  rect = { left: 0, top: 0, width: 1040, height: 732 };
  open = false;
  focused = 0;
  viewBox?: { baseVal: { width: number; height: number } };
  showModalCalls = 0;
  showModalError: Error | null = null;
  disableShowModal = false;
  setPointerCaptureError: Error | null = null;
  readonly capturedPointers = new Set<number>();
  readonly releasedPointers: number[] = [];
  private _text = '';

  constructor(tagName: string, className = '', text = '') {
    this.tagName = tagName.toLowerCase();
    this.classList = new FakeClassList(className);
    this._text = text;
  }

  get className(): string {
    return this.classList.toString();
  }
  set className(val: string) {
    this.classList.setFromString(val);
  }
  get textContent(): string {
    if (this.childNodes.length === 0) return this._text;
    return this._text + this.childNodes.map((c) => c.textContent).join('');
  }
  set textContent(val: string) {
    this._text = val;
    this.childNodes = [];
  }
  get attributes(): FakeAttr[] {
    return Array.from(this.attrs.values());
  }

  setAttribute(name: string, value: string): void {
    const prev = this.attrs.get(name);
    this.attrs.set(name, {
      name,
      localName: name.includes(':') ? name.split(':')[1]! : name,
      namespaceURI: prev?.namespaceURI ?? null,
      value: String(value),
    });
  }

  setAttributeNS(ns: string | null, name: string, value: string): void {
    this.attrs.set(name, {
      name,
      localName: name.includes(':') ? name.split(':')[1]! : name,
      namespaceURI: ns,
      value: String(value),
    });
  }

  getAttribute(name: string): string | null {
    return this.attrs.get(name)?.value ?? null;
  }
  hasAttribute(name: string): boolean {
    return this.attrs.has(name);
  }
  removeAttribute(name: string): void {
    this.attrs.delete(name);
  }

  appendChild(child: FakeNode): FakeNode {
    child.parentNode = this;
    this.childNodes.push(child);
    return child;
  }
  append(...children: FakeNode[]): void {
    for (const c of children) this.appendChild(c);
  }
  replaceChildren(...children: FakeNode[]): void {
    this.childNodes = [];
    this.append(...children);
  }

  cloneNode(deep = false): FakeNode {
    const copy = new FakeNode(this.tagName, this.className, this._text);
    for (const [k, v] of this.attrs) copy.attrs.set(k, { ...v });
    if (this.viewBox) copy.viewBox = { baseVal: { ...this.viewBox.baseVal } };
    if (deep) {
      for (const child of this.childNodes) copy.appendChild(child.cloneNode(true));
    }
    return copy;
  }

  private matches(selector: string): boolean {
    if (selector === '*') return true;
    if (selector === '[id]') return this.attrs.has('id');
    const parts = selector.split('.');
    const tag = parts[0];
    const classes = parts.slice(1);
    if (tag && this.tagName !== tag.toLowerCase()) return false;
    return classes.every((c) => this.classList.contains(c));
  }

  querySelectorAll(selector: string): FakeNode[] {
    const out: FakeNode[] = [];
    const visit = (node: FakeNode) => {
      for (const child of node.childNodes) {
        if (child.matches(selector)) out.push(child);
        visit(child);
      }
    };
    visit(this);
    return out;
  }

  querySelector(selector: string): FakeNode | null {
    return this.querySelectorAll(selector)[0] ?? null;
  }

  addEventListener(type: string, listener: Listener): void {
    const list = this.listeners.get(type) ?? [];
    list.push(listener);
    this.listeners.set(type, list);
  }

  dispatch(type: string, event: Record<string, unknown> = {}): void {
    const payload = { target: this, preventDefault: () => undefined, ...event };
    for (const fn of this.listeners.get(type) ?? []) fn(payload);
  }

  getBoundingClientRect() {
    return this.rect;
  }

  setPointerCapture(pointerId: number): void {
    if (this.setPointerCaptureError) throw this.setPointerCaptureError;
    this.capturedPointers.add(pointerId);
  }
  hasPointerCapture(pointerId: number): boolean {
    return this.capturedPointers.has(pointerId);
  }
  releasePointerCapture(pointerId: number): void {
    this.capturedPointers.delete(pointerId);
    this.releasedPointers.push(pointerId);
  }

  focus(): void {
    this.focused++;
  }

  showModal(): void {
    if (this.showModalError) throw this.showModalError;
    this.showModalCalls++;
    this.open = true;
  }

  close(): void {
    if (!this.open) return;
    this.open = false;
    this.dispatch('close');
  }
}

function createHarness(options?: { withFigure?: boolean; disableShowModal?: boolean }) {
  const docEl = new FakeNode('html');
  const body = new FakeNode('body');
  const windowListeners = new Map<string, Listener[]>();

  let figure: FakeNode | null = null;
  if (options?.withFigure !== false) {
    figure = new FakeNode('figure', 'bqd not-content k8s-iso');
    const head = new FakeNode('div', 'k8s-iso-head');
    head.append(
      new FakeNode('span', 'k8s-iso-eyebrow', 'Architecture'),
      new FakeNode('p', 'k8s-iso-title', '1M Job RAM Footprint')
    );
    const isoBody = new FakeNode('div', 'k8s-iso-body');
    const svg = new FakeNode('svg', 'k8s-iso-svg');
    svg.viewBox = { baseVal: { width: 760, height: 400 } };
    svg.setAttribute('aria-labelledby', 't-main t-sub');

    const titleNode = new FakeNode('title', '', 'Diagram title');
    titleNode.setAttribute('id', 't-main');
    const descNode = new FakeNode('desc', '', 'Diagram desc');
    descNode.setAttribute('id', 't-sub');

    const grad = new FakeNode('linearGradient');
    grad.setAttribute('id', 'g1');
    const path = new FakeNode('path');
    path.setAttribute('id', 'p1');
    const rect = new FakeNode('rect');
    rect.setAttribute('fill', "url('#g1')");
    rect.setAttribute('clip-path', 'url("#g1")');
    rect.setAttribute('aria-describedby', 't-sub');
    const useEl = new FakeNode('use');
    useEl.setAttribute('href', '#p1');
    const mpath = new FakeNode('mpath');
    mpath.setAttributeNS('http://www.w3.org/1999/xlink', 'xlink:href', '#p1');

    svg.append(titleNode, descNode, grad, path, rect, useEl, mpath);
    isoBody.append(svg);

    const caption = new FakeNode('figcaption', 'k8s-iso-caption');
    const strong = new FakeNode('strong', '', 'Measured:');
    strong.setAttribute('id', 'cap-dup-id');
    caption.append(strong);

    figure.append(head, isoBody, caption);
    body.append(figure);
  }

  const fakeDocument = {
    documentElement: docEl,
    body,
    querySelectorAll: (sel: string) => body.querySelectorAll(sel),
    createElement: (tag: string) => {
      const el = new FakeNode(tag);
      if (tag === 'dialog' && options?.disableShowModal) {
        (el as unknown as { showModal?: unknown }).showModal = undefined;
      }
      return el;
    },
    createElementNS: (_ns: string, tag: string) => new FakeNode(tag),
  };

  const fakeWindow = {
    addEventListener: (type: string, fn: Listener) => {
      const list = windowListeners.get(type) ?? [];
      list.push(fn);
      windowListeners.set(type, list);
    },
    dispatchResize: () => {
      for (const fn of windowListeners.get('resize') ?? []) fn({});
    },
  };

  new Function('document', 'window', ZOOM_SCRIPT)(fakeDocument, fakeWindow);
  return { docEl, body, figure, fakeWindow, windowListeners };
}

describe('docs click-to-zoom isometric diagram lightbox (bq-diagram-zoom.js)', () => {
  test('is a strict no-op on pages without .k8s-iso diagrams', () => {
    const { body, windowListeners } = createHarness({ withFigure: false });
    expect(body.querySelector('dialog.bq-iso-modal')).toBeNull();
    expect(windowListeners.size).toBe(0);
  });

  test('prefixes SVG ids, preserves xlink:href namespace, rewrites quoted url(#) & aria-*, and strips caption ids', () => {
    const { body, docEl, figure } = createHarness();
    const zoomBtn = figure!.querySelector('button.k8s-iso-zoom-btn')!;
    expect(zoomBtn).not.toBeNull();
    zoomBtn.dispatch('click');

    const modal = body.querySelector('dialog.bq-iso-modal')!;
    expect(modal.open).toBe(true);
    expect(docEl.classList.contains('bq-iso-modal-open')).toBe(true);

    const clonedSvg = modal.querySelector('svg.k8s-iso-svg')!;
    expect(clonedSvg.getAttribute('aria-labelledby')).toBe('bq-zoom-t-main bq-zoom-t-sub');
    expect(clonedSvg.querySelector('title')!.getAttribute('id')).toBe('bq-zoom-t-main');

    const rect = clonedSvg.querySelector('rect')!;
    expect(rect.getAttribute('fill')).toBe("url('#bq-zoom-g1')");
    expect(rect.getAttribute('clip-path')).toBe('url("#bq-zoom-g1")');
    expect(rect.getAttribute('aria-describedby')).toBe('bq-zoom-t-sub');

    const useEl = clonedSvg.querySelector('use')!;
    expect(useEl.getAttribute('href')).toBe('#bq-zoom-p1');

    const mpath = clonedSvg.querySelector('mpath')!;
    const xlinkAttr = mpath.attrs.get('xlink:href')!;
    expect(xlinkAttr.value).toBe('#bq-zoom-p1');
    expect(xlinkAttr.namespaceURI).toBe('http://www.w3.org/1999/xlink');

    const capStrong = modal.querySelector('strong')!;
    expect(capStrong.hasAttribute('id')).toBe(false);
  });

  test('mid-drag Escape/close resets drag state, releases capture, restores focus, and ignores scrollbars & multi-touch', () => {
    const { body, docEl, figure, fakeWindow } = createHarness();
    const zoomBtn = figure!.querySelector('button.k8s-iso-zoom-btn')!;
    zoomBtn.dispatch('click');

    const modal = body.querySelector('dialog.bq-iso-modal')!;
    const stage = modal.querySelector('div.bq-iso-modal-stage')!;
    const canvas = modal.querySelector('div.bq-iso-modal-canvas')!;
    const pctBtn = modal.querySelector('button.bq-iso-ctl-pct')!;

    // Zoom in via keyboard '+' and verify clamp at 300% / 75%.
    for (let i = 0; i < 12; i++) modal.dispatch('keydown', { key: '+' });
    expect(pctBtn.textContent).toBe('300%');
    for (let i = 0; i < 15; i++) modal.dispatch('keydown', { key: '-' });
    expect(pctBtn.textContent).toBe('75%');
    modal.dispatch('keydown', { key: '0' });
    expect(pctBtn.textContent).toBe('100%');

    // Ctrl+wheel zooms to 125%.
    stage.dispatch('wheel', { ctrlKey: true, deltaY: -100 });
    expect(pctBtn.textContent).toBe('125%');
    expect(stage.classList.contains('is-zoomed')).toBe(true);

    // Clicking the native vertical scrollbar region must NOT start drag.
    stage.dispatch('pointerdown', { button: 0, pointerId: 1, clientX: 1015, clientY: 120 });
    expect(stage.classList.contains('is-dragging')).toBe(false);

    // Valid drag inside client area starts drag & ignores a different pointerId on move.
    stage.dispatch('pointerdown', { button: 0, pointerId: 7, clientX: 200, clientY: 200 });
    expect(stage.classList.contains('is-dragging')).toBe(true);
    expect(stage.hasPointerCapture(7)).toBe(true);
    stage.dispatch('pointermove', { pointerId: 99, clientX: 50, clientY: 50 });
    expect(stage.scrollLeft).toBe(0);
    stage.dispatch('pointermove', { pointerId: 7, clientX: 140, clientY: 160 });
    expect(stage.scrollLeft).toBe(60);
    expect(stage.scrollTop).toBe(40);

    // Closing mid-drag (e.g. Escape) MUST clear drag, release capture, unlock scroll, restore focus.
    modal.close();
    expect(stage.classList.contains('is-dragging')).toBe(false);
    expect(stage.releasedPointers).toContain(7);
    expect(docEl.classList.contains('bq-iso-modal-open')).toBe(false);
    expect(zoomBtn.focused).toBe(1);

    // Reopening and moving pointer passively must NOT pan.
    zoomBtn.dispatch('click');
    stage.dispatch('pointermove', { pointerId: 7, clientX: 10, clientY: 10 });
    expect(stage.scrollLeft).toBe(0);
    expect(stage.scrollTop).toBe(0);

    // Key '0' resets both zoom AND scroll position.
    stage.dispatch('wheel', { metaKey: true, deltaY: -100 });
    stage.scrollLeft = 90;
    stage.scrollTop = 45;
    modal.dispatch('keydown', { key: '0' });
    expect(pctBtn.textContent).toBe('100%');
    expect(stage.scrollLeft).toBe(0);
    expect(stage.scrollTop).toBe(0);

    // Window resize recalculates base width while open.
    stage.rect = { left: 0, top: 0, width: 640, height: 500 };
    fakeWindow.dispatchResize();
    expect(canvas.style.width).toBe('600px');

    // Throwing setPointerCapture and lostpointercapture do not break drag lifecycle.
    stage.dispatch('wheel', { ctrlKey: true, deltaY: -100 });
    stage.setPointerCaptureError = new Error('NotFoundError');
    stage.dispatch('pointerdown', { button: 0, pointerId: 11, clientX: 100, clientY: 100 });
    expect(stage.classList.contains('is-dragging')).toBe(true);
    stage.dispatch('lostpointercapture', { pointerId: 11 });
    expect(stage.classList.contains('is-dragging')).toBe(false);
  });

  test('never leaks scroll lock when showModal is missing, throws, or re-entered while open', () => {
    const unsupported = createHarness({ disableShowModal: true });
    const btnUnsupported = unsupported.figure!.querySelector('button.k8s-iso-zoom-btn')!;
    btnUnsupported.dispatch('click');
    expect(unsupported.docEl.classList.contains('bq-iso-modal-open')).toBe(false);

    const { body, docEl, figure } = createHarness();
    const zoomBtn = figure!.querySelector('button.k8s-iso-zoom-btn')!;
    zoomBtn.dispatch('click');
    const modal = body.querySelector('dialog.bq-iso-modal')!;
    expect(modal.showModalCalls).toBe(1);

    // Re-entrant trigger while already open must not call showModal() twice.
    zoomBtn.dispatch('click');
    expect(modal.showModalCalls).toBe(1);
    modal.close();

    // If showModal() throws, scroll lock is NOT leaked.
    modal.showModalError = new Error('InvalidStateError');
    zoomBtn.dispatch('click');
    expect(docEl.classList.contains('bq-iso-modal-open')).toBe(false);
    expect(modal.open).toBe(false);
  });

  test('editorial & accessibility contracts: SVG typography >=9.5px (>=10.5px headers) and visible focus rings', () => {
    const sizes = [...BLOG_POST.matchAll(/font-size="([0-9.]+)"/g)].map((m) => Number(m[1]));
    expect(sizes.length).toBeGreaterThan(50);
    expect(Math.min(...sizes)).toBeGreaterThanOrEqual(9.5);

    const pillarHeaders = [
      ...BLOG_POST.matchAll(/font-size="([0-9.]+)"[^>]*>(?:PILLAR \d|BEFORE ·|AFTER ·)/g),
    ].map((m) => Number(m[1]));
    expect(pillarHeaders.length).toBeGreaterThanOrEqual(5);
    expect(Math.min(...pillarHeaders)).toBeGreaterThanOrEqual(10.5);

    expect(ISO_CSS.match(/^\.k8s-iso-head\s*\{/gm)?.length).toBe(1);
    expect(ISO_CSS).not.toMatch(/\.k8s-iso-zoom-btn:focus-visible\s*\{[^}]*outline:\s*none/);
    expect(ISO_CSS).not.toMatch(/\.bq-iso-ctl:focus-visible\s*\{[^}]*outline:\s*none/);
  });
});
