/** Client-side interactive search, category/series filtering, URL sync, and copy controls for /changelog/. */

let activeController: AbortController | null = null;

export function destroyChangelog(): void {
  activeController?.abort();
  activeController = null;
}

export function initChangelog(): void {
  const root = document.querySelector<HTMLElement>('[data-cl-root]');
  if (!root) {
    destroyChangelog();
    return;
  }
  if (root.dataset.bound === '1') return;
  destroyChangelog();
  root.dataset.bound = '1';
  const ac = new AbortController();
  activeController = ac;
  const { signal } = ac;

  const search = root.querySelector<HTMLInputElement>('[data-cl-search]');
  const seriesSel = root.querySelector<HTMLSelectElement>('[data-cl-series]');
  const filterBtns = Array.from(
    root.querySelectorAll<HTMLButtonElement>('[data-cl-filters] button')
  );
  const statusEl = root.querySelector<HTMLElement>('[data-cl-status]');
  const emptyEl = root.querySelector<HTMLElement>('[data-cl-empty]');
  const archiveSec = root.querySelector<HTMLElement>('[data-cl-archive]');
  const archGroups = Array.from(root.querySelectorAll<HTMLElement>('[data-cl-arch-group]'));
  const controlsEl = root.querySelector<HTMLElement>('.cl-controls');
  const items = Array.from(root.querySelectorAll<HTMLElement>('[data-cl-item]'));
  const expandedCount = root.querySelectorAll('[data-cl-timeline] [data-cl-item]').length;
  const total = items.length;
  const haystacks = new Map<HTMLElement, string>();
  const legacyAnchors = new Map<string, HTMLElement>();
  for (const el of items) {
    haystacks.set(el, `${el.dataset.search ?? ''} ${el.textContent ?? ''}`.toLowerCase());
    const ver = el.dataset.version ?? '';
    const date = el.querySelector<HTMLTimeElement>('time')?.getAttribute('datetime') ?? '';
    if (ver && date) {
      legacyAnchors.set(`${ver.replaceAll('.', '')}---${date}`.toLowerCase(), el);
    }
  }

  const state = { q: '', cat: 'all', series: 'all' };

  const scrollToResultsIfDeep = () => {
    if (!controlsEl || !statusEl) return;
    const statusTop = statusEl.getBoundingClientRect().top;
    const barBottom = controlsEl.getBoundingClientRect().bottom;
    if (statusTop < barBottom - 20) {
      const targetY = window.scrollY + statusTop - barBottom - 12;
      window.scrollTo({ top: Math.max(0, targetY), behavior: 'smooth' });
    }
  };

  const apply = (syncUrl = true) => {
    const q = state.q.trim().toLowerCase();
    let shown = 0;
    for (const el of items) {
      const matchQ = !q || (haystacks.get(el) ?? '').includes(q);
      const matchCat =
        state.cat === 'all' || (el.dataset.cats ?? '').split(',').includes(state.cat);
      const matchSeries = state.series === 'all' || el.dataset.series === state.series;
      const vis = matchQ && matchCat && matchSeries;
      el.hidden = !vis;
      if (vis) shown += 1;
    }
    let anyArch = false;
    for (const grp of archGroups) {
      const has = Boolean(grp.querySelector('[data-cl-item]:not([hidden])'));
      grp.hidden = !has;
      if (has) anyArch = true;
    }
    if (archiveSec) archiveSec.hidden = !anyArch;
    if (emptyEl) emptyEl.hidden = shown > 0;
    for (const b of filterBtns) {
      b.setAttribute('aria-pressed', String(b.dataset.cat === state.cat));
    }
    if (seriesSel) seriesSel.value = state.series;
    if (statusEl) {
      const activeFilter = Boolean(q || state.cat !== 'all' || state.series !== 'all');
      statusEl.textContent = activeFilter
        ? `Showing ${shown} of ${total} matching releases`
        : `Showing ${expandedCount} recent releases in full + ${Math.max(0, total - expandedCount)} archived (${total} total)`;
    }
    if (syncUrl) {
      const url = new URL(location.href);
      const setParam = (k: string, v: string, def: string) =>
        v === def ? url.searchParams.delete(k) : url.searchParams.set(k, v);
      setParam('q', state.q.trim(), '');
      setParam('type', state.cat, 'all');
      setParam('series', state.series, 'all');
      history.replaceState(null, '', url);
    }
  };

  const revealHash = () => {
    const raw = location.hash.slice(1);
    if (!raw) return;
    let id = raw;
    try {
      id = decodeURIComponent(raw);
    } catch {
      // Keep raw fragment on malformed escape sequences.
    }
    const norm = id.toLowerCase().replaceAll('.', '-');
    const legacyTarget = legacyAnchors.get(id.toLowerCase()) ?? null;
    const target =
      document.getElementById(id) ??
      document.getElementById(norm) ??
      document.getElementById(norm.startsWith('v') ? norm : `v${norm}`) ??
      legacyTarget;
    if (!target) return;
    if (legacyTarget && target === legacyTarget && target.id) {
      const url = new URL(location.href);
      url.hash = `#${target.id}`;
      history.replaceState(null, '', url);
    }
    if (target.hidden) {
      state.q = '';
      if (search) search.value = '';
      state.cat = 'all';
      state.series = 'all';
      apply();
    }
    target.scrollIntoView();
  };

  const params = new URL(location.href).searchParams;
  state.q = params.get('q') ?? '';
  if (search) search.value = state.q;
  const reqType = params.get('type');
  if (reqType && filterBtns.some((b) => b.dataset.cat === reqType)) state.cat = reqType;
  const reqSeries = params.get('series');
  if (reqSeries && seriesSel && Array.from(seriesSel.options).some((o) => o.value === reqSeries)) {
    state.series = reqSeries;
  }
  apply(false);
  revealHash();

  let timer = 0;
  signal.addEventListener(
    'abort',
    () => {
      window.clearTimeout(timer);
    },
    { once: true }
  );
  document.addEventListener(
    'astro:before-swap',
    () => {
      destroyChangelog();
      delete root.dataset.bound;
    },
    { signal, once: true }
  );
  search?.addEventListener(
    'input',
    () => {
      window.clearTimeout(timer);
      timer = window.setTimeout(() => {
        state.q = search.value;
        apply();
      }, 90);
    },
    { signal }
  );
  search?.addEventListener(
    'keydown',
    (e) => {
      if (e.key === 'Escape' && search.value) {
        search.value = '';
        state.q = '';
        apply();
      }
    },
    { signal }
  );
  seriesSel?.addEventListener(
    'change',
    () => {
      state.series = seriesSel.value;
      apply();
      scrollToResultsIfDeep();
    },
    { signal }
  );
  for (const btn of filterBtns) {
    btn.addEventListener(
      'click',
      () => {
        state.cat = btn.dataset.cat ?? 'all';
        apply();
        scrollToResultsIfDeep();
      },
      { signal }
    );
  }
  window.addEventListener('hashchange', revealHash, { signal });
  window.addEventListener(
    'keydown',
    (e) => {
      if (e.key !== '/' || e.metaKey || e.ctrlKey) return;
      const tag = document.activeElement?.tagName;
      if (
        tag === 'INPUT' ||
        tag === 'TEXTAREA' ||
        (document.activeElement as HTMLElement | null)?.isContentEditable
      ) {
        return;
      }
      e.preventDefault();
      search?.focus();
    },
    { signal }
  );

  const copyState = new WeakMap<HTMLButtonElement, { html: string; timer: number }>();
  for (const btn of root.querySelectorAll<HTMLButtonElement>('[data-cl-copy]')) {
    btn.addEventListener(
      'click',
      async () => {
        const text = btn.dataset.clCopy ?? '';
        let saved = copyState.get(btn);
        if (!saved) {
          saved = { html: btn.innerHTML, timer: 0 };
          copyState.set(btn, saved);
        }
        try {
          await navigator.clipboard.writeText(text);
          window.clearTimeout(saved.timer);
          btn.textContent = 'Copied!';
          saved.timer = window.setTimeout(() => {
            btn.innerHTML = saved.html;
          }, 1200);
        } catch {
          // Ignore clipboard errors in restricted contexts.
        }
      },
      { signal }
    );
  }
}
