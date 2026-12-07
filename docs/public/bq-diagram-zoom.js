// Progressive-enhancement click-to-zoom lightbox for all 2.5D isometric diagrams (.k8s-iso).
// Clones SVG into a native <dialog> and scales vector width directly so text stays razor-sharp.
(() => {
  const figures = Array.from(document.querySelectorAll('figure.k8s-iso')).filter((fig) =>
    fig.querySelector('svg.k8s-iso-svg')
  );
  if (figures.length === 0) return;

  const MIN_ZOOM = 0.75;
  const MAX_ZOOM = 3.0;
  const ZOOM_STEP = 0.25;

  let modal = null;
  let stage = null;
  let canvas = null;
  let eyebrowEl = null;
  let titleEl = null;
  let captionSlot = null;
  let pctEl = null;
  let zoom = 1;
  let baseWidth = 960;
  let activeAspect = 1.9;
  let lastTrigger = null;
  let drag = null;

  function makeEl(tag, className, text) {
    const el = document.createElement(tag);
    if (className) el.className = className;
    if (text !== undefined) el.textContent = text;
    return el;
  }

  function makeExpandIcon() {
    const ns = 'http://www.w3.org/2000/svg';
    const svg = document.createElementNS(ns, 'svg');
    svg.setAttribute('viewBox', '0 0 16 16');
    svg.setAttribute('width', '13');
    svg.setAttribute('height', '13');
    svg.setAttribute('fill', 'none');
    svg.setAttribute('stroke', 'currentColor');
    svg.setAttribute('stroke-width', '1.6');
    svg.setAttribute('stroke-linecap', 'round');
    svg.setAttribute('stroke-linejoin', 'round');
    svg.setAttribute('aria-hidden', 'true');
    const paths = ['M10 2h4v4', 'M14 2l-4.5 4.5', 'M6 14H2v-4', 'M2 14l4.5-4.5'];
    for (const d of paths) {
      const p = document.createElementNS(ns, 'path');
      p.setAttribute('d', d);
      svg.appendChild(p);
    }
    return svg;
  }

  function remapIdList(value, idMap) {
    return value
      .split(/\s+/)
      .map((id) => idMap.get(id) ?? id)
      .join(' ');
  }

  function setAttrPreservingNs(node, attr, value) {
    if (attr.namespaceURI && typeof node.setAttributeNS === 'function') {
      node.setAttributeNS(attr.namespaceURI, attr.name, value);
    } else {
      node.setAttribute(attr.name, value);
    }
  }

  function prefixSvgIds(svg, prefix) {
    const idMap = new Map();
    const allNodes = [svg, ...Array.from(svg.querySelectorAll('*'))];
    for (const node of allNodes) {
      const oldId = node.getAttribute('id');
      if (!oldId) continue;
      const nextId = `${prefix}${oldId}`;
      idMap.set(oldId, nextId);
      node.setAttribute('id', nextId);
    }
    if (idMap.size === 0) return;

    for (const node of allNodes) {
      for (const attr of Array.from(node.attributes)) {
        if (attr.name === 'aria-labelledby' || attr.name === 'aria-describedby') {
          const next = remapIdList(attr.value, idMap);
          if (next !== attr.value) node.setAttribute(attr.name, next);
        } else if (attr.value.includes('url(')) {
          const next = attr.value.replace(
            /url\(\s*(['"]?)#([^)'"\s]+)\1\s*\)/g,
            (match, quote, id) => {
              const mapped = idMap.get(id);
              return mapped ? `url(${quote}#${mapped}${quote})` : match;
            }
          );
          if (next !== attr.value) setAttrPreservingNs(node, attr, next);
        } else if (
          (attr.name === 'href' || attr.name === 'xlink:href' || attr.localName === 'href') &&
          attr.value.startsWith('#')
        ) {
          const mapped = idMap.get(attr.value.slice(1));
          if (mapped) setAttrPreservingNs(node, attr, `#${mapped}`);
        }
      }
    }
  }

  function stripClonedIds(root) {
    if (typeof root.removeAttribute === 'function' && root.hasAttribute?.('id')) {
      root.removeAttribute('id');
    }
    if (typeof root.querySelectorAll === 'function') {
      root.querySelectorAll('[id]').forEach((node) => node.removeAttribute('id'));
    }
  }

  function updateBaseWidth() {
    if (!stage) return;
    const stageRect = stage.getBoundingClientRect();
    const maxW = Math.max(320, stageRect.width - 40);
    const maxH = Math.max(260, stageRect.height - 32);
    baseWidth = Math.min(maxW, Math.round(maxH * activeAspect));
  }

  function applyZoom(nextZoom) {
    zoom = Math.max(MIN_ZOOM, Math.min(MAX_ZOOM, Math.round(nextZoom * 100) / 100));
    if (canvas) {
      canvas.style.width = `${Math.round(baseWidth * zoom)}px`;
    }
    if (pctEl) {
      pctEl.textContent = `${Math.round(zoom * 100)}%`;
    }
    if (stage) {
      stage.classList.toggle('is-zoomed', zoom > 1.01);
    }
  }

  function resetView() {
    applyZoom(1);
    if (stage) {
      stage.scrollLeft = 0;
      stage.scrollTop = 0;
    }
  }

  function endDrag(pointerId) {
    if (!drag) return;
    if (pointerId !== undefined && drag.pointerId !== pointerId) return;
    const heldId = drag.pointerId;
    drag = null;
    if (stage) {
      stage.classList.remove('is-dragging');
      if (
        typeof stage.hasPointerCapture === 'function' &&
        typeof stage.releasePointerCapture === 'function'
      ) {
        try {
          if (stage.hasPointerCapture(heldId)) stage.releasePointerCapture(heldId);
        } catch {
          // Pointer capture may already be released by cancel or dialog close.
        }
      }
    }
  }

  function ensureModal() {
    if (modal) return modal;

    modal = makeEl('dialog', 'bq-iso-modal not-content');
    modal.setAttribute('aria-modal', 'true');

    const shell = makeEl('div', 'bq-iso-modal-shell');
    const bar = makeEl('div', 'bq-iso-modal-bar');
    const meta = makeEl('div', 'bq-iso-modal-meta');
    eyebrowEl = makeEl('span', 'k8s-iso-eyebrow');
    titleEl = makeEl('p', 'bq-iso-modal-title');
    meta.append(eyebrowEl, titleEl);

    const actions = makeEl('div', 'bq-iso-modal-actions');
    const outBtn = makeEl('button', 'bq-iso-ctl', '−');
    outBtn.type = 'button';
    outBtn.setAttribute('aria-label', 'Zoom out');
    outBtn.addEventListener('click', () => applyZoom(zoom - ZOOM_STEP));

    pctEl = makeEl('button', 'bq-iso-ctl bq-iso-ctl-pct', '100%');
    pctEl.type = 'button';
    pctEl.setAttribute('aria-label', 'Reset zoom to 100%');
    pctEl.addEventListener('click', resetView);

    const inBtn = makeEl('button', 'bq-iso-ctl', '+');
    inBtn.type = 'button';
    inBtn.setAttribute('aria-label', 'Zoom in');
    inBtn.addEventListener('click', () => applyZoom(zoom + ZOOM_STEP));

    const closeBtn = makeEl('button', 'bq-iso-ctl bq-iso-ctl-close', 'Close');
    closeBtn.type = 'button';
    closeBtn.setAttribute('aria-label', 'Close enlarged diagram');
    closeBtn.addEventListener('click', () => modal.close());

    actions.append(outBtn, pctEl, inBtn, closeBtn);
    bar.append(meta, actions);

    stage = makeEl('div', 'bq-iso-modal-stage');
    canvas = makeEl('div', 'bq-iso-modal-canvas');
    stage.appendChild(canvas);

    // Ctrl/Cmd+wheel zoom + click-drag pan
    stage.addEventListener(
      'wheel',
      (e) => {
        if (!e.ctrlKey && !e.metaKey) return;
        e.preventDefault();
        const delta = e.deltaY < 0 ? ZOOM_STEP : -ZOOM_STEP;
        applyZoom(zoom + delta);
      },
      { passive: false }
    );

    stage.addEventListener('pointerdown', (e) => {
      if (e.button !== 0 || zoom <= 1.01) return;
      const rect = stage.getBoundingClientRect();
      if (
        (stage.clientWidth > 0 && e.clientX - rect.left >= stage.clientWidth) ||
        (stage.clientHeight > 0 && e.clientY - rect.top >= stage.clientHeight)
      ) {
        return;
      }
      drag = {
        x: e.clientX,
        y: e.clientY,
        scrollLeft: stage.scrollLeft,
        scrollTop: stage.scrollTop,
        pointerId: e.pointerId,
      };
      stage.classList.add('is-dragging');
      if (typeof stage.setPointerCapture === 'function') {
        try {
          stage.setPointerCapture(e.pointerId);
        } catch {
          // Synthetic or already-cancelled pointer IDs must not break pan state.
        }
      }
    });

    stage.addEventListener('pointermove', (e) => {
      if (!drag || e.pointerId !== drag.pointerId) return;
      stage.scrollLeft = drag.scrollLeft - (e.clientX - drag.x);
      stage.scrollTop = drag.scrollTop - (e.clientY - drag.y);
    });

    const onPointerEnd = (e) => endDrag(e.pointerId);
    stage.addEventListener('pointerup', onPointerEnd);
    stage.addEventListener('pointercancel', onPointerEnd);
    stage.addEventListener('lostpointercapture', onPointerEnd);

    const foot = makeEl('div', 'bq-iso-modal-foot');
    captionSlot = makeEl('div', 'bq-iso-modal-caption');
    const hint = makeEl(
      'span',
      'bq-iso-modal-hint',
      '+ / − to zoom · drag to pan · Esc to close'
    );
    foot.append(captionSlot, hint);

    shell.append(bar, stage, foot);
    modal.appendChild(shell);

    modal.addEventListener('click', (e) => {
      if (e.target === modal) modal.close();
    });

    modal.addEventListener('keydown', (e) => {
      if (e.key === '+' || e.key === '=') {
        e.preventDefault();
        applyZoom(zoom + ZOOM_STEP);
      } else if (e.key === '-' || e.key === '_') {
        e.preventDefault();
        applyZoom(zoom - ZOOM_STEP);
      } else if (e.key === '0') {
        e.preventDefault();
        resetView();
      }
    });

    modal.addEventListener('close', () => {
      endDrag();
      document.documentElement.classList.remove('bq-iso-modal-open');
      if (canvas) canvas.replaceChildren();
      if (captionSlot) captionSlot.replaceChildren();
      const restore = lastTrigger;
      lastTrigger = null;
      if (restore && typeof restore.focus === 'function') restore.focus();
    });

    window.addEventListener('resize', () => {
      if (!modal || !modal.open) return;
      updateBaseWidth();
      applyZoom(zoom);
    });

    document.body.appendChild(modal);
    return modal;
  }

  function openDiagram(fig, trigger) {
    const svg = fig.querySelector('svg.k8s-iso-svg');
    if (!svg) return;
    const dlg = ensureModal();
    if (typeof dlg.showModal !== 'function') return;

    endDrag();
    lastTrigger = trigger;

    const eyebrow = fig.querySelector('.k8s-iso-eyebrow')?.textContent?.trim() ?? '';
    const title = fig.querySelector('.k8s-iso-title')?.textContent?.trim() ?? 'Diagram';
    eyebrowEl.textContent = eyebrow;
    eyebrowEl.hidden = eyebrow.length === 0;
    titleEl.textContent = title;
    dlg.setAttribute('aria-label', title);

    const cloned = svg.cloneNode(true);
    prefixSvgIds(cloned, 'bq-zoom-');
    canvas.replaceChildren(cloned);

    captionSlot.replaceChildren();
    const caption = fig.querySelector('figcaption.k8s-iso-caption');
    if (caption) {
      const p = makeEl('p', 'bq-iso-modal-caption-text');
      for (const child of Array.from(caption.childNodes)) {
        const clone = child.cloneNode(true);
        stripClonedIds(clone);
        p.appendChild(clone);
      }
      captionSlot.appendChild(p);
    }

    if (!dlg.open) {
      try {
        dlg.showModal();
      } catch {
        document.documentElement.classList.remove('bq-iso-modal-open');
        canvas.replaceChildren();
        captionSlot.replaceChildren();
        lastTrigger = null;
        return;
      }
    }
    document.documentElement.classList.add('bq-iso-modal-open');

    const vb = svg.viewBox?.baseVal;
    activeAspect = vb && vb.width > 0 && vb.height > 0 ? vb.width / vb.height : 1.9;
    updateBaseWidth();
    resetView();
  }

  figures.forEach((fig) => {
    const head = fig.querySelector('.k8s-iso-head');
    const body = fig.querySelector('.k8s-iso-body');
    const title = fig.querySelector('.k8s-iso-title')?.textContent?.trim() ?? 'diagram';

    if (head && !head.querySelector('.k8s-iso-zoom-btn')) {
      const btn = makeEl('button', 'k8s-iso-zoom-btn');
      btn.type = 'button';
      btn.setAttribute('aria-label', `Expand ${title}`);
      btn.title = 'Click to zoom';
      btn.append(makeExpandIcon(), makeEl('span', '', 'Zoom'));
      btn.addEventListener('click', () => openDiagram(fig, btn));
      head.appendChild(btn);
    }

    if (body) {
      body.classList.add('is-zoomable');
      body.setAttribute('tabindex', '0');
      body.setAttribute('role', 'button');
      body.setAttribute('aria-label', `Enlarge diagram: ${title}`);
      body.addEventListener('click', () => openDiagram(fig, body));
      body.addEventListener('keydown', (e) => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          openDiagram(fig, body);
        }
      });
    }
  });
})();
