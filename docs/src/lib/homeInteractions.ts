/**
 * Shared accessible interaction primitives for the bunqueue homepage:
 * - clipboard copy with textarea fallback and aria-live feedback
 * - WAI-ARIA tablist keyboard navigation (ArrowLeft/Right/Home/End + roving tabindex)
 * - sticky section-jump scrollspy
 */

export async function copyText(text: string): Promise<boolean> {
  if (!text) return false;
  if (navigator.clipboard?.writeText) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      // Fall through to execCommand fallback for non-HTTPS or restricted contexts.
    }
  }
  const prevFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  const ta = document.createElement('textarea');
  ta.value = text;
  ta.setAttribute('readonly', '');
  ta.style.position = 'fixed';
  ta.style.top = '0';
  ta.style.left = '0';
  ta.style.opacity = '0';
  ta.style.pointerEvents = 'none';
  document.body.appendChild(ta);
  ta.select();
  let ok = false;
  try {
    ok = document.execCommand('copy');
  } catch {
    ok = false;
  } finally {
    ta.remove();
    prevFocus?.focus({ preventScroll: true });
  }
  return ok;
}

const liveTimers = new WeakMap<HTMLElement, number>();

export function bindCopyButton(
  button: HTMLButtonElement | null,
  getText: () => string,
  liveRegion?: HTMLElement | null
): void {
  if (!button) return;
  const idleLabel = button.textContent?.trim() || 'Copy';
  let timer: number | undefined;
  button.addEventListener('click', async () => {
    const value = getText().trim();
    if (!value) return;
    const copied = await copyText(value);
    window.clearTimeout(timer);
    if (copied) {
      button.textContent = 'Copied ✓';
      button.classList.add('is-copied');
    } else {
      button.textContent = 'Copy failed';
    }
    if (liveRegion) {
      window.clearTimeout(liveTimers.get(liveRegion));
      liveRegion.textContent = copied ? 'Copied to clipboard.' : 'Could not copy automatically.';
      liveTimers.set(
        liveRegion,
        window.setTimeout(() => {
          liveRegion.textContent = '';
          liveTimers.delete(liveRegion);
        }, 1800)
      );
    }
    timer = window.setTimeout(() => {
      button.textContent = idleLabel;
      button.classList.remove('is-copied');
    }, 1800);
  });
}

export function bindTablist(
  tabs: HTMLButtonElement[],
  onSelect: (tab: HTMLButtonElement, index: number) => void
): void {
  const activate = (index: number, moveFocus: boolean) => {
    const chosen = tabs[index];
    if (!chosen) return;
    tabs.forEach((tab, i) => {
      const active = i === index;
      tab.setAttribute('aria-selected', active ? 'true' : 'false');
      tab.tabIndex = active ? 0 : -1;
    });
    onSelect(chosen, index);
    if (moveFocus) chosen.focus();
  };

  tabs.forEach((tab, idx) => {
    tab.addEventListener('click', () => activate(idx, false));
    tab.addEventListener('keydown', (e) => {
      let next = -1;
      if (e.key === 'ArrowRight') next = (idx + 1) % tabs.length;
      else if (e.key === 'ArrowLeft') next = (idx - 1 + tabs.length) % tabs.length;
      else if (e.key === 'Home') next = 0;
      else if (e.key === 'End') next = tabs.length - 1;
      if (next < 0) return;
      e.preventDefault();
      activate(next, true);
    });
  });
}

export function initSectionNav(nav: HTMLElement | null): void {
  if (!nav) return;
  const links = Array.from(nav.querySelectorAll<HTMLAnchorElement>('a[href^="#"]'));
  const targets = links
    .map((link) => {
      const id = link.getAttribute('href')?.slice(1) ?? '';
      const el = id ? document.getElementById(id) : null;
      return el ? { id, link, el } : null;
    })
    .filter(
      (item): item is { id: string; link: HTMLAnchorElement; el: HTMLElement } => item !== null
    );
  if (targets.length === 0) return;

  const strip = nav.querySelector<HTMLElement>('.hm-subnav-links');
  const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const setActive = (id: string) => {
    links.forEach((link) => {
      const active = link.getAttribute('href') === `#${id}`;
      link.classList.toggle('is-active', active);
      if (active) {
        link.setAttribute('aria-current', 'true');
        if (strip && strip.scrollWidth > strip.clientWidth) {
          const targetLeft = link.offsetLeft - strip.clientWidth / 2 + link.clientWidth / 2;
          strip.scrollTo({
            left: Math.max(0, targetLeft),
            behavior: reduceMotion ? 'auto' : 'smooth',
          });
        }
      } else {
        link.removeAttribute('aria-current');
      }
    });
  };

  const observer = new IntersectionObserver(
    (entries) => {
      const visible = entries
        .filter((entry) => entry.isIntersecting)
        .sort((a, b) => a.boundingClientRect.top - b.boundingClientRect.top);
      if (visible[0]?.target.id) setActive(visible[0].target.id);
    },
    { rootMargin: '-22% 0px -62% 0px', threshold: 0 }
  );

  targets.forEach(({ el }) => observer.observe(el));
}
