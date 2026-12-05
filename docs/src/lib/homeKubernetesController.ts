import { K8S_SCENARIOS } from '../data/homeKubernetes';
import { bindCopyButton, bindTablist } from './homeInteractions';

export function initHomeKubernetes(): void {
  const stage = document.querySelector<HTMLElement>('[data-k8s-stage]');
  if (stage) {
    const order = ['ha', 'drain', 'sigkill', 'pg-restart'];
    let current = 'ha';
    const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    let autoPlay = !reduceMotion;
    let inView = false;
    let timer: number | undefined;

    const tabs = Array.from(stage.querySelectorAll<HTMLButtonElement>('[data-k8s-scenario]'));
    const statusPill = stage.querySelector<HTMLElement>('[data-k8s-status]');
    const statusText = stage.querySelector<HTMLElement>('[data-k8s-status-text]');
    const playBtn = stage.querySelector<HTMLButtonElement>('[data-k8s-autoplay]');
    const pgState = stage.querySelector<SVGTextElement>('[data-k8s-pg-state]');
    const pgLed = stage.querySelector<SVGCircleElement>('[data-k8s-pg-led]');
    const handoffDrain = stage.querySelector<SVGPathElement>('[data-k8s-handoff="drain"]');
    const handoffSigkill = stage.querySelector<SVGPathElement>('[data-k8s-handoff="sigkill"]');

    const applyScenario = (id: string) => {
      const spec = K8S_SCENARIOS[id];
      if (!spec) return;
      current = id;
      stage.dataset.scenario = id;
      stage
        .querySelector<HTMLElement>('#k8s-stage-panel')
        ?.setAttribute('aria-labelledby', `k8s-tab-${id}`);
      tabs.forEach((t) => {
        const active = t.dataset.k8sScenario === id;
        t.setAttribute('aria-selected', active ? 'true' : 'false');
        t.tabIndex = active ? 0 : -1;
      });

      if (statusPill) {
        statusPill.classList.remove('is-warn', 'is-alert', 'is-sync');
        if (spec.statusClass) statusPill.classList.add(spec.statusClass);
      }
      if (statusText) statusText.textContent = spec.statusText;
      if (pgState) {
        pgState.textContent = spec.pgState;
        pgState.setAttribute('fill', spec.pgColor);
      }
      if (pgLed) pgLed.setAttribute('fill', spec.pgColor);

      handoffDrain?.classList.toggle('is-active', spec.handoff === 'drain');
      handoffSigkill?.classList.toggle('is-active', spec.handoff === 'sigkill');

      for (const idNum of [1, 2, 3, 4]) {
        const p = spec.pods[idNum];
        if (!p) continue;
        const podGroup = stage.querySelector<SVGGElement>(`[data-k8s-pod="${idNum}"]`);
        const box = stage.querySelector<SVGRectElement>(`[data-k8s-pod-box="${idNum}"]`);
        const led = stage.querySelector<SVGCircleElement>(`[data-k8s-pod-led="${idNum}"]`);
        const ring = stage.querySelector<SVGCircleElement>(`[data-k8s-pod-ring="${idNum}"]`);
        const bBg = stage.querySelector<SVGRectElement>(`[data-k8s-badge-bg="${idNum}"]`);
        const bTxt = stage.querySelector<SVGTextElement>(`[data-k8s-badge-txt="${idNum}"]`);
        const health = stage.querySelector<SVGTextElement>(`[data-k8s-health="${idNum}"]`);
        const ready = stage.querySelector<SVGTextElement>(`[data-k8s-ready="${idNum}"]`);
        const rssTxt = stage.querySelector<SVGTextElement>(`[data-k8s-rss-txt="${idNum}"]`);
        const rssBar = stage.querySelector<SVGRectElement>(`[data-k8s-rss-bar="${idNum}"]`);
        const leaseVal = stage.querySelector<SVGTextElement>(`[data-k8s-lease-val="${idNum}"]`);
        const inLane = stage.querySelector<SVGPathElement>(`[data-k8s-ingress-lane="${idNum}"]`);
        const inPkt = stage.querySelector<SVGCircleElement>(`[data-k8s-ingress-pkt="${idNum}"]`);
        const dbLane = stage.querySelector<SVGPathElement>(`[data-k8s-db-lane="${idNum}"]`);
        const notifyLane = stage.querySelector<SVGPathElement>(`[data-k8s-notify-lane="${idNum}"]`);
        const dbPkt = stage.querySelector<SVGCircleElement>(`[data-k8s-db-pkt="${idNum}"]`);
        const notifyPkt = stage.querySelector<SVGCircleElement>(`[data-k8s-notify-pkt="${idNum}"]`);

        if (podGroup) podGroup.style.opacity = p.opacity;
        box?.setAttribute('stroke', p.stroke);
        led?.setAttribute('fill', p.led);
        ring?.setAttribute('fill', p.led);
        bBg?.setAttribute('fill', p.badgeBg);
        if (bTxt) {
          bTxt.textContent = p.badge;
          bTxt.setAttribute('fill', p.badgeTxt);
        }
        if (health) {
          health.textContent = p.health;
          health.setAttribute('fill', p.healthColor);
        }
        if (ready) {
          ready.textContent = p.ready;
          ready.setAttribute('fill', p.readyColor);
        }
        if (rssTxt) rssTxt.textContent = p.rss;
        if (rssBar) {
          rssBar.setAttribute('width', String(p.rssW));
          rssBar.setAttribute('fill', p.rssColor);
        }
        if (leaseVal) leaseVal.textContent = p.leases;

        inLane?.classList.toggle('is-dim', !p.ingressOn);
        inPkt?.classList.toggle('is-hidden', !p.ingressOn);
        dbLane?.classList.toggle('is-dim', p.dbMode === 'dim');
        dbLane?.classList.toggle('is-reconnecting', p.dbMode === 'reconnect');
        notifyLane?.classList.toggle('is-dim', p.dbMode !== 'on');
        dbPkt?.classList.toggle('is-hidden', p.dbMode === 'dim');
        notifyPkt?.classList.toggle('is-hidden', p.dbMode !== 'on');
      }

      spec.events.forEach(([ts, msg], idx) => {
        const tsEl = stage.querySelector<HTMLElement>(`[data-k8s-ts="${idx}"]`);
        const msgEl = stage.querySelector<HTMLElement>(`[data-k8s-msg="${idx}"]`);
        if (tsEl) tsEl.textContent = ts;
        if (msgEl) msgEl.textContent = msg;
      });
    };

    const syncPlayUi = () => {
      if (!playBtn) return;
      playBtn.textContent = autoPlay ? 'Pause' : 'Play';
      playBtn.setAttribute('aria-pressed', autoPlay ? 'true' : 'false');
    };

    const stopLoop = () => {
      window.clearInterval(timer);
      timer = undefined;
    };

    const startLoop = () => {
      stopLoop();
      if (!autoPlay || !inView || document.hidden) return;
      timer = window.setInterval(() => {
        if (document.hidden) return;
        const next = order[(order.indexOf(current) + 1) % order.length];
        applyScenario(next);
      }, 5500);
    };

    document.addEventListener('visibilitychange', () => {
      if (document.hidden) stopLoop();
      else if (inView && autoPlay) startLoop();
    });

    bindTablist(tabs, (tab) => {
      if (!tab.dataset.k8sScenario) return;
      autoPlay = false;
      syncPlayUi();
      stopLoop();
      applyScenario(tab.dataset.k8sScenario);
    });

    playBtn?.addEventListener('click', () => {
      autoPlay = !autoPlay;
      syncPlayUi();
      if (autoPlay) startLoop();
      else stopLoop();
    });

    syncPlayUi();
    const observer = new IntersectionObserver(
      (entries) => {
        inView = entries.some((e) => e.isIntersecting);
        if (inView && autoPlay) startLoop();
        else stopLoop();
      },
      { threshold: 0.2 }
    );
    observer.observe(stage);
  }

  const manifestRoot = document.querySelector<HTMLElement>('[data-k8s-manifest]');
  if (manifestRoot) {
    const mTabs = Array.from(manifestRoot.querySelectorAll<HTMLButtonElement>('[data-k8s-mtab]'));
    const mPanels = Array.from(manifestRoot.querySelectorAll<HTMLElement>('[data-k8s-mpanel]'));
    const copyBtn = manifestRoot.querySelector<HTMLButtonElement>('[data-k8s-copy]');
    const copyStatus = manifestRoot.querySelector<HTMLElement>('[data-k8s-copy-status]');

    bindTablist(mTabs, (tab) => {
      const id = tab.dataset.k8sMtab;
      if (!id) return;
      mPanels.forEach((p) => {
        p.hidden = p.dataset.k8sMpanel !== id;
      });
    });

    bindCopyButton(
      copyBtn,
      () => {
        const active = mPanels.find((p) => !p.hidden);
        return active?.dataset.k8sRawYaml ?? active?.textContent ?? '';
      },
      copyStatus
    );
  }
}
