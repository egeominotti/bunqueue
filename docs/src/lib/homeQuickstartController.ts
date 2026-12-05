import { bindCopyButton, bindTablist } from './homeInteractions';

export function initHomeQuickstart(): void {
  const root = document.querySelector<HTMLElement>('[data-qs-root]');
  if (!root) return;

  const live = root.querySelector<HTMLElement>('[data-qs-live]');
  const rtTabs = Array.from(root.querySelectorAll<HTMLButtonElement>('[data-qs-rt]'));
  const filePanels = Array.from(root.querySelectorAll<HTMLElement>('[data-qs-file-panel]'));
  const badgeEl = root.querySelector<HTMLElement>('[data-qs-badge]');
  const badgeText = root.querySelector<HTMLElement>('[data-qs-badge-text]');
  const filenameEl = root.querySelector<HTMLElement>('[data-qs-filename]');
  const langEl = root.querySelector<HTMLElement>('[data-qs-lang-badge]');
  const installCmdEl = root.querySelector<HTMLElement>('[data-qs-install-cmd]');
  const runCmdEl = root.querySelector<HTMLElement>('[data-qs-run-cmd]');
  const sdkLinkEl = root.querySelector<HTMLAnchorElement>('[data-qs-sdk-link]');
  const step1Title = root.querySelector<HTMLElement>('[data-qs-s1-title]');
  const step1Sub = root.querySelector<HTMLElement>('[data-qs-s1-sub]');
  const step2Title = root.querySelector<HTMLElement>('[data-qs-s2-title]');
  const step2Sub = root.querySelector<HTMLElement>('[data-qs-s2-sub]');
  const embeddedStep1 = root.querySelector<HTMLElement>('[data-qs-embedded-s1]');
  const serverStep1 = root.querySelector<HTMLElement>('[data-qs-server-s1]');
  const serverInstallBox = root.querySelector<HTMLElement>('[data-qs-server-install]');
  const embeddedNote = root.querySelector<HTMLElement>('[data-qs-embedded-note]');
  const serverNote = root.querySelector<HTMLElement>('[data-qs-server-note]');

  const applyRuntime = (tab: HTMLButtonElement) => {
    const id = tab.dataset.qsRt ?? 'embedded';
    const isEmbedded = tab.dataset.qsEmbedded === 'true';
    const file = tab.dataset.qsFile ?? 'jobs.ts';

    filePanels.forEach((p) => {
      p.hidden = p.dataset.qsFilePanel !== id;
    });

    if (badgeEl) badgeEl.classList.toggle('is-server', !isEmbedded);
    if (badgeText && tab.dataset.qsTopology) badgeText.textContent = tab.dataset.qsTopology;
    if (filenameEl) filenameEl.textContent = file;
    if (langEl && tab.dataset.qsLang) langEl.textContent = tab.dataset.qsLang;
    if (installCmdEl && tab.dataset.qsInstall) installCmdEl.textContent = tab.dataset.qsInstall;
    if (runCmdEl && tab.dataset.qsRun) runCmdEl.textContent = tab.dataset.qsRun;
    if (sdkLinkEl && tab.dataset.qsSdkHref) sdkLinkEl.href = tab.dataset.qsSdkHref;

    if (embeddedStep1) embeddedStep1.hidden = !isEmbedded;
    if (serverStep1) serverStep1.hidden = isEmbedded;
    if (serverInstallBox) serverInstallBox.hidden = isEmbedded;
    if (embeddedNote) embeddedNote.hidden = !isEmbedded;
    if (serverNote) serverNote.hidden = isEmbedded;

    if (step1Title) step1Title.textContent = isEmbedded ? 'Install bunqueue' : 'Start the server';
    if (step1Sub) {
      step1Sub.textContent = isEmbedded
        ? 'Runs directly inside your Bun process with zero external server.'
        : 'Keep one local broker running via Docker or the Bun CLI.';
    }
    if (step2Title) {
      step2Title.textContent = isEmbedded ? `Create ${file}` : `Install client & save ${file}`;
    }
    if (step2Sub) {
      step2Sub.textContent = isEmbedded
        ? 'Copy the complete producer + worker file on the right.'
        : 'Open a second terminal, install the SDK, and save the file on the right.';
    }
  };

  bindTablist(rtTabs, (tab) => applyRuntime(tab));

  // Server launcher mode (Docker vs Bun CLI) + Docker variant pills
  const srvTabs = Array.from(root.querySelectorAll<HTMLButtonElement>('[data-qs-srv-mode]'));
  const dockerBox = root.querySelector<HTMLElement>('[data-qs-docker-box]');
  const cliBox = root.querySelector<HTMLElement>('[data-qs-cli-box]');
  const variantBtns = Array.from(root.querySelectorAll<HTMLButtonElement>('[data-qs-variant]'));
  const dockerPanelEl = root.querySelector<HTMLElement>('[data-qs-docker-panel]');
  const dockerCmdEl = root.querySelector<HTMLElement>('[data-qs-docker-cmd]');
  const dockerNoteEl = root.querySelector<HTMLElement>('[data-qs-docker-note]');

  bindTablist(srvTabs, (tab) => {
    const mode = tab.dataset.qsSrvMode;
    if (dockerBox) dockerBox.hidden = mode !== 'docker';
    if (cliBox) cliBox.hidden = mode !== 'cli';
  });

  bindTablist(variantBtns, (btn) => {
    if (dockerCmdEl && btn.dataset.qsCmd) dockerCmdEl.textContent = btn.dataset.qsCmd;
    if (dockerNoteEl && btn.dataset.qsNote) dockerNoteEl.textContent = btn.dataset.qsNote;
    if (dockerPanelEl && btn.id) dockerPanelEl.setAttribute('aria-labelledby', btn.id);
  });

  // Copy buttons across launchpad + editor
  bindCopyButton(
    root.querySelector<HTMLButtonElement>('[data-qs-copy-emb-install]'),
    () => root.querySelector<HTMLElement>('[data-qs-emb-install]')?.textContent ?? '',
    live
  );
  bindCopyButton(
    root.querySelector<HTMLButtonElement>('[data-qs-copy-docker]'),
    () => dockerCmdEl?.textContent ?? '',
    live
  );
  bindCopyButton(
    root.querySelector<HTMLButtonElement>('[data-qs-copy-health]'),
    () => root.querySelector<HTMLElement>('[data-qs-health-cmd]')?.textContent ?? '',
    live
  );
  bindCopyButton(
    root.querySelector<HTMLButtonElement>('[data-qs-copy-cli]'),
    () => root.querySelector<HTMLElement>('[data-qs-cli-cmd]')?.textContent ?? '',
    live
  );
  bindCopyButton(
    root.querySelector<HTMLButtonElement>('[data-qs-copy-install]'),
    () => installCmdEl?.textContent ?? '',
    live
  );
  bindCopyButton(
    root.querySelector<HTMLButtonElement>('[data-qs-copy-run]'),
    () => runCmdEl?.textContent ?? '',
    live
  );
  bindCopyButton(
    root.querySelector<HTMLButtonElement>('[data-qs-copy-file]'),
    () => {
      const active = filePanels.find((p) => !p.hidden);
      return active?.dataset.qsRawCode ?? active?.textContent ?? '';
    },
    live
  );
}
