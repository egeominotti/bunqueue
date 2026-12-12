/**
 * Terminal output renderers for `bunqueue update` matching the cyber-gradient
 * startup banner palette (`NO_COLOR` and `--json` safe).
 */

import {
  makePalette,
  renderBrandHeader,
  stdoutTruecolorEnabled,
  type Palette,
} from '../../infrastructure/server/bannerFormat';
import type { InstallContext, ReleaseAsset } from './updateDetect';
import { formatBytes } from './updateDownload';

export type UpdateStatus = 'update-available' | 'up-to-date' | 'ahead';

export interface RenderContext {
  readonly out: (chunk: string) => void;
  readonly color: boolean;
  readonly truecolor?: boolean;
  readonly palette: Palette;
}

export function createRenderContext(
  out: (chunk: string) => void,
  color: boolean,
  truecolor?: boolean
): RenderContext {
  const tc = truecolor ?? stdoutTruecolorEnabled();
  return { out, color, truecolor: tc, palette: makePalette(color, tc) };
}

function line(ctx: RenderContext, text = ''): void {
  ctx.out(`${text}\n`);
}

export function checkLine(p: Palette, label: string, value: string, symbol = '✓'): string {
  const sym = symbol === '✓' ? `${p.green}✓${p.reset}` : `${p.amber}${symbol}${p.reset}`;
  return `  ${sym} ${p.dim}${label.padEnd(11)}${p.reset} ${value}`;
}

export function emitUpdateHeader(
  ctx: RenderContext,
  currentVersion: string,
  subtitle: string
): void {
  const header = renderBrandHeader(ctx.color, {
    indent: '  ',
    version: currentVersion,
    status: subtitle,
    truecolor: ctx.truecolor,
  });
  line(ctx);
  line(ctx, header);
  line(ctx);
}

export function blogUrlForTag(tag: string): string {
  const slug = tag.replace(/^v/, '').replace(/\./g, '-');
  return `https://bunqueue.dev/blog/bunqueue-v${slug}/`;
}

export function renderCheckSummary(
  ctx: RenderContext,
  info: {
    currentVersion: string;
    targetVersion: string;
    status: UpdateStatus;
    installCtx: InstallContext;
  }
): void {
  const { palette: p } = ctx;
  emitUpdateHeader(ctx, info.currentVersion, 'update check');
  line(ctx, checkLine(p, 'Current', `v${info.currentVersion}`));
  line(ctx, checkLine(p, 'Latest', `v${info.targetVersion}`));
  line(ctx, checkLine(p, 'Install', `${info.installCtx.method} (${info.installCtx.resolvedPath})`));
  line(ctx);
  if (info.status === 'up-to-date') {
    line(
      ctx,
      `  ${p.green}✓${p.reset} Already up to date (${p.bold}v${info.currentVersion}${p.reset})`
    );
  } else if (info.status === 'ahead') {
    line(
      ctx,
      `  ${p.cyan}i${p.reset} Running newer build v${info.currentVersion} (latest release: v${info.targetVersion})`
    );
  } else {
    line(
      ctx,
      `  ${p.amber}!${p.reset} Update available: ${p.bold}v${info.currentVersion} -> v${info.targetVersion}${p.reset}`
    );
    line(ctx, `    Run: ${p.cyan}${info.installCtx.upgradeHint}${p.reset}`);
  }
  line(ctx);
}

export function renderExternalManagerSummary(
  ctx: RenderContext,
  info: {
    currentVersion: string;
    targetVersion: string;
    status: UpdateStatus;
    installCtx: InstallContext;
  }
): void {
  const { palette: p } = ctx;
  emitUpdateHeader(ctx, info.currentVersion, `${info.installCtx.method} install`);
  line(
    ctx,
    checkLine(p, 'Install', `${info.installCtx.method} (${info.installCtx.resolvedPath})`, '!')
  );
  line(ctx, checkLine(p, 'Version', `v${info.currentVersion} (latest: v${info.targetVersion})`));
  line(ctx);
  if (info.status === 'up-to-date') {
    line(ctx, `  ${p.green}✓${p.reset} Already up to date (v${info.currentVersion})`);
  } else {
    line(ctx, `  Managed by ${p.bold}${info.installCtx.method}${p.reset}. Upgrade with:`);
    line(ctx, `    ${p.cyan}${info.installCtx.upgradeHint}${p.reset}`);
  }
  line(ctx);
}

export function renderUpToDateSummary(
  ctx: RenderContext,
  currentVersion: string,
  targetVersion: string,
  asset: ReleaseAsset,
  ahead = false
): void {
  const { palette: p } = ctx;
  emitUpdateHeader(ctx, currentVersion, `${asset.os}/${asset.arch}${asset.libc}`);
  if (ahead) {
    line(
      ctx,
      `  ${p.cyan}i${p.reset} Running newer build ${p.bold}v${currentVersion}${p.reset} (latest release: v${targetVersion})`
    );
    line(ctx, `  ${p.dim}Pass --version ${targetVersion} or --force to downgrade.${p.reset}`);
  } else {
    line(ctx, `  ${p.green}✓${p.reset} Already up to date (${p.bold}v${currentVersion}${p.reset})`);
    line(ctx, `  ${p.dim}Pass --force to reinstall v${targetVersion}.${p.reset}`);
  }
  line(ctx);
}

export function renderUpdateComplete(
  ctx: RenderContext,
  info: {
    currentVersion: string;
    targetTag: string;
    targetVersion: string;
    installedVersion: string;
    targetPath: string;
    sha256: string;
    bytes: number;
    elapsedMs: number;
    verifiedAttestation: boolean;
  }
): void {
  const { palette: p } = ctx;
  const sec = (info.elapsedMs / 1000).toFixed(1);
  const shortHash = `${info.sha256.slice(0, 8)}...${info.sha256.slice(-6)}`;
  line(ctx, checkLine(p, 'Download', `${formatBytes(info.bytes)} in ${sec}s`));
  line(ctx, checkLine(p, 'Checksum', `sha256 verified (${shortHash})`));
  if (info.verifiedAttestation) {
    line(ctx, checkLine(p, 'Provenance', 'GitHub Sigstore attestation verified'));
  }
  line(ctx, checkLine(p, 'Installed', `${info.installedVersion} -> ${info.targetPath}`));
  line(ctx);
  line(
    ctx,
    `  ${p.green}✓${p.reset} Updated bunqueue ${p.bold}v${info.currentVersion} -> v${info.targetVersion}${p.reset}`
  );
  line(ctx, `  ${p.dim}Release notes: ${blogUrlForTag(info.targetTag)}${p.reset}`);
  line(ctx);
}
