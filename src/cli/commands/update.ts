/**
 * `bunqueue update` (alias `upgrade`) self-update command orchestrator.
 * Supports standalone atomic self-update with SHA-256 verification and
 * rollback, plus `--check` and safe upgrade guidance for package managers.
 */

import { chmodSync, existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { stdoutColorEnabled } from '../../shared/colorSupport';
import { VERSION } from '../../shared/version';
import type { GlobalOptions } from '../globalOptions';
import {
  ensureTargetWritable,
  extractVerifiedBinary,
  runVersionSmokeCheck,
  swapBinaryAtomically,
  verifyArchiveSha256,
  verifyGitHubAttestation,
} from './updateArchive';
import { parseUpdateArgs, renderUpdateHelp } from './updateArgs';
import {
  compareSemver,
  detectInstallMethod,
  detectReleaseAsset,
  type InstallContext,
  type ReleaseAsset,
} from './updateDetect';
import {
  DEFAULT_DOWNLOAD_BASE,
  downloadFileWithProgress,
  downloadText,
  resolveLatestTag,
  validateDownloadBase,
} from './updateDownload';
import {
  checkLine,
  createRenderContext,
  emitUpdateHeader,
  renderCheckSummary,
  renderExternalManagerSummary,
  renderUpdateComplete,
  renderUpToDateSummary,
  type UpdateStatus,
} from './updateRender';

export { swapBinaryAtomically } from './updateArchive';

export interface UpdateRunnerDeps {
  readonly currentVersion: string;
  readonly downloadBase: string;
  readonly installContext: InstallContext;
  readonly asset: ReleaseAsset;
  readonly stdout: (chunk: string) => void;
  readonly stderr: (chunk: string) => void;
  readonly color: boolean;
  readonly truecolor?: boolean;
  readonly isTTY: boolean;
}

function emitJson(out: (s: string) => void, payload: unknown): void {
  out(`${JSON.stringify(payload, null, 2)}\n`);
}

/** Execute `bunqueue update` / `bunqueue upgrade`. Returns process exit code. */
export async function runUpdateCommand(
  args: readonly string[],
  options: GlobalOptions,
  overrides?: Partial<UpdateRunnerDeps>
): Promise<number> {
  const stdout = overrides?.stdout ?? ((s: string) => process.stdout.write(s));
  const stderr = overrides?.stderr ?? ((s: string) => process.stderr.write(s));

  let parsed;
  try {
    parsed = parseUpdateArgs(args, options.json);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    if (options.json) emitJson(stderr, { ok: false, error: msg });
    else stderr(`Error: ${msg}\n`);
    return 1;
  }

  if (parsed.help) {
    const text = renderUpdateHelp();
    if (parsed.json) emitJson(stdout, { ok: true, help: text });
    else stdout(`${text}\n`);
    return 0;
  }

  const color = !parsed.json && (overrides?.color ?? stdoutColorEnabled());
  const isTTY = overrides?.isTTY ?? Boolean(process.stdout.isTTY);
  const rctx = createRenderContext(stdout, color, overrides?.truecolor);
  const currentVersion = (overrides?.currentVersion ?? VERSION).replace(/^v/, '');

  let tempDir = '';
  try {
    const downloadBase = validateDownloadBase(
      overrides?.downloadBase ?? process.env.BUNQUEUE_DOWNLOAD_BASE ?? DEFAULT_DOWNLOAD_BASE
    );
    const installCtx = overrides?.installContext ?? detectInstallMethod();
    const asset = overrides?.asset ?? detectReleaseAsset();
    const targetTag = parsed.version ?? (await resolveLatestTag(downloadBase));
    const targetVersion = targetTag.replace(/^v/, '');
    const cmp = compareSemver(currentVersion, targetVersion);
    const status: UpdateStatus = cmp < 0 ? 'update-available' : cmp === 0 ? 'up-to-date' : 'ahead';

    if (parsed.check) {
      if (parsed.json) {
        emitJson(stdout, {
          ok: true,
          action: 'check',
          status,
          currentVersion,
          targetVersion,
          installMethod: installCtx.method,
          upgradeCommand: installCtx.upgradeHint,
        });
        return 0;
      }
      renderCheckSummary(rctx, { currentVersion, targetVersion, status, installCtx });
      return 0;
    }

    if (installCtx.method !== 'standalone') {
      if (parsed.json) {
        emitJson(stdout, {
          ok: true,
          action: 'external-manager',
          status,
          currentVersion,
          targetVersion,
          installMethod: installCtx.method,
          upgradeCommand: installCtx.upgradeHint,
        });
        return 0;
      }
      renderExternalManagerSummary(rctx, { currentVersion, targetVersion, status, installCtx });
      return 0;
    }

    if ((status === 'up-to-date' || (status === 'ahead' && !parsed.version)) && !parsed.force) {
      const action = status === 'ahead' ? 'ahead' : 'up-to-date';
      if (parsed.json) {
        emitJson(stdout, {
          ok: true,
          action,
          currentVersion,
          targetVersion,
          path: installCtx.resolvedPath,
        });
        return 0;
      }
      renderUpToDateSummary(rctx, currentVersion, targetVersion, asset, status === 'ahead');
      return 0;
    }

    ensureTargetWritable(installCtx.resolvedPath, asset.os === 'windows' ? 'win32' : asset.os);

    if (!parsed.json) {
      emitUpdateHeader(rctx, currentVersion, `${asset.os}/${asset.arch}${asset.libc}`);
      stdout(
        `${checkLine(rctx.palette, 'Target', `${asset.os}/${asset.arch}${asset.libc} (${asset.archiveName})`)}\n`
      );
      stdout(`${checkLine(rctx.palette, 'Version', `v${currentVersion} -> v${targetVersion}`)}\n`);
    }

    tempDir = mkdtempSync(join(tmpdir(), 'bunqueue-update-'));
    chmodSync(tempDir, 0o700);
    const archivePath = join(tempDir, asset.archiveName);
    const archiveUrl = `${downloadBase}/releases/download/${targetTag}/${asset.archiveName}`;
    const sumsUrl = `${downloadBase}/releases/download/${targetTag}/SHA256SUMS`;

    const dl = await downloadFileWithProgress(archiveUrl, archivePath, {
      showProgress: !parsed.json && isTTY,
      accent: rctx.palette.accent,
      write: stdout,
    });
    const sumsText = await downloadText(sumsUrl);
    const sha256 = verifyArchiveSha256(archivePath, sumsText, asset.archiveName);
    if (parsed.verifyAttestation) verifyGitHubAttestation(archivePath);

    const stagedBin = extractVerifiedBinary(archivePath, asset, tempDir);
    runVersionSmokeCheck(stagedBin);
    const installedVersion = swapBinaryAtomically(
      stagedBin,
      installCtx.resolvedPath,
      asset.os === 'windows'
    );

    if (parsed.json) {
      emitJson(stdout, {
        ok: true,
        action: 'updated',
        previousVersion: currentVersion,
        targetVersion,
        installedVersion,
        path: installCtx.resolvedPath,
        sha256,
        bytes: dl.bytes,
      });
      return 0;
    }

    renderUpdateComplete(rctx, {
      currentVersion,
      targetTag,
      targetVersion,
      installedVersion,
      targetPath: installCtx.resolvedPath,
      sha256,
      bytes: dl.bytes,
      elapsedMs: dl.elapsedMs,
      verifiedAttestation: parsed.verifyAttestation,
    });
    return 0;
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    if (parsed.json) emitJson(stderr, { ok: false, error: msg });
    else stderr(`${color ? '\x1b[1;31mError:\x1b[0m' : 'Error:'} ${msg}\n`);
    return 1;
  } finally {
    if (tempDir && existsSync(tempDir)) rmSync(tempDir, { recursive: true, force: true });
  }
}
