/**
 * Fail-closed SHA-256 checksum verification, optional Sigstore attestation,
 * safe single-entry archive extraction, and atomic binary replacement with
 * smoke-check rollback for `bunqueue update`.
 */

import { createHash, randomBytes } from 'node:crypto';
import {
  accessSync,
  chmodSync,
  closeSync,
  constants as fsConstants,
  existsSync,
  fchmodSync,
  lstatSync,
  openSync,
  readSync,
  renameSync,
  rmSync,
  writeFileSync,
  writeSync,
} from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import type { ReleaseAsset } from './updateDetect';
import { DEFAULT_REPO } from './updateDownload';

const SHA256_HEX_RE = /^[0-9a-f]{64}$/;

/** Extract expected SHA-256 hex digest for `archiveName` from `SHA256SUMS`. */
export function parseSha256Sums(sumsText: string, archiveName: string): string {
  for (const rawLine of sumsText.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line) continue;
    const match = /^([0-9a-fA-F]{64})\s+\*?(.+)$/.exec(line);
    if (match?.[2]?.trim() === archiveName) {
      const digest = match[1].toLowerCase();
      if (!SHA256_HEX_RE.test(digest)) {
        throw new Error(`Malformed SHA-256 digest in SHA256SUMS for ${archiveName}`);
      }
      return digest;
    }
  }
  throw new Error(`Missing entry for ${archiveName} in SHA256SUMS`);
}

/** Fail-closed streaming SHA-256 verification of a downloaded archive against `SHA256SUMS`. */
export function verifyArchiveSha256(
  archivePath: string,
  sumsText: string,
  archiveName: string
): string {
  const expected = parseSha256Sums(sumsText, archiveName);
  const hash = createHash('sha256');
  const fd = openSync(archivePath, fsConstants.O_RDONLY);
  try {
    const chunk = Buffer.allocUnsafe(1024 * 1024);
    let read = 0;
    while ((read = readSync(fd, chunk, 0, chunk.byteLength, null)) > 0) {
      hash.update(chunk.subarray(0, read));
    }
  } finally {
    closeSync(fd);
  }
  const actual = hash.digest('hex').toLowerCase();
  if (actual !== expected) {
    throw new Error(
      `SHA-256 checksum mismatch for ${archiveName} (expected ${expected}, got ${actual})`
    );
  }
  return actual;
}

/** Optional GitHub Sigstore build provenance verification via `gh`. */
export function verifyGitHubAttestation(archivePath: string, repo = DEFAULT_REPO): void {
  const res = Bun.spawnSync(['gh', 'attestation', 'verify', archivePath, '--repo', repo]);
  if (res.exitCode !== 0) {
    const detail = res.stderr.toString().trim() || 'gh CLI not installed or verification failed';
    throw new Error(`Sigstore attestation verification failed: ${detail}`);
  }
}

function extractTarGzSafely(archivePath: string, binName: string, workDir: string): string {
  const list = Bun.spawnSync(['tar', '-tzf', archivePath]);
  if (list.exitCode !== 0) {
    throw new Error(`Corrupt tar.gz archive: ${list.stderr.toString().trim()}`);
  }
  const entries = list.stdout
    .toString()
    .split(/\r?\n/)
    .map((e) => e.trim())
    .filter(Boolean);
  if (entries.length !== 1) {
    throw new Error(`Archive must contain exactly 1 binary entry (found ${entries.length})`);
  }
  const clean = entries[0].replace(/^\.\//, '');
  if (
    !clean ||
    clean.startsWith('/') ||
    clean.includes('..') ||
    clean.includes('/') ||
    clean.includes('\\')
  ) {
    throw new Error(`Refusing archive with unsafe path: ${entries[0]}`);
  }
  if (clean !== binName) {
    throw new Error(`Unexpected entry in archive: ${entries[0]} (expected ${binName})`);
  }
  const extract = Bun.spawnSync(['tar', '-xzf', archivePath, '-C', workDir]);
  if (extract.exitCode !== 0) {
    throw new Error(`Failed to extract archive: ${extract.stderr.toString().trim()}`);
  }
  const stagedPath = join(workDir, binName);
  const st = lstatSync(stagedPath);
  if (st.isSymbolicLink() || !st.isFile()) {
    throw new Error(`Extracted entry is missing or not a regular file: ${binName}`);
  }
  chmodSync(stagedPath, 0o755);
  return stagedPath;
}

function extractZipSafelyWindows(archivePath: string, binName: string, workDir: string): string {
  const scriptPath = join(workDir, 'extract.ps1');
  const extractDir = resolve(workDir, 'extract');
  // Pass all paths as positional PowerShell parameters to eliminate quote-escaping bugs.
  const script = [
    'param([string]$ArchivePath, [string]$ExtractDir, [string]$BinName)',
    "$ErrorActionPreference = 'Stop'",
    'Add-Type -AssemblyName System.IO.Compression.FileSystem',
    'New-Item -ItemType Directory -Path $ExtractDir -Force | Out-Null',
    '$extractFull = [System.IO.Path]::GetFullPath($ExtractDir)',
    '$zip = [System.IO.Compression.ZipFile]::OpenRead($ArchivePath)',
    'try {',
    '  if ($zip.Entries.Count -ne 1 -or $zip.Entries[0].FullName -ne $BinName) { throw "Unexpected archive entry" }',
    '  $dest = [System.IO.Path]::GetFullPath((Join-Path $extractFull $zip.Entries[0].FullName))',
    '  if (-not $dest.StartsWith($extractFull + [System.IO.Path]::DirectorySeparatorChar)) { throw "Unsafe zip path" }',
    '  [System.IO.Compression.ZipFileExtensions]::ExtractToFile($zip.Entries[0], $dest, $true)',
    '} finally { $zip.Dispose() }',
  ].join('\n');
  writeFileSync(scriptPath, script, 'utf8');
  const shell = Bun.which('pwsh') ?? 'powershell';
  const res = Bun.spawnSync([
    shell,
    '-NoProfile',
    '-NonInteractive',
    '-File',
    scriptPath,
    archivePath,
    extractDir,
    binName,
  ]);
  if (res.exitCode !== 0) {
    throw new Error(`Failed to extract zip archive: ${res.stderr.toString().trim()}`);
  }
  const stagedPath = join(extractDir, binName);
  const st = lstatSync(stagedPath);
  if (st.isSymbolicLink() || !st.isFile()) {
    throw new Error(`Extracted entry is missing or not a regular file: ${binName}`);
  }
  return stagedPath;
}

/** Safely extract the single expected binary from a verified release archive. */
export function extractVerifiedBinary(
  archivePath: string,
  asset: ReleaseAsset,
  workDir: string
): string {
  if (asset.os === 'windows') {
    return extractZipSafelyWindows(archivePath, asset.binName, workDir);
  }
  return extractTarGzSafely(archivePath, asset.binName, workDir);
}

/** Run `--version` smoke check against a staged or installed binary. */
export function runVersionSmokeCheck(binPath: string): string {
  const res = Bun.spawnSync([binPath, '--version']);
  const out = res.stdout.toString().trim() || res.stderr.toString().trim();
  if (res.exitCode !== 0) {
    throw new Error(`Smoke check failed for ${binPath}: ${out || `exit ${res.exitCode}`}`);
  }
  return out;
}

/** Verify write access to target directory and binary before downloading. */
export function ensureTargetWritable(targetBin: string, platform: string): void {
  const dir = dirname(targetBin);
  try {
    accessSync(dir, fsConstants.W_OK);
    if (existsSync(targetBin)) accessSync(targetBin, fsConstants.W_OK);
  } catch {
    throw new Error(
      platform === 'win32'
        ? `Run your terminal as Administrator to update ${targetBin}`
        : `Permission denied writing ${targetBin}. Try: sudo bunqueue update`
    );
  }
}

/** Copy a file exclusively without following symlinks (O_CREAT|O_EXCL|O_NOFOLLOW). */
function copyFileExclusively(srcPath: string, destPath: string, mode: number | null): void {
  const noFollow = fsConstants.O_NOFOLLOW ?? 0;
  const srcFd = openSync(srcPath, fsConstants.O_RDONLY);
  let dstFd = -1;
  try {
    dstFd = openSync(
      destPath,
      fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL | noFollow,
      0o600
    );
    const buf = Buffer.allocUnsafe(256 * 1024);
    let read = 0;
    while ((read = readSync(srcFd, buf, 0, buf.byteLength, null)) > 0) {
      let written = 0;
      while (written < read) {
        written += writeSync(dstFd, buf, written, read - written);
      }
    }
    if (mode !== null) fchmodSync(dstFd, mode);
  } finally {
    if (dstFd >= 0) closeSync(dstFd);
    closeSync(srcFd);
  }
}

/** Atomically swap staged binary into `targetBin` with symlink-safe staging and smoke-check rollback. */
export function swapBinaryAtomically(
  stagedBin: string,
  targetBin: string,
  isWindows: boolean
): string {
  const suffix = randomBytes(12).toString('hex');
  const tmpTarget = `${targetBin}.tmp.${suffix}`;
  const backup = isWindows ? `${targetBin}.old.${suffix}` : `${targetBin}.prev.${suffix}`;
  const hadPrev = existsSync(targetBin);
  let backupCreated = false;
  let swapped = false;
  let smokePhase = false;

  try {
    copyFileExclusively(stagedBin, tmpTarget, isWindows ? null : 0o755);

    if (isWindows) {
      if (hadPrev) {
        renameSync(targetBin, backup);
        backupCreated = true;
        swapped = true;
      }
      renameSync(tmpTarget, targetBin);
      swapped = true;
    } else {
      if (hadPrev) {
        copyFileExclusively(targetBin, backup, 0o755);
        backupCreated = true;
      }
      renameSync(tmpTarget, targetBin);
      swapped = true;
    }

    smokePhase = true;
    const verifiedVersion = runVersionSmokeCheck(targetBin);
    if (!isWindows && backupCreated && existsSync(backup)) rmSync(backup, { force: true });
    return verifiedVersion;
  } catch (err) {
    try {
      if (existsSync(tmpTarget)) rmSync(tmpTarget, { force: true });
      if (swapped) {
        if (hadPrev && backupCreated && existsSync(backup)) renameSync(backup, targetBin);
        else if (!hadPrev && existsSync(targetBin)) rmSync(targetBin, { force: true });
      } else if (backupCreated && existsSync(backup)) {
        rmSync(backup, { force: true });
      }
    } catch {
      // Best-effort rollback; surface original error.
    }
    const reason = err instanceof Error ? err.message : String(err);
    if (smokePhase) {
      throw new Error(`Post-install smoke check failed; restored previous binary (${reason})`);
    }
    if (swapped) {
      throw new Error(`Failed to swap updated binary; restored previous binary (${reason})`);
    }
    throw new Error(`Failed to stage updated binary (${reason})`);
  }
}
