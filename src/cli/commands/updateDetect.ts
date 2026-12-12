/**
 * Install-method classification, semver comparison, and release asset detection
 * for `bunqueue update`.
 */

import { existsSync, realpathSync } from 'node:fs';
import { basename } from 'node:path';

export type InstallMethod =
  'standalone' | 'homebrew' | 'bun-global' | 'npm-global' | 'docker' | 'source-dev';

export interface InstallContext {
  readonly method: InstallMethod;
  readonly execPath: string;
  readonly resolvedPath: string;
  readonly upgradeHint: string;
}

export interface ReleaseAsset {
  readonly os: 'darwin' | 'linux' | 'windows';
  readonly arch: 'x64' | 'arm64';
  readonly libc: '' | '-musl';
  readonly binName: string;
  readonly archiveName: string;
}

interface ParsedSemver {
  readonly major: number;
  readonly minor: number;
  readonly patch: number;
  readonly prerelease: readonly string[];
}

function parseSemver(version: string): ParsedSemver {
  const clean = version.trim().replace(/^v/, '').replace(/\+.*$/, '');
  const dashIdx = clean.indexOf('-');
  const core = dashIdx === -1 ? clean : clean.slice(0, dashIdx);
  const pre = dashIdx === -1 ? [] : clean.slice(dashIdx + 1).split('.');
  const [majorStr, minorStr, patchStr] = core.split('.');
  return {
    major: Number.parseInt(majorStr ?? '0', 10) || 0,
    minor: Number.parseInt(minorStr ?? '0', 10) || 0,
    patch: Number.parseInt(patchStr ?? '0', 10) || 0,
    prerelease: pre,
  };
}

function compareIdentifiers(a: string, b: string): -1 | 0 | 1 {
  const aNum = /^[0-9]+$/.test(a);
  const bNum = /^[0-9]+$/.test(b);
  if (aNum && bNum) {
    const diff = Number(a) - Number(b);
    return diff < 0 ? -1 : diff > 0 ? 1 : 0;
  }
  if (aNum) return -1;
  if (bNum) return 1;
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Compare two semantic versions: -1 if a < b, 0 if equal, 1 if a > b. */
export function compareSemver(a: string, b: string): -1 | 0 | 1 {
  const pa = parseSemver(a);
  const pb = parseSemver(b);
  for (const [x, y] of [
    [pa.major, pb.major],
    [pa.minor, pb.minor],
    [pa.patch, pb.patch],
  ] as const) {
    if (x !== y) return x < y ? -1 : 1;
  }
  const aPre = pa.prerelease;
  const bPre = pb.prerelease;
  if (aPre.length === 0 && bPre.length === 0) return 0;
  if (aPre.length === 0) return 1;
  if (bPre.length === 0) return -1;
  const len = Math.max(aPre.length, bPre.length);
  for (let i = 0; i < len; i++) {
    const x = aPre[i];
    const y = bPre[i];
    if (x === undefined) return -1;
    if (y === undefined) return 1;
    const cmp = compareIdentifiers(x, y);
    if (cmp !== 0) return cmp;
  }
  return 0;
}

function safeRealpath(path: string, resolver: (p: string) => string): string {
  try {
    return resolver(path);
  } catch {
    return path;
  }
}

function isRunningInDocker(): boolean {
  return existsSync('/.dockerenv') || existsSync('/run/.containerenv');
}

function isCompiledBunBinary(execPath: string, argv1: string): boolean {
  const base = basename(execPath).toLowerCase();
  const isBunRuntime = base === 'bun' || base === 'bun.exe';
  if (!isBunRuntime) return true;
  return argv1.startsWith('/$bunfs/') || argv1.startsWith('B:\\~BUN\\');
}

/** Detect how bunqueue was installed so `update` never corrupts a package manager. */
export function detectInstallMethod(opts?: {
  execPath?: string;
  argv1?: string;
  isDocker?: boolean;
  realpath?: (p: string) => string;
}): InstallContext {
  const execPath = opts?.execPath ?? process.execPath;
  const argv1 = opts?.argv1 ?? process.argv[1] ?? '';
  const resolve = opts?.realpath ?? realpathSync;
  const resolvedExec = safeRealpath(execPath, resolve);
  const resolvedArgv = argv1 ? safeRealpath(argv1, resolve) : '';
  const normExec = resolvedExec.replace(/\\/g, '/').toLowerCase();
  const normArgv = resolvedArgv.replace(/\\/g, '/').toLowerCase();

  if (opts?.isDocker ?? isRunningInDocker()) {
    return {
      method: 'docker',
      execPath,
      resolvedPath: resolvedExec,
      upgradeHint: 'docker pull ghcr.io/egeominotti/bunqueue:latest',
    };
  }

  if (
    normExec.includes('/cellar/bunqueue/') ||
    normExec.includes('/homebrew/') ||
    normExec.includes('/linuxbrew/')
  ) {
    return {
      method: 'homebrew',
      execPath,
      resolvedPath: resolvedExec,
      upgradeHint: 'brew upgrade bunqueue',
    };
  }

  if (!isCompiledBunBinary(execPath, argv1)) {
    if (normArgv.includes('/.bun/install/global/') || normArgv.includes('/.bun/bin/')) {
      return {
        method: 'bun-global',
        execPath,
        resolvedPath: resolvedArgv || resolvedExec,
        upgradeHint: 'bun add -g bunqueue@latest',
      };
    }
    if (normArgv.includes('/node_modules/')) {
      return {
        method: 'npm-global',
        execPath,
        resolvedPath: resolvedArgv || resolvedExec,
        upgradeHint: 'npm install -g bunqueue@latest',
      };
    }
    return {
      method: 'source-dev',
      execPath,
      resolvedPath: resolvedArgv || resolvedExec,
      upgradeHint: 'git pull && bun install',
    };
  }

  return {
    method: 'standalone',
    execPath,
    resolvedPath: resolvedExec,
    upgradeHint: 'bunqueue update',
  };
}

function detectRosetta(): boolean {
  if (process.platform !== 'darwin' || process.arch !== 'x64') return false;
  try {
    const res = Bun.spawnSync(['sysctl', '-n', 'sysctl.proc_translated']);
    return res.exitCode === 0 && res.stdout.toString().trim() === '1';
  } catch {
    return false;
  }
}

function detectLinuxMusl(): boolean {
  if (process.platform !== 'linux') return false;
  if (existsSync('/etc/alpine-release')) return true;
  const hasMusl = existsSync('/lib/ld-musl-x86_64.so.1') || existsSync('/lib/ld-musl-aarch64.so.1');
  const hasGlibc =
    existsSync('/lib64/ld-linux-x86-64.so.2') ||
    existsSync('/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2') ||
    existsSync('/lib/ld-linux-aarch64.so.1') ||
    existsSync('/lib/aarch64-linux-gnu/ld-linux-aarch64.so.1');
  return hasMusl && !hasGlibc;
}

/** Resolve the official GitHub Release binary & archive names for this host. */
export function detectReleaseAsset(opts?: {
  platform?: string;
  arch?: string;
  isMusl?: boolean;
  isRosetta?: boolean;
}): ReleaseAsset {
  const platform = opts?.platform ?? process.platform;
  let os: ReleaseAsset['os'];
  if (platform === 'darwin') os = 'darwin';
  else if (platform === 'linux') os = 'linux';
  else if (platform === 'win32') os = 'windows';
  else throw new Error(`Unsupported OS for self-update: ${platform}`);

  const rawArch = opts?.arch ?? process.arch;
  let arch: ReleaseAsset['arch'];
  if (rawArch === 'arm64' || rawArch === 'aarch64') arch = 'arm64';
  else if (rawArch === 'x64' || rawArch === 'x86_64' || rawArch === 'amd64') arch = 'x64';
  else throw new Error(`Unsupported architecture for self-update: ${rawArch}`);

  if (os === 'darwin' && arch === 'x64' && (opts?.isRosetta ?? detectRosetta())) {
    arch = 'arm64';
  }

  const libc: ReleaseAsset['libc'] =
    os === 'linux' && (opts?.isMusl ?? detectLinuxMusl()) ? '-musl' : '';

  if (os === 'windows') {
    const binName = `bunqueue-windows-${arch}.exe`;
    return { os, arch, libc: '', binName, archiveName: `bunqueue-windows-${arch}.zip` };
  }

  const binName = `bunqueue-${os}-${arch}${libc}`;
  return { os, arch, libc, binName, archiveName: `${binName}.tar.gz` };
}
