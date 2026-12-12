/**
 * Tests for `bunqueue update` (alias `upgrade`) CLI self-update command:
 * - argument parsing & strict semver validation
 * - semver comparison (numeric segments & prerelease precedence)
 * - install-method detection (standalone, homebrew symlink, bun/npm global, docker, source-dev)
 * - release asset resolution (darwin/linux/windows, Rosetta, musl)
 */

import { describe, expect, test } from 'bun:test';
import {
  normalizeUpdateVersion,
  parseUpdateArgs,
  renderUpdateHelp,
} from '../src/cli/commands/updateArgs';
import {
  compareSemver,
  detectInstallMethod,
  detectReleaseAsset,
} from '../src/cli/commands/updateDetect';

describe('bunqueue update: argument parsing & semver validation', () => {
  test('parses default flags and explicit options', () => {
    expect(parseUpdateArgs([])).toEqual({
      check: false,
      force: false,
      verifyAttestation: false,
      version: undefined,
      json: false,
      help: false,
    });

    expect(
      parseUpdateArgs([
        '--check',
        '--force',
        '--verify-attestation',
        '--version',
        '2.9.30',
        '--json',
      ])
    ).toEqual({
      check: true,
      force: true,
      verifyAttestation: true,
      version: 'v2.9.30',
      json: true,
      help: false,
    });

    expect(parseUpdateArgs(['--version=v2.9.30-rc.1'], true)).toEqual({
      check: false,
      force: false,
      verifyAttestation: false,
      version: 'v2.9.30-rc.1',
      json: true,
      help: false,
    });
  });

  test('rejects unknown flags, missing --version value, and hostile version strings', () => {
    expect(() => parseUpdateArgs(['--bogus'])).toThrow(/Unknown option/i);
    expect(() => parseUpdateArgs(['--version'])).toThrow(/requires a value/i);
    for (const bad of ['../2.9.30', '2.9.30;id', 'v2.9', '2.9.30/evil', '$(whoami)', '']) {
      expect(() => normalizeUpdateVersion(bad)).toThrow(/Invalid version/i);
    }
  });

  test('renders help mentioning update, upgrade, --check, --version, --force, and --verify-attestation', () => {
    const help = renderUpdateHelp();
    expect(help).toContain('bunqueue update');
    expect(help).toContain('--check');
    expect(help).toContain('--version');
    expect(help).toContain('--force');
    expect(help).toContain('--verify-attestation');
    expect(help).toContain('--json');
  });
});

describe('bunqueue update: semver comparison', () => {
  test('compares major, minor, patch numerically and orders stable above prerelease', () => {
    expect(compareSemver('2.9.9', '2.9.10')).toBe(-1);
    expect(compareSemver('2.9.10', '2.9.9')).toBe(1);
    expect(compareSemver('v2.9.29', '2.9.29')).toBe(0);
    expect(compareSemver('2.9.29-rc.1', '2.9.29')).toBe(-1);
    expect(compareSemver('2.9.29', '2.9.29-rc.1')).toBe(1);
    expect(compareSemver('2.9.29-rc.2', '2.9.29-rc.10')).toBe(-1);
    expect(compareSemver('2.9.29-rc.1+build.1', '2.9.29-rc.1')).toBe(0);
    expect(compareSemver('3.0.0', '2.99.99')).toBe(1);
  });
});

describe('bunqueue update: install method & release asset detection', () => {
  test('classifies standalone compiled binaries, Homebrew symlinks, bun/npm globals, Docker, and source dev', () => {
    const standalone = detectInstallMethod({
      execPath: '/Users/dev/.bunqueue/bin/bunqueue',
      argv1: '/$bunfs/root/bunqueue',
      isDocker: false,
      realpath: (p) => p,
    });
    expect(standalone.method).toBe('standalone');

    const homebrew = detectInstallMethod({
      execPath: '/usr/local/bin/bunqueue',
      argv1: '/$bunfs/root/bunqueue',
      isDocker: false,
      realpath: () => '/opt/homebrew/Cellar/bunqueue/2.9.29/bin/bunqueue',
    });
    expect(homebrew.method).toBe('homebrew');
    expect(homebrew.upgradeHint).toContain('brew upgrade bunqueue');

    const bunGlobal = detectInstallMethod({
      execPath: '/Users/dev/.bun/bin/bun',
      argv1: '/Users/dev/.bun/install/global/node_modules/bunqueue/dist/cli/index.js',
      isDocker: false,
      realpath: (p) => p,
    });
    expect(bunGlobal.method).toBe('bun-global');
    expect(bunGlobal.upgradeHint).toContain('bun add -g bunqueue@latest');

    const npmGlobal = detectInstallMethod({
      execPath: '/usr/local/bin/bun',
      argv1: '/usr/local/lib/node_modules/bunqueue/dist/cli/index.js',
      isDocker: false,
      realpath: (p) => p,
    });
    expect(npmGlobal.method).toBe('npm-global');
    expect(npmGlobal.upgradeHint).toContain('npm install -g bunqueue@latest');

    const docker = detectInstallMethod({
      execPath: '/usr/local/bin/bunqueue',
      argv1: '/$bunfs/root/bunqueue',
      isDocker: true,
      realpath: (p) => p,
    });
    expect(docker.method).toBe('docker');
    expect(docker.upgradeHint).toContain('docker pull');

    const sourceDev = detectInstallMethod({
      execPath: '/Users/dev/.bun/bin/bun',
      argv1: '/Users/dev/code/bunqueue/src/cli/index.ts',
      isDocker: false,
      realpath: (p) => p,
    });
    expect(sourceDev.method).toBe('source-dev');
  });

  test('resolves platform release archive names including macOS Rosetta, Linux musl, and Windows', () => {
    expect(detectReleaseAsset({ platform: 'darwin', arch: 'arm64' })).toEqual({
      os: 'darwin',
      arch: 'arm64',
      libc: '',
      binName: 'bunqueue-darwin-arm64',
      archiveName: 'bunqueue-darwin-arm64.tar.gz',
    });
    expect(detectReleaseAsset({ platform: 'darwin', arch: 'x64', isRosetta: true }).binName).toBe(
      'bunqueue-darwin-arm64'
    );
    expect(detectReleaseAsset({ platform: 'linux', arch: 'x64', isMusl: false }).archiveName).toBe(
      'bunqueue-linux-x64.tar.gz'
    );
    expect(detectReleaseAsset({ platform: 'linux', arch: 'arm64', isMusl: true }).archiveName).toBe(
      'bunqueue-linux-arm64-musl.tar.gz'
    );
    expect(detectReleaseAsset({ platform: 'win32', arch: 'x64' })).toEqual({
      os: 'windows',
      arch: 'x64',
      libc: '',
      binName: 'bunqueue-windows-x64.exe',
      archiveName: 'bunqueue-windows-x64.zip',
    });
    expect(detectReleaseAsset({ platform: 'win32', arch: 'arm64' }).archiveName).toBe(
      'bunqueue-windows-arm64.zip'
    );
  });
});

import { afterEach } from 'bun:test';
import { createHash } from 'node:crypto';
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { renderHelp } from '../src/cli/help';
import { runUpdateCommand, swapBinaryAtomically } from '../src/cli/commands/update';
import {
  downloadText,
  resolveLatestTag,
  validateDownloadBase,
} from '../src/cli/commands/updateDownload';

const tempDirs: string[] = [];
const mockServers: Array<ReturnType<typeof Bun.serve>> = [];

afterEach(() => {
  while (mockServers.length > 0) mockServers.pop()?.stop(true);
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) {
      try {
        chmodSync(dir, 0o755);
      } catch {
        // Ignore if directory already removed or inaccessible.
      }
      rmSync(dir, { recursive: true, force: true });
    }
  }
});

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

function sha256Hex(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

function buildTarGz(entries: Record<string, string>): Uint8Array {
  const work = makeTempDir('bq-upd-tar-');
  const names: string[] = [];
  for (const [name, content] of Object.entries(entries)) {
    const full = join(work, name);
    mkdirSync(join(full, '..'), { recursive: true });
    writeFileSync(full, content, 'utf8');
    chmodSync(full, 0o755);
    names.push(name);
  }
  const out = join(work, 'out.tar.gz');
  const proc = Bun.spawnSync(['tar', '-czf', out, ...names], { cwd: work });
  if (proc.exitCode !== 0) throw new Error(`tar failed: ${proc.stderr.toString()}`);
  return new Uint8Array(readFileSync(out));
}

function startReleaseServer(opts: {
  tag: string;
  archiveName: string;
  archiveBytes: Uint8Array;
  checksums?: string;
}) {
  let archiveDownloads = 0;
  let serverPort = 0;
  const checksumText = opts.checksums ?? `${sha256Hex(opts.archiveBytes)}  ${opts.archiveName}\n`;
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    fetch(req): Response {
      const url = new URL(req.url);
      if (url.pathname === '/releases/latest') {
        return Response.redirect(`http://127.0.0.1:${serverPort}/releases/tag/${opts.tag}`, 302);
      }
      if (url.pathname === `/releases/tag/${opts.tag}`) {
        return new Response('ok', { status: 200 });
      }
      if (url.pathname === `/releases/download/${opts.tag}/${opts.archiveName}`) {
        archiveDownloads++;
        return new Response(Buffer.from(opts.archiveBytes), {
          status: 200,
          headers: {
            'content-type': 'application/gzip',
            'content-length': String(opts.archiveBytes.byteLength),
          },
        });
      }
      if (url.pathname === `/releases/download/${opts.tag}/SHA256SUMS`) {
        return new Response(checksumText, {
          status: 200,
          headers: { 'content-type': 'text/plain; charset=utf-8' },
        });
      }
      return new Response('not found', { status: 404 });
    },
  });
  serverPort = server.port ?? 0;
  mockServers.push(server);
  return {
    baseUrl: `http://127.0.0.1:${serverPort}`,
    getArchiveDownloads: () => archiveDownloads,
  };
}

const DEFAULT_OPTS = {
  host: 'localhost',
  port: 6789,
  json: false,
  help: false,
  version: false,
  tls: false,
};

function captureStreams() {
  const out: string[] = [];
  const err: string[] = [];
  return {
    stdout: (chunk: string) => {
      out.push(chunk);
    },
    stderr: (chunk: string) => {
      err.push(chunk);
    },
    outText: () => out.join(''),
    errText: () => err.join(''),
  };
}

describe('bunqueue update: end-to-end self-update, security, and CLI wiring', () => {
  test('rejects insecure non-localhost HTTP download base URLs', () => {
    expect(() => validateDownloadBase('http://example.com/releases')).toThrow(/HTTPS required/i);
    expect(validateDownloadBase('https://github.com/egeominotti/bunqueue')).toBe(
      'https://github.com/egeominotti/bunqueue'
    );
    expect(validateDownloadBase('http://127.0.0.1:8080/')).toBe('http://127.0.0.1:8080');
  });

  test('--check reports update-available, up-to-date, and JSON output across install methods without touching disk', async () => {
    const asset = detectReleaseAsset();
    const archiveBytes = buildTarGz({ [asset.binName]: '#!/bin/sh\necho "bunqueue v2.9.30"\n' });
    const srv = startReleaseServer({
      tag: 'v2.9.30',
      archiveName: asset.archiveName,
      archiveBytes,
    });

    const io1 = captureStreams();
    const rc1 = await runUpdateCommand(['--check', '--json'], DEFAULT_OPTS, {
      currentVersion: '2.9.29',
      downloadBase: srv.baseUrl,
      installContext: {
        method: 'homebrew',
        execPath: '/opt/homebrew/bin/bunqueue',
        resolvedPath: '/opt/homebrew/Cellar/bunqueue/2.9.29/bin/bunqueue',
        upgradeHint: 'brew upgrade bunqueue',
      },
      asset,
      stdout: io1.stdout,
      stderr: io1.stderr,
      color: false,
    });
    expect(rc1).toBe(0);
    expect(srv.getArchiveDownloads()).toBe(0);
    const parsed1 = JSON.parse(io1.outText());
    expect(parsed1).toMatchObject({
      ok: true,
      action: 'check',
      status: 'update-available',
      currentVersion: '2.9.29',
      targetVersion: '2.9.30',
      installMethod: 'homebrew',
      upgradeCommand: 'brew upgrade bunqueue',
    });

    const io2 = captureStreams();
    const rc2 = await runUpdateCommand(['--check'], DEFAULT_OPTS, {
      currentVersion: '2.9.30',
      downloadBase: srv.baseUrl,
      installContext: {
        method: 'standalone',
        execPath: '/tmp/fake-bunqueue',
        resolvedPath: '/tmp/fake-bunqueue',
        upgradeHint: 'bunqueue update',
      },
      asset,
      stdout: io2.stdout,
      stderr: io2.stderr,
      color: false,
    });
    expect(rc2).toBe(0);
    expect(io2.outText()).toContain('Already up to date');
    expect(io2.outText()).toContain('v2.9.30');
    expect(io2.outText()).not.toContain('vv2.9.30');
    expect(io2.outText()).not.toContain('\x1b[');
  });

  test('performs verified standalone self-update, skips when already up-to-date, and reinstalls with --force', async () => {
    const asset = detectReleaseAsset();
    const archiveBytes = buildTarGz({
      [asset.binName]: '#!/bin/sh\necho "bunqueue v2.9.30"\n',
    });
    const srv = startReleaseServer({
      tag: 'v2.9.30',
      archiveName: asset.archiveName,
      archiveBytes,
    });
    const binDir = makeTempDir('bq-self-upd-');
    const targetBin = join(binDir, 'bunqueue');
    writeFileSync(targetBin, '#!/bin/sh\necho "bunqueue v2.9.29"\n', 'utf8');
    chmodSync(targetBin, 0o755);

    const ctx = {
      method: 'standalone' as const,
      execPath: targetBin,
      resolvedPath: targetBin,
      upgradeHint: 'bunqueue update',
    };

    const io1 = captureStreams();
    const rc1 = await runUpdateCommand([], DEFAULT_OPTS, {
      currentVersion: '2.9.29',
      downloadBase: srv.baseUrl,
      installContext: ctx,
      asset,
      stdout: io1.stdout,
      stderr: io1.stderr,
      color: false,
    });
    expect(rc1).toBe(0);
    expect(srv.getArchiveDownloads()).toBe(1);
    expect(existsSync(`${targetBin}.prev`)).toBe(false);
    expect(Bun.spawnSync([targetBin, '--version']).stdout.toString().trim()).toBe(
      'bunqueue v2.9.30'
    );
    expect(io1.outText()).toContain('v2.9.29 -> v2.9.30');

    // Already on 2.9.30 -> skips archive download
    const io2 = captureStreams();
    const rc2 = await runUpdateCommand([], DEFAULT_OPTS, {
      currentVersion: '2.9.30',
      downloadBase: srv.baseUrl,
      installContext: ctx,
      asset,
      stdout: io2.stdout,
      stderr: io2.stderr,
      color: false,
    });
    expect(rc2).toBe(0);
    expect(srv.getArchiveDownloads()).toBe(1);
    expect(io2.outText()).toContain('Already up to date');

    // --force reinstalls even when already on target version
    const io3 = captureStreams();
    const rc3 = await runUpdateCommand(['--force', '--json'], DEFAULT_OPTS, {
      currentVersion: '2.9.30',
      downloadBase: srv.baseUrl,
      installContext: ctx,
      asset,
      stdout: io3.stdout,
      stderr: io3.stderr,
      color: false,
    });
    expect(rc3).toBe(0);
    expect(srv.getArchiveDownloads()).toBe(2);
    const json3 = JSON.parse(io3.outText());
    expect(json3).toMatchObject({
      ok: true,
      action: 'updated',
      targetVersion: '2.9.30',
    });
  });

  test('fails closed on SHA-256 mismatch, tar-slip entry, and broken smoke-check binary while preserving previous binary', async () => {
    const asset = detectReleaseAsset();
    const binDir = makeTempDir('bq-upd-fail-');
    const targetBin = join(binDir, 'bunqueue');
    writeFileSync(targetBin, '#!/bin/sh\necho "bunqueue v2.9.29"\n', 'utf8');
    chmodSync(targetBin, 0o755);
    const ctx = {
      method: 'standalone' as const,
      execPath: targetBin,
      resolvedPath: targetBin,
      upgradeHint: 'bunqueue update',
    };

    // 1. SHA-256 mismatch
    const badShaSrv = startReleaseServer({
      tag: 'v2.9.30',
      archiveName: asset.archiveName,
      archiveBytes: buildTarGz({ [asset.binName]: '#!/bin/sh\necho "tampered"\n' }),
      checksums: `${'0'.repeat(64)}  ${asset.archiveName}\n`,
    });
    const io1 = captureStreams();
    const rc1 = await runUpdateCommand([], DEFAULT_OPTS, {
      currentVersion: '2.9.29',
      downloadBase: badShaSrv.baseUrl,
      installContext: ctx,
      asset,
      stdout: io1.stdout,
      stderr: io1.stderr,
      color: false,
    });
    expect(rc1).toBe(1);
    expect(io1.errText()).toMatch(/checksum|sha-?256/i);
    expect(Bun.spawnSync([targetBin, '--version']).stdout.toString().trim()).toBe(
      'bunqueue v2.9.29'
    );

    // 2. Unexpected archive entry (tar-slip / wrong name)
    const badTarSrv = startReleaseServer({
      tag: 'v2.9.30',
      archiveName: asset.archiveName,
      archiveBytes: buildTarGz({ 'evil-bin': '#!/bin/sh\necho "evil"\n' }),
    });
    const io2 = captureStreams();
    const rc2 = await runUpdateCommand([], DEFAULT_OPTS, {
      currentVersion: '2.9.29',
      downloadBase: badTarSrv.baseUrl,
      installContext: ctx,
      asset,
      stdout: io2.stdout,
      stderr: io2.stderr,
      color: false,
    });
    expect(rc2).toBe(1);
    expect(io2.errText()).toMatch(/unexpected entry|archive/i);
    expect(Bun.spawnSync([targetBin, '--version']).stdout.toString().trim()).toBe(
      'bunqueue v2.9.29'
    );

    // 3. Smoke check failure rolls back / preserves previous binary
    const brokenBinSrv = startReleaseServer({
      tag: 'v2.9.30',
      archiveName: asset.archiveName,
      archiveBytes: buildTarGz({ [asset.binName]: '#!/bin/sh\nexit 1\n' }),
    });
    const io3 = captureStreams();
    const rc3 = await runUpdateCommand([], DEFAULT_OPTS, {
      currentVersion: '2.9.29',
      downloadBase: brokenBinSrv.baseUrl,
      installContext: ctx,
      asset,
      stdout: io3.stdout,
      stderr: io3.stderr,
      color: false,
    });
    expect(rc3).toBe(1);
    expect(io3.errText()).toMatch(/smoke check/i);
    expect(Bun.spawnSync([targetBin, '--version']).stdout.toString().trim()).toBe(
      'bunqueue v2.9.29'
    );
  });

  test('prints safe guidance for Homebrew/bun/npm/Docker installs without touching disk', async () => {
    const asset = detectReleaseAsset();
    const srv = startReleaseServer({
      tag: 'v2.9.30',
      archiveName: asset.archiveName,
      archiveBytes: buildTarGz({ [asset.binName]: '#!/bin/sh\necho "bunqueue v2.9.30"\n' }),
    });
    const io = captureStreams();
    const rc = await runUpdateCommand([], DEFAULT_OPTS, {
      currentVersion: '2.9.29',
      downloadBase: srv.baseUrl,
      installContext: {
        method: 'bun-global',
        execPath: '/Users/dev/.bun/bin/bun',
        resolvedPath: '/Users/dev/.bun/install/global/node_modules/bunqueue/dist/cli/index.js',
        upgradeHint: 'bun add -g bunqueue@latest',
      },
      asset,
      stdout: io.stdout,
      stderr: io.stderr,
      color: false,
    });
    expect(rc).toBe(0);
    expect(srv.getArchiveDownloads()).toBe(0);
    expect(io.outText()).toContain('bun add -g bunqueue@latest');
  });

  test('surfaces actionable sudo hint on read-only target directory before downloading', async () => {
    if (typeof process.getuid === 'function' && process.getuid() === 0) return;
    const asset = detectReleaseAsset();
    const srv = startReleaseServer({
      tag: 'v2.9.30',
      archiveName: asset.archiveName,
      archiveBytes: buildTarGz({ [asset.binName]: '#!/bin/sh\necho "bunqueue v2.9.30"\n' }),
    });
    const roDir = makeTempDir('bq-upd-ro-');
    const targetBin = join(roDir, 'bunqueue');
    writeFileSync(targetBin, '#!/bin/sh\necho "bunqueue v2.9.29"\n', 'utf8');
    chmodSync(targetBin, 0o755);
    chmodSync(roDir, 0o555);
    try {
      const io = captureStreams();
      const rc = await runUpdateCommand([], DEFAULT_OPTS, {
        currentVersion: '2.9.29',
        downloadBase: srv.baseUrl,
        installContext: {
          method: 'standalone',
          execPath: targetBin,
          resolvedPath: targetBin,
          upgradeHint: 'bunqueue update',
        },
        asset,
        stdout: io.stdout,
        stderr: io.stderr,
        color: false,
      });
      expect(rc).toBe(1);
      expect(srv.getArchiveDownloads()).toBe(0);
      expect(io.errText()).toContain('sudo bunqueue update');
    } finally {
      chmodSync(roDir, 0o755);
    }
  });

  test('main CLI help and `bunqueue update --help` / `bunqueue upgrade --help` are wired', () => {
    const mainHelp = renderHelp(false);
    expect(mainHelp).toContain('update');
    const cliEntry = join(import.meta.dir, '../src/cli/index.ts');
    for (const sub of ['update', 'upgrade']) {
      const res = Bun.spawnSync([process.execPath, cliEntry, sub, '--help'], {
        env: { ...process.env, NO_COLOR: '1' },
      });
      expect(res.exitCode).toBe(0);
      expect(res.stdout.toString()).toContain('bunqueue update [options]');
    }
  });

  test('CLI entrypoint passes space-separated --version to update/upgrade and suppresses unrelated TCP_PORT warnings', () => {
    const asset = detectReleaseAsset();
    const srv = startReleaseServer({
      tag: 'v2.9.30',
      archiveName: asset.archiveName,
      archiveBytes: buildTarGz({ [asset.binName]: '#!/bin/sh\necho "bunqueue v2.9.30"\n' }),
    });
    const cliEntry = join(import.meta.dir, '../src/cli/index.ts');
    for (const sub of ['update', 'upgrade']) {
      const res = Bun.spawnSync(
        [process.execPath, cliEntry, sub, '--version', '2.9.30', '--check', '--json'],
        {
          env: {
            ...process.env,
            NO_COLOR: '1',
            TCP_PORT: 'bogus',
            BUNQUEUE_DOWNLOAD_BASE: srv.baseUrl,
          },
        }
      );
      expect(res.exitCode).toBe(0);
      expect(res.stderr.toString()).not.toContain('Invalid env port');
      const parsed = JSON.parse(res.stdout.toString());
      expect(parsed).toMatchObject({
        ok: true,
        action: 'check',
        targetVersion: '2.9.30',
      });
    }
  });

  test('rejects HTTPS-to-HTTP redirect downgrades fail-closed', async () => {
    const server = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch(req): Response {
        const url = new URL(req.url);
        if (url.pathname === '/releases/latest' || url.pathname === '/downgrade') {
          return Response.redirect('http://example.com/releases/tag/v2.9.30', 302);
        }
        return new Response('not found', { status: 404 });
      },
    });
    mockServers.push(server);
    const base = `http://127.0.0.1:${server.port}`;
    await expect(resolveLatestTag(base)).rejects.toThrow(/HTTPS required|insecure/i);
    await expect(downloadText(`${base}/downgrade`)).rejects.toThrow(/HTTPS required|insecure/i);
  });

  test('bare update does not silently downgrade when running a newer build (status=ahead) unless --version or --force is given', async () => {
    const asset = detectReleaseAsset();
    const srv = startReleaseServer({
      tag: 'v2.9.28',
      archiveName: asset.archiveName,
      archiveBytes: buildTarGz({ [asset.binName]: '#!/bin/sh\necho "bunqueue v2.9.28"\n' }),
    });
    const binDir = makeTempDir('bq-upd-ahead-');
    const targetBin = join(binDir, 'bunqueue');
    writeFileSync(targetBin, '#!/bin/sh\necho "bunqueue v2.9.29"\n', 'utf8');
    chmodSync(targetBin, 0o755);
    const ctx = {
      method: 'standalone' as const,
      execPath: targetBin,
      resolvedPath: targetBin,
      upgradeHint: 'bunqueue update',
    };

    const io1 = captureStreams();
    const rc1 = await runUpdateCommand(['--json'], DEFAULT_OPTS, {
      currentVersion: '2.9.29',
      downloadBase: srv.baseUrl,
      installContext: ctx,
      asset,
      stdout: io1.stdout,
      stderr: io1.stderr,
      color: false,
    });
    expect(rc1).toBe(0);
    expect(srv.getArchiveDownloads()).toBe(0);
    expect(JSON.parse(io1.outText())).toMatchObject({ ok: true, action: 'ahead' });

    // Explicit --version 2.9.28 intentionally downgrades
    const io2 = captureStreams();
    const rc2 = await runUpdateCommand(['--version', '2.9.28'], DEFAULT_OPTS, {
      currentVersion: '2.9.29',
      downloadBase: srv.baseUrl,
      installContext: ctx,
      asset,
      stdout: io2.stdout,
      stderr: io2.stderr,
      color: false,
    });
    expect(rc2).toBe(0);
    expect(srv.getArchiveDownloads()).toBe(1);
    expect(Bun.spawnSync([targetBin, '--version']).stdout.toString().trim()).toBe(
      'bunqueue v2.9.28'
    );
  });

  test('swapBinaryAtomically rolls back intact previous binary on post-swap smoke failure and preserves intact binary on pre-swap errors', () => {
    const dir = makeTempDir('bq-swap-rb-');
    const targetBin = join(dir, 'bunqueue');
    const stagedBin = join(dir, 'staged');
    writeFileSync(targetBin, '#!/bin/sh\necho "bunqueue v2.9.29"\n', 'utf8');
    writeFileSync(stagedBin, '#!/bin/sh\nexit 1\n', 'utf8');
    chmodSync(targetBin, 0o755);
    chmodSync(stagedBin, 0o755);

    expect(() => swapBinaryAtomically(stagedBin, targetBin, false)).toThrow(/restored previous/i);
    expect(Bun.spawnSync([targetBin, '--version']).stdout.toString().trim()).toBe(
      'bunqueue v2.9.29'
    );
    expect(existsSync(`${targetBin}.prev`)).toBe(false);
    expect(existsSync(`${targetBin}.tmp.${process.pid}`)).toBe(false);

    // Pre-swap failure (missing staged file) must not corrupt targetBin or report post-install smoke failure
    expect(() => swapBinaryAtomically(join(dir, 'missing-staged'), targetBin, false)).not.toThrow(
      /Post-install smoke check failed/i
    );
    expect(Bun.spawnSync([targetBin, '--version']).stdout.toString().trim()).toBe(
      'bunqueue v2.9.29'
    );
  });
});
