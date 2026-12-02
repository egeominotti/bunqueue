/**
 * End-to-end tests for the production-grade bunqueue installers:
 * - docs/public/install.sh (POSIX sh: macOS + Linux glibc/musl + --systemd)
 * - docs/public/install.ps1 (Windows PowerShell 5.1 / 7+)
 */

import { afterEach, describe, expect, test } from 'bun:test';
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

const ROOT = join(import.meta.dir, '..');
const SH_INSTALLER = join(ROOT, 'docs/public/install.sh');
const PS1_INSTALLER = join(ROOT, 'docs/public/install.ps1');

const tempDirs: string[] = [];
const servers: Array<ReturnType<typeof Bun.serve>> = [];

afterEach(() => {
  while (servers.length > 0) servers.pop()?.stop(true);
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) rmSync(dir, { recursive: true, force: true });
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

function detectHostAsset(): { binName: string; archiveName: string } {
  const os = process.platform === 'darwin' ? 'darwin' : 'linux';
  const arch = process.arch === 'arm64' ? 'arm64' : 'x64';
  const musl =
    os === 'linux' &&
    (existsSync('/etc/alpine-release') ||
      (existsSync('/lib/ld-musl-x86_64.so.1') && !existsSync('/lib64/ld-linux-x86-64.so.2')) ||
      (existsSync('/lib/ld-musl-aarch64.so.1') && !existsSync('/lib/ld-linux-aarch64.so.1')));
  const suffix = musl ? '-musl' : '';
  const binName = `bunqueue-${os}-${arch}${suffix}`;
  return { binName, archiveName: `${binName}.tar.gz` };
}

function buildTarGz(entries: Record<string, string>, executable = true): Uint8Array {
  const work = makeTempDir('bq-tar-build-');
  const names: string[] = [];
  for (const [name, content] of Object.entries(entries)) {
    const full = join(work, name);
    mkdirSync(join(full, '..'), { recursive: true });
    writeFileSync(full, content, 'utf8');
    if (executable) chmodSync(full, 0o755);
    names.push(name);
  }
  const out = join(work, 'out.tar.gz');
  const proc = Bun.spawnSync(['tar', '-czf', out, ...names], { cwd: work });
  if (proc.exitCode !== 0) {
    throw new Error(`tar failed: ${proc.stderr.toString()}`);
  }
  return new Uint8Array(readFileSync(out));
}

/**
 * Inside minimal Docker sandboxes (`oven/bun`), `curl` and `wget` may be absent.
 * Provide a tiny Bun-backed `curl` shim on PATH only when the host lacks both.
 */
function ensureDownloaderPath(): string {
  const basePath = process.env.PATH ?? '/usr/bin:/bin';
  const hasCurl = Bun.spawnSync(['sh', '-c', 'command -v curl >/dev/null 2>&1']).exitCode === 0;
  const hasWget = Bun.spawnSync(['sh', '-c', 'command -v wget >/dev/null 2>&1']).exitCode === 0;
  if (hasCurl || hasWget) return basePath;

  const shimDir = makeTempDir('bq-curl-shim-');
  const shimPath = join(shimDir, 'curl');
  const bunExec = process.execPath;
  writeFileSync(
    shimPath,
    `#!${bunExec}
import { writeFileSync } from 'node:fs';
const args = process.argv.slice(2);
let outFile = null;
let writeOut = null;
let headOnly = false;
let url = '';
for (let i = 0; i < args.length; i++) {
  const a = args[i];
  if (a === '-o') { outFile = args[++i]; continue; }
  if (a === '-w') { writeOut = args[++i]; continue; }
  if (a === '-I') { headOnly = true; continue; }
  if (a === '--proto' || a === '--retry' || a === '--retry-delay' || a === '--connect-timeout' || a === '--max-time') { i++; continue; }
  if (a.startsWith('-')) continue;
  url = a;
}
const res = await fetch(url, { redirect: 'follow' });
if (!res.ok) process.exit(22);
const buf = headOnly ? new Uint8Array() : new Uint8Array(await res.arrayBuffer());
if (outFile) writeFileSync(outFile, buf);
else if (!headOnly) process.stdout.write(buf);
if (writeOut === '%{url_effective}') process.stdout.write(res.url);
`,
    'utf8'
  );
  chmodSync(shimPath, 0o755);
  return `${shimDir}:${basePath}`;
}

function startMockReleaseServer(opts: {
  tag: string;
  archiveName: string;
  archiveBytes: Uint8Array;
  checksums?: string;
}) {
  const checksumText = opts.checksums ?? `${sha256Hex(opts.archiveBytes)}  ${opts.archiveName}\n`;
  let serverPort = 0;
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
        return new Response(Buffer.from(opts.archiveBytes), {
          status: 200,
          headers: { 'content-type': 'application/gzip' },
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
  servers.push(server);
  return `http://127.0.0.1:${serverPort}`;
}

async function runInstaller(args: string[], extraEnv: Record<string, string> = {}) {
  const proc = Bun.spawn(['sh', SH_INSTALLER, ...args], {
    stdout: 'pipe',
    stderr: 'pipe',
    env: {
      PATH: ensureDownloaderPath(),
      NO_COLOR: '1',
      ...extraEnv,
    },
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  return { stdout, stderr, exitCode };
}

describe('production-grade installer: docs/public/install.sh', () => {
  test('exists, passes POSIX sh -n and bash -n syntax checks, and renders --help', async () => {
    expect(existsSync(SH_INSTALLER)).toBe(true);
    expect(Bun.spawnSync(['sh', '-n', SH_INSTALLER]).exitCode).toBe(0);
    expect(Bun.spawnSync(['bash', '-n', SH_INSTALLER]).exitCode).toBe(0);

    const help = await runInstaller(['--help']);
    expect(help.exitCode).toBe(0);
    const out = help.stdout;
    expect(out).toContain('--version');
    expect(out).toContain('--bin-dir');
    expect(out).toContain('--systemd');
    expect(out).toContain('--verify-attestation');
    expect(out).toContain('--uninstall');
    expect(out).toContain('--dry-run');
  });

  test('rejects invalid or hostile --version arguments before any network call', async () => {
    for (const bad of ['../2.9.24', '2.9.24;id', 'v2.9', '2.9.24/evil', '$(whoami)']) {
      const res = await runInstaller(['--version', bad, '--dry-run']);
      expect(res.exitCode).not.toBe(0);
      expect(res.stderr).toMatch(/Invalid version/i);
    }
  });

  test('installs verified binary via /releases/latest redirect, updates rc idempotently, and uninstalls cleanly', async () => {
    const { binName, archiveName } = detectHostAsset();
    const archiveBytes = buildTarGz({
      [binName]: '#!/bin/sh\necho "bunqueue 2.9.24"\n',
    });
    const base = startMockReleaseServer({ tag: 'v2.9.24', archiveName, archiveBytes });
    const home = makeTempDir('bq-home-');
    const binDir = join(home, '.bunqueue', 'bin');

    const run1 = await runInstaller(['--bin-dir', binDir], {
      HOME: home,
      SHELL: '/bin/zsh',
      BUNQUEUE_DOWNLOAD_BASE: base,
    });
    expect(run1.exitCode).toBe(0);

    const installed = join(binDir, 'bunqueue');
    expect(existsSync(installed)).toBe(true);
    const ver = Bun.spawnSync([installed, '--version']);
    expect(ver.exitCode).toBe(0);
    expect(ver.stdout.toString().trim()).toBe('bunqueue 2.9.24');

    const zshrc = readFileSync(join(home, '.zshrc'), 'utf8');
    expect(zshrc).toContain(binDir);

    // Re-running must be idempotent and never duplicate the PATH line in ~/.zshrc.
    const run2 = await runInstaller(['--version', '2.9.24', '--bin-dir', binDir], {
      HOME: home,
      SHELL: '/bin/zsh',
      BUNQUEUE_DOWNLOAD_BASE: base,
    });
    expect(run2.exitCode).toBe(0);
    const zshrc2 = readFileSync(join(home, '.zshrc'), 'utf8');
    expect(zshrc2.split('# bunqueue').length - 1).toBe(1);

    // Clean uninstall removes binary.
    const uninst = await runInstaller(['--uninstall', '--bin-dir', binDir], { HOME: home });
    expect(uninst.exitCode).toBe(0);
    expect(existsSync(installed)).toBe(false);
  });

  test('fails closed on SHA256SUMS mismatch and preserves any existing binary', async () => {
    const { binName, archiveName } = detectHostAsset();
    const archiveBytes = buildTarGz({
      [binName]: '#!/bin/sh\necho "tampered"\n',
    });
    const base = startMockReleaseServer({
      tag: 'v2.9.24',
      archiveName,
      archiveBytes,
      checksums: `${'0'.repeat(64)}  ${archiveName}\n`,
    });
    const home = makeTempDir('bq-tamper-');
    const binDir = join(home, 'bin');
    mkdirSync(binDir, { recursive: true });
    const existing = join(binDir, 'bunqueue');
    writeFileSync(existing, '#!/bin/sh\necho "bunqueue 2.9.23"\n', 'utf8');
    chmodSync(existing, 0o755);

    const res = await runInstaller(
      ['--version', 'v2.9.24', '--bin-dir', binDir, '--no-modify-path'],
      {
        HOME: home,
        BUNQUEUE_DOWNLOAD_BASE: base,
      }
    );
    expect(res.exitCode).not.toBe(0);
    expect(res.stderr).toMatch(/checksum|sha256/i);
    expect(readFileSync(existing, 'utf8')).toContain('2.9.23');
  });

  test('fails closed on missing SHA256SUMS entry', async () => {
    const { binName, archiveName } = detectHostAsset();
    const archiveBytes = buildTarGz({ [binName]: '#!/bin/sh\necho "bunqueue 2.9.24"\n' });
    const base = startMockReleaseServer({
      tag: 'v2.9.24',
      archiveName,
      archiveBytes,
      checksums: `${'a'.repeat(64)}  bunqueue-other-arch.tar.gz\n`,
    });
    const home = makeTempDir('bq-missing-sum-');
    const res = await runInstaller(
      ['--version', '2.9.24', '--bin-dir', join(home, 'bin'), '--no-modify-path'],
      { HOME: home, BUNQUEUE_DOWNLOAD_BASE: base }
    );
    expect(res.exitCode).not.toBe(0);
    expect(res.stderr).toMatch(/SHA256SUMS/i);
  });

  test('rejects tar archives with unexpected paths or path traversal before extraction', async () => {
    const { archiveName } = detectHostAsset();
    const archiveBytes = buildTarGz({
      'unexpected-binary': '#!/bin/sh\necho "evil"\n',
    });
    const base = startMockReleaseServer({ tag: 'v2.9.24', archiveName, archiveBytes });
    const home = makeTempDir('bq-tarslip-');
    const res = await runInstaller(
      ['--version', '2.9.24', '--bin-dir', join(home, 'bin'), '--no-modify-path'],
      { HOME: home, BUNQUEUE_DOWNLOAD_BASE: base }
    );
    expect(res.exitCode).not.toBe(0);
    expect(res.stderr).toMatch(/archive|unexpected/i);
  });

  test('preserves previous working binary if upgraded binary fails --version smoke check', async () => {
    const { binName, archiveName } = detectHostAsset();
    const archiveBytes = buildTarGz({
      [binName]: '#!/bin/sh\nexit 1\n',
    });
    const base = startMockReleaseServer({ tag: 'v2.9.24', archiveName, archiveBytes });
    const home = makeTempDir('bq-rollback-');
    const binDir = join(home, 'bin');
    mkdirSync(binDir, { recursive: true });
    const target = join(binDir, 'bunqueue');
    writeFileSync(target, '#!/bin/sh\necho "bunqueue 2.9.23"\n', 'utf8');
    chmodSync(target, 0o755);

    const res = await runInstaller(
      ['--version', '2.9.24', '--bin-dir', binDir, '--no-modify-path'],
      {
        HOME: home,
        BUNQUEUE_DOWNLOAD_BASE: base,
      }
    );
    expect(res.exitCode).not.toBe(0);
    expect(res.stderr).toMatch(/smoke|version/i);
    const check = Bun.spawnSync([target, '--version']);
    expect(check.exitCode).toBe(0);
    expect(check.stdout.toString().trim()).toBe('bunqueue 2.9.23');
  });

  test('--systemd --dry-run prints hardened unit and production config plan without mutating disk', async () => {
    const home = makeTempDir('bq-sysd-');
    const res = await runInstaller(['--systemd', '--version', '2.9.24', '--dry-run'], {
      HOME: home,
    });
    expect(res.exitCode).toBe(0);
    const out = res.stdout;
    expect(out).toContain('/usr/local/bin/bunqueue');
    expect(out).toContain('/etc/systemd/system/bunqueue.service');
    expect(out).toContain('/etc/bunqueue/bunqueue.env');
    expect(out).toContain('ProtectSystem=strict');
    expect(out).toContain('NoNewPrivileges=true');
    expect(out).toContain('ReadWritePaths=/var/lib/bunqueue');

    // Static hardening assertions for systemd upgrades, healthcheck, permissions, and extraction safety
    const shText = readFileSync(SH_INSTALLER, 'utf8');
    expect(shText).toContain('systemctl enable bunqueue.service');
    expect(shText).toContain('systemctl restart bunqueue.service');
    expect(shText).toContain('HTTP_PORT=');
    expect(shText).toContain('install -d -m 0755 "$BIN_DIR"');
    expect(shText).toContain('umask 077 && mktemp -d');
    expect(shText).toContain('[ ! -L "$staged_bin" ] && [ -f "$staged_bin" ]');
  });
});

describe('production-grade installer: docs/public/install.ps1', () => {
  test('exists and enforces TLS 1.2, SHA256SUMS verification, zip safety, and Windows targets', () => {
    expect(existsSync(PS1_INSTALLER)).toBe(true);
    const script = readFileSync(PS1_INSTALLER, 'utf8');
    expect(script).toContain('Tls12');
    expect(script).toContain('SHA256SUMS');
    expect(script).toContain('Get-FileHash');
    expect(script).toContain('-TimeoutSec 60');
    expect(script).toContain("match '\\.\\.'");
    expect(script).toContain('bunqueue-windows-x64.zip');
    expect(script).toContain('bunqueue-windows-arm64.zip');
    expect(script).toContain('-VerifyAttestation');
    expect(script).toContain('-Uninstall');
    expect(script).toContain('-DryRun');
    expect(script).toContain('GetFullPath');
  });
});
