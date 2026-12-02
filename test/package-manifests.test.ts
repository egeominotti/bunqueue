import { afterEach, describe, expect, test } from 'bun:test';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  buildPackageManifests,
  parseSha256Sums,
  writePackageManifests,
} from '../scripts/generate-package-manifests';

const REPO_ROOT = join(import.meta.dir, '..');
const SCRIPT = join(REPO_ROOT, 'scripts/generate-package-manifests.ts');

let tempDir: string | null = null;

afterEach(() => {
  if (tempDir) {
    rmSync(tempDir, { recursive: true, force: true });
    tempDir = null;
  }
});

const SAMPLE_SUMS = [
  `${'1'.repeat(64)}  bunqueue-darwin-arm64.tar.gz`,
  `${'2'.repeat(64)}  bunqueue-darwin-x64.tar.gz`,
  `${'3'.repeat(64)}  bunqueue-linux-arm64.tar.gz`,
  `${'4'.repeat(64)}  bunqueue-linux-x64.tar.gz`,
  `${'5'.repeat(64)}  bunqueue-linux-arm64-musl.tar.gz`,
  `${'6'.repeat(64)}  bunqueue-linux-x64-musl.tar.gz`,
  `${'a'.repeat(64)}  bunqueue-windows-x64.zip`,
  `${'b'.repeat(64)}  bunqueue-windows-arm64.zip`,
].join('\n');

describe('package manager manifest generator (Homebrew, Scoop, Winget)', () => {
  test('generates valid Homebrew Ruby formula, Scoop JSON, and Winget v1.9.0 YAML with exact hashes', () => {
    const checksums = parseSha256Sums(SAMPLE_SUMS);
    const out = buildPackageManifests({
      version: '2.9.24',
      repo: 'egeominotti/bunqueue',
      checksums,
    });

    // Homebrew Formula
    expect(out.homebrewRuby).toContain('class Bunqueue < Formula');
    expect(out.homebrewRuby).toContain('version "2.9.24"');
    expect(out.homebrewRuby).toContain(`sha256 "${'1'.repeat(64)}"`);
    expect(out.homebrewRuby).toContain(`sha256 "${'2'.repeat(64)}"`);
    expect(out.homebrewRuby).toContain(`sha256 "${'3'.repeat(64)}"`);
    expect(out.homebrewRuby).toContain(`sha256 "${'4'.repeat(64)}"`);
    expect(out.homebrewRuby).toContain('bin.install bin_name => "bunqueue"');
    expect(out.homebrewRuby).toContain('def post_install');
    expect(out.homebrewRuby).toContain('(var/"bunqueue").mkpath');
    expect(out.homebrewRuby).toContain('service do');
    expect(out.homebrewRuby).toContain('shell_output("#{bin}/bunqueue --version")');

    // Scoop JSON
    const scoop = JSON.parse(out.scoopJson) as {
      version: string;
      architecture: Record<string, { url: string; hash: string; bin: string[][] }>;
      autoupdate: { hash: { url: string } };
    };
    expect(scoop.version).toBe('2.9.24');
    expect(scoop.architecture['64bit'].hash).toBe('a'.repeat(64));
    expect(scoop.architecture['64bit'].bin).toEqual([['bunqueue-windows-x64.exe', 'bunqueue']]);
    expect(scoop.architecture.arm64.hash).toBe('b'.repeat(64));
    expect(scoop.architecture.arm64.bin).toEqual([['bunqueue-windows-arm64.exe', 'bunqueue']]);
    expect(scoop.autoupdate.hash.url).toBe('$baseurl/SHA256SUMS');

    // Winget YAML (v1.9.0 portable zip with uppercase SHA-256)
    const installer = Bun.YAML.parse(out.wingetInstallerYaml) as {
      PackageIdentifier: string;
      PackageVersion: string;
      Installers: Array<{ Architecture: string; InstallerSha256: string }>;
    };
    expect(installer.PackageIdentifier).toBe('egeominotti.bunqueue');
    expect(installer.PackageVersion).toBe('2.9.24');
    expect(installer.Installers).toHaveLength(2);
    expect(installer.Installers[0].InstallerSha256).toBe('A'.repeat(64));
    expect(installer.Installers[1].InstallerSha256).toBe('B'.repeat(64));
    expect(out.wingetLocaleYaml).toContain('https://bunqueue.dev/blog/bunqueue-v2-9-24/');
  });

  test('fails closed on missing archive hashes, malformed SHA256SUMS, duplicates, or bad semver', () => {
    expect(() => parseSha256Sums('not-a-hash  bunqueue-linux-x64.tar.gz')).toThrow(/Malformed/);
    expect(() =>
      parseSha256Sums(`${'1'.repeat(64)}  a.tar.gz\n${'2'.repeat(64)}  a.tar.gz`)
    ).toThrow(/Duplicate/);
    expect(() =>
      buildPackageManifests({
        version: 'bad-ver',
        repo: 'egeominotti/bunqueue',
        checksums: parseSha256Sums(SAMPLE_SUMS),
      })
    ).toThrow(/Invalid release version/);
    const incomplete = parseSha256Sums(SAMPLE_SUMS);
    delete incomplete['bunqueue-darwin-arm64.tar.gz'];
    expect(() =>
      buildPackageManifests({
        version: '2.9.24',
        repo: 'egeominotti/bunqueue',
        checksums: incomplete,
      })
    ).toThrow(/bunqueue-darwin-arm64\.tar\.gz/);
  });

  test('CLI writes all five manifest files and matches CI release workflow wiring', async () => {
    tempDir = mkdtempSync(join(tmpdir(), 'bq-pkg-manifests-'));
    const sumsPath = join(tempDir, 'SHA256SUMS');
    const outDir = join(tempDir, 'out');
    writeFileSync(sumsPath, SAMPLE_SUMS, 'utf8');

    const proc = Bun.spawn(
      [process.execPath, SCRIPT, '--version', '2.9.24', '--checksums', sumsPath, '--out', outDir],
      { cwd: REPO_ROOT, stdout: 'pipe', stderr: 'pipe' }
    );
    expect(await proc.exited).toBe(0);
    for (const rel of [
      'homebrew/bunqueue.rb',
      'scoop/bunqueue.json',
      'winget/egeominotti.bunqueue.yaml',
      'winget/egeominotti.bunqueue.installer.yaml',
      'winget/egeominotti.bunqueue.locale.en-US.yaml',
    ]) {
      expect(existsSync(join(outDir, rel))).toBe(true);
    }

    // Verify helper writePackageManifests works identically
    const directDir = join(tempDir, 'direct');
    writePackageManifests(
      directDir,
      buildPackageManifests({
        version: '2.9.24',
        repo: 'egeominotti/bunqueue',
        checksums: parseSha256Sums(SAMPLE_SUMS),
      })
    );
    expect(readFileSync(join(directDir, 'homebrew/bunqueue.rb'), 'utf8')).toBe(
      readFileSync(join(outDir, 'homebrew/bunqueue.rb'), 'utf8')
    );

    // CI workflow contract: release generates manifests and attaches bunqueue.rb & bunqueue.json
    const ciText = readFileSync(join(REPO_ROOT, '.github/workflows/ci.yml'), 'utf8');
    const ci = Bun.YAML.parse(ciText) as {
      jobs: Record<
        string,
        {
          needs?: string[];
          permissions?: Record<string, string>;
          'continue-on-error'?: boolean;
        }
      >;
    };
    expect(ciText).toContain('scripts/generate-package-manifests.ts');
    expect(ciText).toContain('release/manifests/homebrew/bunqueue.rb');
    expect(ciText).toContain('release/manifests/scoop/bunqueue.json');
    expect(ciText).toContain('http.extraheader');
    expect(ciText).not.toContain('https://x-access-token:${TAP_TOKEN}@');
    expect(ci.jobs['publish-homebrew-tap'].needs).toEqual(['version-gate', 'release']);
    expect(ci.jobs['publish-homebrew-tap'].permissions).toEqual({ contents: 'read' });
    expect(ci.jobs['publish-homebrew-tap']['continue-on-error']).toBe(true);
  });
});
