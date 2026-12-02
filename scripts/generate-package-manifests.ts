#!/usr/bin/env bun
/**
 * Generate Homebrew Formula, Scoop manifest, and Winget manifests from release SHA256SUMS.
 * Fail-closed: rejects invalid semver, missing archives, or malformed SHA-256 digests.
 */

import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';

export interface ManifestInput {
  readonly version: string;
  readonly repo: string;
  readonly checksums: Readonly<Record<string, string>>;
}

export interface GeneratedManifests {
  readonly homebrewRuby: string;
  readonly scoopJson: string;
  readonly wingetVersionYaml: string;
  readonly wingetInstallerYaml: string;
  readonly wingetLocaleYaml: string;
}

const SEMVER_RE = /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/;
const SHA256_RE = /^[0-9a-f]{64}$/;
const REPO_RE = /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/;
const REQUIRED_ARCHIVES = [
  'bunqueue-darwin-arm64.tar.gz',
  'bunqueue-darwin-x64.tar.gz',
  'bunqueue-linux-arm64.tar.gz',
  'bunqueue-linux-x64.tar.gz',
  'bunqueue-windows-x64.zip',
  'bunqueue-windows-arm64.zip',
] as const;

/** Parse GNU/BSD `sha256sum` output (`<64-hex>  <filename>`) into a filename->sha256 map. */
export function parseSha256Sums(content: string): Record<string, string> {
  const map: Record<string, string> = Object.create(null) as Record<string, string>;
  for (const rawLine of content.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;
    const match = /^([0-9a-fA-F]{64})\s+\*?(.+)$/.exec(line);
    if (!match) throw new Error(`Malformed SHA256SUMS line: ${line}`);
    const digest = match[1].toLowerCase();
    const filename = match[2].trim().replace(/^\.\//, '');
    if (Object.hasOwn(map, filename)) {
      throw new Error(`Duplicate SHA256SUMS entry for ${filename}`);
    }
    map[filename] = digest;
  }
  return map;
}

function requireHash(map: Readonly<Record<string, string>>, file: string): string {
  const value = Object.hasOwn(map, file) ? map[file] : undefined;
  if (!value || !SHA256_RE.test(value)) {
    throw new Error(`Missing or invalid SHA-256 digest for required release archive: ${file}`);
  }
  return value;
}

/** Generate deterministic Homebrew, Scoop, and Winget package manifests for a release. */
export function buildPackageManifests(input: ManifestInput): GeneratedManifests {
  if (!SEMVER_RE.test(input.version)) {
    throw new Error(`Invalid release version "${input.version}" (expected semver like 2.9.24)`);
  }
  if (!REPO_RE.test(input.repo)) {
    throw new Error(`Invalid GitHub repository "${input.repo}" (expected owner/name)`);
  }
  const h = Object.fromEntries(
    REQUIRED_ARCHIVES.map((file) => [file, requireHash(input.checksums, file)])
  ) as Record<(typeof REQUIRED_ARCHIVES)[number], string>;

  const base = `https://github.com/${input.repo}/releases/download/v${input.version}`;

  const homebrewRuby = `class Bunqueue < Formula
  desc "High-performance job queue and durable workflow engine for Bun"
  homepage "https://bunqueue.dev"
  version "${input.version}"
  license "MIT"

  on_macos do
    if Hardware::CPU.arm?
      url "${base}/bunqueue-darwin-arm64.tar.gz"
      sha256 "${h['bunqueue-darwin-arm64.tar.gz']}"
    else
      url "${base}/bunqueue-darwin-x64.tar.gz"
      sha256 "${h['bunqueue-darwin-x64.tar.gz']}"
    end
  end

  on_linux do
    if Hardware::CPU.arm?
      url "${base}/bunqueue-linux-arm64.tar.gz"
      sha256 "${h['bunqueue-linux-arm64.tar.gz']}"
    else
      url "${base}/bunqueue-linux-x64.tar.gz"
      sha256 "${h['bunqueue-linux-x64.tar.gz']}"
    end
  end

  def install
    bin_name =
      if OS.mac?
        Hardware::CPU.arm? ? "bunqueue-darwin-arm64" : "bunqueue-darwin-x64"
      else
        Hardware::CPU.arm? ? "bunqueue-linux-arm64" : "bunqueue-linux-x64"
      end
    bin.install bin_name => "bunqueue"
  end

  def post_install
    (var/"bunqueue").mkpath
  end

  service do
    run [opt_bin/"bunqueue", "start"]
    keep_alive true
    working_dir var/"bunqueue"
    log_path var/"log/bunqueue.log"
    error_log_path var/"log/bunqueue.err.log"
  end

  test do
    assert_match "bunqueue v#{version}", shell_output("#{bin}/bunqueue --version")
  end
end
`;

  const scoopObj = {
    version: input.version,
    description: 'High-performance job queue and durable workflow engine for Bun',
    homepage: 'https://bunqueue.dev',
    license: 'MIT',
    architecture: {
      '64bit': {
        url: `${base}/bunqueue-windows-x64.zip`,
        hash: h['bunqueue-windows-x64.zip'],
        bin: [['bunqueue-windows-x64.exe', 'bunqueue']],
      },
      arm64: {
        url: `${base}/bunqueue-windows-arm64.zip`,
        hash: h['bunqueue-windows-arm64.zip'],
        bin: [['bunqueue-windows-arm64.exe', 'bunqueue']],
      },
    },
    checkver: { github: `https://github.com/${input.repo}` },
    autoupdate: {
      architecture: {
        '64bit': {
          url: `https://github.com/${input.repo}/releases/download/v$version/bunqueue-windows-x64.zip`,
          bin: [['bunqueue-windows-x64.exe', 'bunqueue']],
        },
        arm64: {
          url: `https://github.com/${input.repo}/releases/download/v$version/bunqueue-windows-arm64.zip`,
          bin: [['bunqueue-windows-arm64.exe', 'bunqueue']],
        },
      },
      hash: { url: '$baseurl/SHA256SUMS' },
    },
  };
  const scoopJson = `${JSON.stringify(scoopObj, null, 2)}\n`;

  const wingetVersionYaml = `# yaml-language-server: $schema=https://aka.ms/winget-manifest.version.1.9.0.schema.json
PackageIdentifier: egeominotti.bunqueue
PackageVersion: ${input.version}
DefaultLocale: en-US
ManifestType: version
ManifestVersion: 1.9.0
`;

  const wingetInstallerYaml = `# yaml-language-server: $schema=https://aka.ms/winget-manifest.installer.1.9.0.schema.json
PackageIdentifier: egeominotti.bunqueue
PackageVersion: ${input.version}
InstallerType: zip
NestedInstallerType: portable
Installers:
  - Architecture: x64
    InstallerUrl: ${base}/bunqueue-windows-x64.zip
    InstallerSha256: ${h['bunqueue-windows-x64.zip'].toUpperCase()}
    NestedInstallerFiles:
      - RelativeFilePath: bunqueue-windows-x64.exe
        PortableCommandAlias: bunqueue
  - Architecture: arm64
    InstallerUrl: ${base}/bunqueue-windows-arm64.zip
    InstallerSha256: ${h['bunqueue-windows-arm64.zip'].toUpperCase()}
    NestedInstallerFiles:
      - RelativeFilePath: bunqueue-windows-arm64.exe
        PortableCommandAlias: bunqueue
ManifestType: installer
ManifestVersion: 1.9.0
`;

  const wingetLocaleYaml = `# yaml-language-server: $schema=https://aka.ms/winget-manifest.defaultLocale.1.9.0.schema.json
PackageIdentifier: egeominotti.bunqueue
PackageVersion: ${input.version}
PackageLocale: en-US
Publisher: egeominotti
PublisherUrl: https://bunqueue.dev
PublisherSupportUrl: https://github.com/${input.repo}/issues
PackageName: bunqueue
PackageUrl: https://bunqueue.dev
License: MIT
LicenseUrl: https://github.com/${input.repo}/blob/main/LICENSE
ShortDescription: High-performance job queue and durable workflow engine for Bun
Tags:
  - queue
  - job-queue
  - workflow
  - bun
  - sqlite
  - postgres
ReleaseNotesUrl: https://bunqueue.dev/blog/bunqueue-v${input.version.replaceAll('.', '-')}/
ManifestType: defaultLocale
ManifestVersion: 1.9.0
`;

  return {
    homebrewRuby,
    scoopJson,
    wingetVersionYaml,
    wingetInstallerYaml,
    wingetLocaleYaml,
  };
}

/** Write generated manifests under `<outDir>/{homebrew,scoop,winget}`. */
export function writePackageManifests(outDir: string, manifests: GeneratedManifests): void {
  const root = resolve(outDir);
  const brewDir = join(root, 'homebrew');
  const scoopDir = join(root, 'scoop');
  const wingetDir = join(root, 'winget');
  mkdirSync(brewDir, { recursive: true });
  mkdirSync(scoopDir, { recursive: true });
  mkdirSync(wingetDir, { recursive: true });
  writeFileSync(join(brewDir, 'bunqueue.rb'), manifests.homebrewRuby, 'utf8');
  writeFileSync(join(scoopDir, 'bunqueue.json'), manifests.scoopJson, 'utf8');
  writeFileSync(join(wingetDir, 'egeominotti.bunqueue.yaml'), manifests.wingetVersionYaml, 'utf8');
  writeFileSync(
    join(wingetDir, 'egeominotti.bunqueue.installer.yaml'),
    manifests.wingetInstallerYaml,
    'utf8'
  );
  writeFileSync(
    join(wingetDir, 'egeominotti.bunqueue.locale.en-US.yaml'),
    manifests.wingetLocaleYaml,
    'utf8'
  );
}

function parseCliArgs(argv: string[]): {
  version: string;
  checksumsPath: string;
  outDir: string;
  repo: string;
} {
  let version = '';
  let checksumsPath = '';
  let outDir = '';
  let repo = 'egeominotti/bunqueue';
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const next = argv[i + 1];
    if (a === '--version' && next) {
      version = next;
      i++;
    } else if (a === '--checksums' && next) {
      checksumsPath = next;
      i++;
    } else if (a === '--out' && next) {
      outDir = next;
      i++;
    } else if (a === '--repo' && next) {
      repo = next;
      i++;
    } else {
      throw new Error(`Unknown or incomplete option: ${a}`);
    }
  }
  if (!version || !checksumsPath || !outDir) {
    throw new Error(
      'Usage: bun scripts/generate-package-manifests.ts --version <X.Y.Z> --checksums <SHA256SUMS> --out <dir> [--repo owner/name]'
    );
  }
  return { version, checksumsPath, outDir, repo };
}

if (import.meta.main) {
  const { version, checksumsPath, outDir, repo } = parseCliArgs(process.argv.slice(2));
  const checksums = parseSha256Sums(readFileSync(checksumsPath, 'utf8'));
  const manifests = buildPackageManifests({ version, repo, checksums });
  writePackageManifests(outDir, manifests);
  console.log(`Generated Homebrew, Scoop, and Winget manifests for v${version} in ${outDir}`);
}
