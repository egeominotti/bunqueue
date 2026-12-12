---
title: "bunqueue v2.9.30"
description: "One-command bunqueue update self-updater with SHA-256 verification and rollback, upgraded install.sh / install.ps1 terminal UX, and bunqueue-client 0.2.7."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/bunqueue-v2-9-30.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-12-12"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · release</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue <em>v2.9.30</em></h1>
  <p class="bq-hero-sub">One-command standalone self-updates with <code>bunqueue update</code> (alias <code>upgrade</code>), upgraded cyber-gradient <code>install.sh</code> and <code>install.ps1</code> installers with live progress bars and already-up-to-date fast paths, and the live <code>bunqueue-client@0.2.7</code> TypeScript SDK release.</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

bunqueue v2.9.30 includes 3 commits since v2.9.29 with zero breaking API changes and zero schema migrations. Every observable CLI and installer behavior change is listed in [Before you upgrade](#before-you-upgrade).

#### To install bunqueue v2.9.30

```bash title="curl"
curl -fsSL https://bunqueue.dev/install.sh | sh -s -- --version 2.9.30
```

```powershell title="powershell"
$env:BUNQUEUE_VERSION="2.9.30"; irm https://bunqueue.dev/install.ps1 | iex
```

```bash title="bun"
bun add bunqueue@2.9.30
```

```bash title="npm"
npm install bunqueue@2.9.30
```

```bash title="docker"
TAG=2.9.30
docker run -p 6789:6789 -p 6790:6790 ghcr.io/egeominotti/bunqueue:$TAG
```

#### To upgrade bunqueue

```bash
bunqueue update
```

## One-command self-updates with `bunqueue update` and upgraded installers

### Standalone self-updater with auto-detection, SHA-256 verification, and rollback

Standalone `bunqueue` binaries can now update themselves in one command using `bunqueue update` (or its alias `bunqueue upgrade`). Zero runtime dependencies were added, and the implementation stays split across 6 leaf modules under `src/cli/commands/update*.ts`.

Before touching disk, `bunqueue update` resolves symlinks with `realpathSync` and classifies the active installation (`standalone`, `homebrew`, `bun-global`, `npm-global`, `docker`, or `source-dev`). `--check` works everywhere (both human-readable and `--json`) without modifying disk; on package-manager or container installs, `bunqueue update` prints the exact safe upgrade command (`brew upgrade bunqueue`, `bun add -g bunqueue@latest`, `npm install -g bunqueue@latest`, or `docker pull`) instead of overwriting managed files.

```bash title="Self-update or check from any terminal"
# Check for updates without modifying disk (works on every install method)
bunqueue update --check
bunqueue update --check --json

# Self-update a standalone binary to the latest release
bunqueue update

# Pin a specific version or force a reinstall with Sigstore provenance verification
bunqueue update --version 2.9.30 --force --verify-attestation
```

On standalone installs, `bunqueue update` resolves `/releases/latest` over HTTPS with hop-by-hop manual redirect validation (up to 5 hops, rejecting any downgrade to plain HTTP), streams the archive with a live TTY progress bar, verifies `SHA256SUMS` fail-closed, validates single-entry archive paths against tar-slip and zip-slip attacks, runs a `--version` smoke check before and after swapping, and rolls back automatically (`.prev` on POSIX, `.old` rename-in-place on Windows) if verification fails.

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">CLI Self-Update &amp; Cross-Platform Installers</span>
<p class="k8s-iso-title">Fail-Closed Update Pipeline, Package-Manager Guard &amp; Atomic Rollback</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 320" role="img" aria-labelledby="v2930-iso-update-title">
<title id="v2930-iso-update-title">2.5D isometric architecture of the bunqueue update self-updater and upgraded install.sh / install.ps1 pipeline in bunqueue v2.9.30</title>
<rect x="12" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="28" y="34" fill="var(--bqd-tone-emerald)" font-size="9.4" font-weight="740" class="k8s-iso-mono">A · BUNQUEUE UPDATE PIPELINE (0 DEPS)</text>
<g stroke-width="1.2">
<polygon points="88,76 134,92 88,108 42,92" class="iso-top-teal" />
<polygon points="42,92 88,108 88,126 42,110" class="iso-left-teal" />
<polygon points="88,108 134,92 134,110 88,126" class="iso-right-teal" />
<text x="88" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">Auto-Detect</text>
<polygon points="193,76 239,92 193,108 147,92" class="iso-top-indigo" />
<polygon points="147,92 193,108 193,126 147,110" class="iso-left-indigo" />
<polygon points="193,108 239,92 239,110 193,126" class="iso-right-indigo" />
<text x="193" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">SHA-256</text>
<polygon points="298,76 344,92 298,108 252,92" class="iso-top-pink" />
<polygon points="252,92 298,108 298,126 252,110" class="iso-left-pink" />
<polygon points="298,108 344,92 344,110 298,126" class="iso-right-pink" />
<text x="298" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">Atomic Swap</text>
<path d="M 136 94 L 145 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 241 94 L 250 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="28" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. Classify install via realpathSync (6 modes)</text>
<text x="28" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. HTTPS-only redirects + streaming progress</text>
<text x="28" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. Fail-closed SHA256SUMS + tar/zip-slip guard</text>
<text x="28" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. Pre/post --version smoke check + rollback</text>
<text x="28" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. Safe guidance for brew / bun / npm / Docker</text>
<text x="28" y="290" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">6 leaf modules · 0 runtime deps · --json &amp; NO_COLOR</text>
<rect x="386" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="402" y="34" fill="var(--bqd-tone-indigo)" font-size="9.4" font-weight="740" class="k8s-iso-mono">B · UPGRADED INSTALL.SH &amp; INSTALL.PS1 UX</text>
<g stroke-width="1.2">
<polygon points="462,76 508,92 462,108 416,92" class="iso-top-teal" />
<polygon points="416,92 462,108 462,126 416,110" class="iso-left-teal" />
<polygon points="462,108 508,92 508,110 462,126" class="iso-right-teal" />
<text x="462" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">POSIX sh</text>
<polygon points="567,76 613,92 567,108 521,92" class="iso-top-indigo" />
<polygon points="521,92 567,108 567,126 521,110" class="iso-left-indigo" />
<polygon points="567,108 613,92 613,110 567,126" class="iso-right-indigo" />
<text x="567" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">PS 5.1/7+</text>
<polygon points="672,76 718,92 672,108 626,92" class="iso-top-pink" />
<polygon points="626,92 672,108 672,126 626,110" class="iso-left-pink" />
<polygon points="672,108 718,92 718,110 672,126" class="iso-right-pink" />
<text x="672" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">Fast Path</text>
<path d="M 510 94 L 519 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 615 94 L 624 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="402" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. Cyber-gradient brand header (NO_COLOR safe)</text>
<text x="402" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. Already-up-to-date fast path (+ --force)</text>
<text x="402" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. Upgrade diff (vOLD -&gt; vNEW) + TTY curl -#</text>
<text x="402" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. Copy-pasteable shell PATH reload hint</text>
<text x="402" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. Pure-ASCII BOM-free install.ps1 (irm | iex)</text>
<text x="402" y="290" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">0 schema migrations · 0 breaking API changes</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Verified updates from install to upgrade:</strong> standalone binaries and both cross-platform installers share fail-closed SHA-256 verification, atomic rollback, and consistent cyber-gradient terminal feedback.</figcaption>
</figure>

### Upgraded `install.sh` and `install.ps1` terminal experience

Both `https://bunqueue.dev/install.sh` (strictly POSIX `sh` for macOS and Linux glibc/musl) and `https://bunqueue.dev/install.ps1` (pure-ASCII BOM-free PowerShell 5.1+ and 7+) now share the cyber-gradient brand header from `bunqueue start`, show live download progress on interactive TTYs (`curl -#`) while staying silent in pipes/CI/`NO_COLOR`, skip redundant downloads when the target binary is already up to date (with `--force` / `-Force` to reinstall), display upgrade diffs (`v2.9.29 -> v2.9.30`), print exact shell reload commands (`source ~/.zshrc`, `source ~/.bashrc`, `source ~/.config/fish/config.fish`), and finish with a `Next steps` panel including `bunqueue update`.

## Other improvements

- **Published `bunqueue-client@0.2.7` TypeScript SDK (`sdk/typescript/`, tag `sdk-ts-v0.2.7`):** Shipped `0.2.7` on npm with zero runtime dependencies (`625` files, `2.48 MB` unpacked), covering full BullMQ v5 parity (`C24-C26`, `lockRenewalFailed`, `KeepJobs`, `backoffStrategy`/`jitter`, runtime `class Job`, `QueueEventsProducer`, `keepLastIfActive`, `SandboxedWorker` GA), native MessagePack hotpaths, lazy `AbortController` (`+34.1%` Bun / `+36.0%` Node.js drain, `-16.3%` RSS), and the lockless `ACKB` PostgreSQL fix, plus updated `sdk/typescript/README.md` (`C01-C26`) and `docs/features/polyglot-sdks.md`.
- **Post-release `v2.9.29` metadata refresh:** Refreshed `docs/src/data/releaseMeta.json` (`266` versions, `197` tagged) after live npm, Docker, Homebrew, and GitHub Release publication of `v2.9.29` and closed issue `#223`.

## Bugfixes

### CLI & installers

- Fixed: `parseGlobalOptions()` previously intercepted `--version` before subcommand dispatch and emitted unrelated `TCP_PORT` / `HOST` environment diagnostics for self-update runs; `update` and `upgrade` now receive `--version <ver>` directly and skip broker TCP env warnings.
- Fixed: `install.ps1 -Uninstall` now also removes leftover `bunqueue.exe.old` rollback binaries created by Windows in-place updates, and quotes the `-VerifyAttestation` help snippet cleanly without PowerShell double-quoted here-string backtick escaping.

## Before you upgrade

- **Zero breaking API changes, zero schema migrations, and zero server/protocol changes:** Core SQLite stays on `SCHEMA_VERSION = 38`, PostgreSQL stays on `POSTGRES_SCHEMA_VERSION = 28` (`POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 28`), Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`. Upgrading from `v2.9.29` works in place with zero DDL changes.
- **New CLI command `bunqueue update` (alias `bunqueue upgrade`) and `--version` ownership:** `parseGlobalOptions()` now passes `--version` through to `update` / `upgrade` (such as `bunqueue update --version 2.9.30`) instead of exiting early with the current CLI version, and skips unrelated `TCP_PORT` / `HOST` env-var warnings for `update` / `upgrade` (matching `healthcheck`). `bunqueue update` enforces HTTPS-only redirects fail-closed (localhost HTTP permitted only for tests via `BUNQUEUE_DOWNLOAD_BASE`), refuses to silently downgrade when running a newer build (`status: 'ahead'`) unless `--version` or `--force` is specified, and prints safe upgrade commands without modifying files on Homebrew, `bun`/`npm` global, or Docker installs.
- **Upgraded `install.sh` and `install.ps1` already-up-to-date fast path (`--force` / `-Force`):** Re-running `install.sh` or `install.ps1` when the installed binary already matches the resolved release tag now exits `0` without re-downloading the archive (pass `--force` or `-Force` to force a reinstall, or `--systemd` on Linux to re-apply systemd provisioning).

## Thanks to 1 contributor!

- [@egeominotti](https://github.com/egeominotti)

---

[← bunqueue v2.9.29](/blog/bunqueue-v2-9-29/) · [Release on GitHub](https://github.com/egeominotti/bunqueue/releases/tag/v2.9.30) · [Commits since v2.9.29](https://github.com/egeominotti/bunqueue/compare/v2.9.29...v2.9.30) · [Full changelog](/changelog/) · [All posts](/blog/)
