---
title: 'Contributing to bunqueue: Development & PR Guide'
description: 'Contribute to bunqueue: 5-minute PR workflow, Bun-native formatting and type-checking, test suites, architecture guidelines, and release policy.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/contributing.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">project · contributing</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Contribute to bunqueue, ship a <em>PR.</em></h1>
  <p class="bq-hero-sub">Quick local setup, Bun-native tooling, required validation gates, and architecture rules so your pull request lands smoothly.</p>
</div>

## First PR in 5 minutes

1. **Fork and clone** the repository (requires [Bun](https://bun.sh) v1.4.0+; CI is pinned to `1.4.5`):

```bash
git clone https://github.com/YOUR_USERNAME/bunqueue.git
cd bunqueue
bun install
git checkout -b fix/my-change
```

2. **Make your change and add a test** (bug fixes start with a failing regression test):

```bash
bun test test/queueManager.test.ts
```

3. **Run Bun type-check and format checks**, update docs and `docs/src/content/docs/changelog.md`, then open a PR:

```bash
bun run typecheck
bun run format:check
```

## Tooling and test suites

bunqueue uses **Bun's built-in tools exclusively** for JavaScript and TypeScript: `bun check` for type checking and `bun fmt` (configured in `bunfig.toml`) for formatting. Do not add ESLint, Prettier, Biome, oxlint, or `tsc --noEmit`. External SDKs keep their own language toolchains (`gofmt`, `go vet`, `cargo fmt`, `cargo clippy`, `mix format`, `php -l`).

| Command | Purpose |
| --- | --- |
| `bun test --parallel=4` | Full unit suite (preloads `BUNQUEUE_EMBEDDED=1`; TCP tests opt out with `embedded: false`) |
| `bun scripts/tcp/run-all-tests.ts` | TCP integration suite against a live server |
| `bun scripts/embedded/run-all-tests.ts` | Embedded integration suite |
| `bun run check` | Runs `typecheck`, `format:check`, and `check:docs-data` |
| `bun run format` | Auto-formats repository files with `bun fmt` |

## Branching, commits, and docs

- **Branch names:** `feat/<name>`, `fix/<name>`, `docs/<name>`, `refactor/<name>`, or `test/<name>`.
- **Commit messages:** use [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `docs:`, `refactor:`, `test:`).
- **Documentation in the same PR:** update internal technical references under `docs/` (`docs/README.md`, `docs/architecture.md`, `docs/data-model.md`, `docs/features/*.md`) when changing code, and add an entry to `docs/src/content/docs/changelog.md` under `[Unreleased]`.

## Contributor checklists

<details>
<summary>Core engine verification gates (test:model, test:sandbox, PostgreSQL & SDKs)</summary>

Docker or OrbStack is required for the isolated sandbox gates:

- **Core queue changes** (lifecycle, persistence, recovery, scheduling, dependencies, deduplication, leases, limits, TTL, counters, or indexes): run `bun run test:model` during iteration. Reproduce any confirmed engine divergence as a deterministic `test/repro-model-*.test.ts` before fixing it. Replay a seed with `BUNQUEUE_MODEL_RUNS=500 BUNQUEUE_MODEL_COMMANDS=150 BUNQUEUE_MODEL_SEED=<seed> bun run test:model`.
- **PostgreSQL changes:** run `bun run test:postgres`.
- **Before every commit/PR:** run `bun run test:sandbox` (builds the worktree and runs unit, TCP, and embedded suites in disposable containers).
- **Any edit under `sdk/`:** also run `bun run test:sandbox:sdk` (native tests and protocol conformance across all official external SDKs).

</details>

<details>
<summary>Architecture & code standards (300-line limit, lock order, repo layout)</summary>

- **File size:** keep source files at or below **300 lines**; split files by responsibility rather than growing them.
- **Lock hierarchy:** always acquire locks in strict order: `jobIndex` -> `completedJobs` -> `shards[N]` -> `processingShards[N]`, releasing in `finally`. Keep synchronous critical sections free of `await`.
- **Memory hygiene:** use bounded collections, clean up event listeners, and release resources on shutdown.
- **Repository map:**

```text
src/
├── agents/          # Durable AI agent session journal
├── application/     # Use cases and QueueManager coordinator (queueManager.ts)
├── cli/             # CLI commands
├── client/          # Client SDK (Queue, Worker, Simple Mode, FlowProducer, Workflow Engine)
├── config/          # Environment and bunqueue.config.ts resolution
├── domain/          # Core queue data structures and sharding (domain/queue/shard.ts)
├── infrastructure/  # Persistence (SQLite, PostgreSQL), TCP/HTTP servers, S3 backup
├── mcp/             # Native MCP server and tool policies
└── shared/          # Shared utilities
```

</details>

<details>
<summary>Pull request description template</summary>

```markdown
## Description
Brief summary of the change and why it is needed.

## Type of Change
- [ ] Bug fix
- [ ] New feature
- [ ] Breaking change
- [ ] Documentation

## Testing
Commands run and exact pass counts (e.g., `bun run test:sandbox`, `bun run typecheck`).

## Checklist
- [ ] Regression test added for bug fixes
- [ ] `bun run typecheck` and `bun run format:check` pass
- [ ] Internal docs and changelog updated
```

</details>

## Release process, conduct, and help

- **Code of Conduct:** be respectful and inclusive; contributors of all experience levels are welcome.
- **Releases:** handled by the maintainer via GitHub Actions npm trusted publishing with provenance attestation (never published locally). Contributors are recognized in GitHub contributors and each release post.
- **Questions:** open a thread in [GitHub Discussions](https://github.com/egeominotti/bunqueue/discussions) or report bugs in [GitHub Issues](https://github.com/egeominotti/bunqueue/issues).

:::tip[Related]
- [Architecture & System Design](/architecture/): internals, shards, and persistence
- [Security](/security/): threat model and vulnerability reporting
:::
