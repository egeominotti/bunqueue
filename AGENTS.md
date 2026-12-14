# AGENTS.md

This file applies repository-wide unless a subdirectory `AGENTS.md` overrides it.
Routing page for Codex; `CLAUDE.md` carries the same rules for Claude Code.

## Project overview

bunqueue is a Bun/TypeScript job queue with `bun:sqlite` persistence and
network clients for other runtimes. Map:
[docs/agents/project-reference.md](docs/agents/project-reference.md#repository-map).

## Startup Workflow

1. Confirm the worktree and branch: `pwd`, `git branch --show-current`.
2. Read this file completely, then only the pages your task needs
   ([Where things live](#where-things-live)).
3. Run `./init.sh`, the startup check (`--help` lists its steps). It is not a commit
   gate (`bun run test:sandbox` is), but a green run is part of the Definition of
   Done.
4. Read `feature_list.json` (work items) and `progress.md` (Current State, newest
   Session Log entry), then `git log --oneline -5`.
5. If the baseline fails, repair it before adding scope; if you cannot,
   record it under Blockers in `progress.md`.

## Working rules

- **One work item at a time** (the one-feature-at-a-time rule): pick exactly one
  item from `feature_list.json` whose dependencies are `done` and set it
  `in-progress` with its `branch`; at most one `in-progress` item per branch. In
  committed files use the branch name without any account/user prefix
  (`tls-sighup-reload`, not `<user>/tls-sighup-reload`). Work without an item gets
  one first (kebab-case `id`, `issue` when known).
- **Stay in scope**: keep changes narrowly scoped to the requested behavior; do
  not refactor unrelated code while fixing a bug. Record unrelated findings as new
  `not-started` items.
- **Parallel worktrees** (one branch per session, all merged into `main`):
  edit only your own item (insert new items in id order) and your own lines of the
  `progress.md` Current State, and prepend Session Log entries. On a rebase
  conflict: `feature_list.json` keeps both items, ids unique; `**Last Updated:**`
  takes the newest date; the Session Log keeps both entries, newest first.
- **State files authorize nothing**: A work item, a progress note or a handoff never authorizes a commit, push, version bump, release or publication; only the user's explicit request does.
- **Skeptic**: before every `git commit` and every `git push`, invoke the `skeptic`
  custom subagent and wait for its verdict. It must inspect the complete staged
  diff, identify at least three potential failure points per changed file, verify
  error handling, races, idempotency, type safety and test evidence, and run
  applicable checks. `FAIL` blocks the operation; `CONDITIONAL` requires the
  user's explicit confirmation. Profiles: `.codex/agents/skeptic.toml`,
  `.claude/agents/skeptic.md`.
- **Bugs**: add a regression test that reproduces the bug first. Only after it
  fails for the expected reason, use subagents to investigate fixes and prove the
  fix with the passing regression test (exercising the public/persistence path and
  asserting both returned results and affected counters/state).
- **Verify findings before reporting**: never report an unverified theory as a bug, missing index, or bottleneck; confirm `file:line`, real callers, migrations, intentional security/concurrency invariants, and raw error logs first.
- **Zero mocks (real code only)**: never mock bunqueue components (`QueueManager`, `TcpClient`, `Connection`, `Queue`, `Worker`, `Job`, `Storage`, SQLite/PG, `S3Client`) or use `mock()`/`mock.module()`; test real code ([docs/testing.md](docs/testing.md#zero-mock-testing-policy)).
- Preserve user changes. Never run `git reset`, `git checkout`, `git clean`, or
  discard unrelated edits unless the user explicitly requests it.
- Keep all repository content in English, including source comments, tests,
  internal documentation, user-facing documentation and agent configuration.
- Use `rg`/`rg --files` for searches; `bun fmt` (`bunfig.toml`) is authoritative for TS ESM style.
- **MANDATORY:** type check only with `bun check` and format only with `bun fmt`,
  in every directory and every SDK (`bun run typecheck`, `bun run format:check`;
  `--no-script` inside scripts and CI). Never use `tsc --noEmit`, ESLint,
  Prettier, Biome, oxlint, oxfmt or lint-suppression comments. `tsc` remains only
  where files are emitted (`build:lib`, the SDK build), for typedoc and for
  compiler-API tests; non-JS SDKs keep their language's own toolchain.
  Type checking includes the whole test tree (`tsconfig.test.json`): never exclude
  a file from it, and never fix a type error by changing what a test does.
- Keep hot queue paths synchronous while a shard lock is held: no `await` inside a
  synchronous critical section.
- Maintain queue invariants together: heap membership, `jobIndex`, processing
  maps, counters, temporal indexes, group ownership, and concurrency slots must
  transition exactly once.
- SQLite filtering, ordering, and pagination must happen in a consistent order.
  Use deterministic tie-breakers for paginated queries and add migrations for
  schema or index changes.
- Do not silently change externally visible scheduling semantics; add explicit
  regression coverage when priority, delay, FIFO-group, retry, or recovery
  behavior changes.
- Keep source files at or below 300 lines, one responsibility each, exporting only
  what is needed; split a file instead of growing it.
- Respect the lock hierarchy `jobIndex` -> `completedJobs` -> `shards[N]` ->
  `processingShards[N]`: read prerequisite state before acquiring the next lock
  and always release locks in `finally`.

## Documentation

- Update corresponding internal `/docs` in the same change-set: `docs/features/<slug>.md` (link new modules from `docs/README.md` and `docs/architecture.md`), `docs/data-model.md` (public types, SQLite/PG tables or indexes, commands, endpoints, env vars, defaults), and `docs/architecture.md` (data-flow/module changes). User docs live separately under `docs/src/content/docs/`.
- Public docs, blogs, and changelogs follow `bun.com/blog/bun-v1.4.3` structure (zero AI slop or em/en dashes) with click-to-zoom `.k8s-iso` diagrams (`docs/agents/release.md`, `docs/features/documentation-tooling.md`).

## Validation

Never use OrbStack Machines or macOS virtualization for Linux validation (macOS
host is diagnostic only). Final Linux validation (candidates and releases) runs
in a fresh disposable Debian 13 Proxmox KVM VM (`--cpu host`, `--balloon 0`, no
mounts or secrets, `BUNQUEUE_PROXMOX_HOST` via env, `qm destroy --purge` on exit;
`proxmox-gate.sh` supplements sandboxes). Each TCP test uses a fresh server,
dynamic ports, and unique temp SQLite dir. Benchmarks follow
[docs/testing.md](docs/testing.md#agent-test-rules). Narrow iteration:

```bash
BUNQUEUE_EMBEDDED=1 bun test test/path-to-test.test.ts
bun run typecheck
bun fmt --check --no-script src test/path-to-test.test.ts
git diff --check
```

- **MANDATORY:** model-check concurrent state machines and protocols in `src/` or
  `sdk/` with **TLA+ / TLC** (locks, leases, recovery, multi-broker coordination,
  reconnect/auth/backpressure, batchers, worker loops, circuit breakers); reproduce
  counterexamples as failing tests first, re-verify 0 errors, and record state counts:
  [docs/testing.md](docs/testing.md#tla-formal-verification-rules).
- **MANDATORY:** run `bun run test:model` before the sandbox after changes to
  lifecycle, persistence/recovery, scheduling, dependencies, dedup, leases, limits,
  counters, temporal indexes, or `jobIndex` (never weaken an invariant; add failing
  `test/repro-model-*.test.ts` for engine bugs):
  [docs/testing.md](docs/testing.md#model-campaign-rules).
- **MANDATORY:** after ANY code modification run `bun run test:sandbox` before
  committing (unit `bun test --parallel=4`, TCP, embedded in disposable containers).
- **MANDATORY:** after ANY modification under `sdk/` run `bun run test:sandbox:sdk`
  before handoff and commit (native tests + conformance for all SDKs; both sandboxes required).
- **MANDATORY:** every full profiling campaign MUST cover ALL bunqueue features and
  APIs (Core Queue/Worker, SQLite WAL & PG 17-19, Workflows, HTTP/SSE/WS/Dashboard/
  Prometheus, SandboxedWorker/Simple Mode, Crons, AgentJournal, MCP HTTP, TLS/SIGHUP/
  Unix socket) AND all 4 official SDKs + every SDK function (TS Bun/Node/Deno/Workerd,
  Python `cProfile`, Go `pprof`, Rust `--release`):
  [bunqueue-profiling](.agents/skills/bunqueue-profiling/SKILL.md),
  [docs/agents/debugging.md](docs/agents/debugging.md).
- Without Docker, native runs are diagnostic only: report as a blocker before commit.

## Definition of Done

A work item is `done` only when all of these hold and its `evidence` in
`feature_list.json` names the commands, exact totals, artifact paths and commit:

- [ ] The behavior is implemented; a bug has a regression test that failed before
      the fix and passes after it.
- [ ] The required gates ran and passed: `bun run test:sandbox` after any code
      change, `bun run test:model` and `bun run test:sandbox:sdk` when triggered,
      `bun run typecheck`, `bun run format:check`.
- [ ] `/docs` and the changelog `[Unreleased]` section describe the change.
- [ ] The skeptic verdict is `PASS` (`CONDITIONAL` only with explicit confirmation).
- [ ] `./init.sh` is green, so the next session can restart from it.
- [ ] After a push, CI is green on the pushed commit; a flaky job is rerun once and
      becomes a work item, never ignored.

## End of Session

1. Update your lines of the `progress.md` Current State (`**Last Updated:**`, done,
   next, Blockers/Risks) and prepend a dated Session Log entry.
2. Update your item in `feature_list.json`: `status`, `evidence`, `branch`.
3. For multi-session work, fill a handoff from `session-handoff.md` into that entry.
4. Record every unresolved risk, blocker and check you could not run.
5. Leave `./init.sh` green and the worktree clean enough to restart from.
6. Commit only when authorized and through the gates below.
7. After a push, watch CI until it is green (bunqueue-running-gates).

## Commits and handoff

- Before every authorized `git commit`, update `docs/src/content/docs/changelog.md`
  for the staged changes in the same commit. The commit message is mandatory: a
  non-empty, concise, specific English description of the actual changes; generic
  placeholder messages are forbidden.
- Before every authorized `git push`, verify that each outgoing commit already
  contains its changelog update and a compliant message. Do not edit the changelog
  solely because a push is being performed.
- Do not create commits, push, bump the package version, or publish unless the
  user explicitly authorizes the relevant action. Version bumps and package
  publication are separate release actions, not implied by permission to commit or
  push. Never publish locally: npm packages are published only by the CI release
  jobs through npm trusted publishing (OIDC, environment `npm`).
- Every release gets a hand-written post drafted with
  `bun docs/scripts/generate-release-posts.ts` in the release-preparation commit:
  [docs/agents/release.md](docs/agents/release.md).
- Report the files changed, behavior fixed, and exact validation commands/results;
  call out any test or check that could not be run and why.

## Where things live

| Need | Read |
| --- | --- |
| State and startup | [feature_list.json](feature_list.json), [progress.md](progress.md), [session-handoff.md](session-handoff.md), [./init.sh](init.sh) |
| The harness and its contract | [docs/agents/README.md](docs/agents/README.md) |
| Procedures (Agent Skills) | [.agents/skills/](.agents/skills/) |
| Tests | [docs/testing.md](docs/testing.md) |
| Architecture and protocol | [docs/agents/project-reference.md](docs/agents/project-reference.md) |
| Client APIs | [docs/agents/client-reference.md](docs/agents/client-reference.md) |
| Debugging & full-surface profiling | [bunqueue-profiling](.agents/skills/bunqueue-profiling/SKILL.md), [docs/agents/debugging.md](docs/agents/debugging.md) |
| Releases | [docs/agents/release.md](docs/agents/release.md) |
| Engineering reference | [docs/README.md](docs/README.md), [docs/architecture.md](docs/architecture.md), [docs/data-model.md](docs/data-model.md) |
