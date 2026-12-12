# Agent Harness

How coding agents start, stay in scope, verify changes, and hand off work. Claude Code reads [`CLAUDE.md`](../../CLAUDE.md) and Codex reads [`AGENTS.md`](../../AGENTS.md) — both carry the same mandatory rules and route on demand to the reference pages below. Gate verdict/cleanup internals live in [Agent Harness Reliability](../features/agent-harness.md).

| Subsystem | Artifact | Purpose |
| --- | --- | --- |
| Instructions | `CLAUDE.md`, `AGENTS.md` | Mandatory invariants, gates, Startup Workflow, Working Rules, Definition of Done, End of Session, routing table |
| State | [`feature_list.json`](../../feature_list.json), [`progress.md`](../../progress.md) | Work items (status, dependencies, evidence), Current State, Blockers, newest-first Session Log |
| Verification | [`init.sh`](../../init.sh) | Fast startup check; full gates live in [testing.md](../testing.md) |
| Scope | `feature_list.json` deps & branches | At most one `in-progress` item per branch, acyclic dependencies, evidence-gated `done` |
| Lifecycle | [`session-handoff.md`](../../session-handoff.md) | Multi-session handoff template pasted into `progress.md` Session Log |

## Reference pages

| Page | Contents |
| --- | --- |
| [project-reference.md](./project-reference.md) | Architecture flow, sharding, lock hierarchy, memory bounds, env/protocol/CLI/schema cross-links, background tasks, repository map |
| [client-reference.md](./client-reference.md) | Simple Mode (`Bunqueue`), Workflow Engine, Client SDK, `JobOptions`, `WorkerOptions` |
| [debugging.md](./debugging.md) | Debug endpoints, memory debugging, mandatory full-surface CPU/heap/leak profiling rules |
| [release.md](./release.md) | Release authorization, release checklist, npm trusted publishing, release blog posts |
| [skill-evals.md](./skill-evals.md) | Skill trigger evaluation methodology, costs, and measured rates |
| [Agent test rules](../testing.md#agent-test-rules) | Isolation rules, model campaigns, TLA+ formal verification, Proxmox Debian 13 VM checklist, test hygiene |

The engineering reference ([README.md](../README.md), [architecture.md](../architecture.md), [data-model.md](../data-model.md), [features/](../features/)) and source code are authoritative; keep these agent summaries aligned in the same change-set.

## Work items (`feature_list.json`) & Parallel Worktrees

Each entry in `features[]` has:

| Field | Contract |
| --- | --- |
| `id` | Unique, stable kebab-case (`issue-189-tls-reload`), kept in sorted `id` order |
| `name`, `description` | Short title and acceptance criteria |
| `dependencies` | Existing `id`s forming no cycle; a `done` item depends only on `done` items |
| `status` | `not-started`, `in-progress`, `blocked`, or `done` |
| `evidence` | Required for `done`: commands run, exact totals, artifact paths or commit/tree hash, skeptic verdict, and CI run after push |
| `issue` | Optional GitHub issue number (`null` if none) |
| `branch` | Required for `in-progress`: branch name without account prefix (`tls-sighup-reload`, not `<user>/tls-sighup-reload`); max one `in-progress` item per branch |

**Parallel worktree merge rules:**
- Use `<topic>` (plus a short unique suffix if colliding) without account prefixes in committed files.
- Edit only your own `feature_list.json` item (insert new items in `id` order) and your own lines in `progress.md` Current State; prepend Session Log entries. On rebase conflict: keep both items (unique `id`s), take the newest `**Last Updated:**` date, and keep both Session Log entries newest first.
- State files record ownership only; they **never** authorize a commit, push, version bump, release, or publication.

## `init.sh`

`./init.sh` prints workspace, branch, and `HEAD`, enforces `bun --version` against `BUN_VERSION` in `.github/workflows/ci.yml`, runs `bun install --frozen-lockfile --ignore-scripts`, `bun run typecheck`, `bun run format:check`, `git diff --check`, `git diff --cached --check`, and fast harness + [skills](#skills) contract tests (~10 s, `set -euo pipefail`). Slow process-heavy Machine/CLI suites run in `bun run test:sandbox` and are inventoried in `test/agent-harness-init.test.ts`.

- Uses `git rev-parse --show-prefix` so it works in worktrees and case-insensitive paths, and skips git checks with a notice in sanitized Proxmox VM snapshots lacking `.git`.
- Flags: `--workspace` (print location/branch/HEAD only), `--full` (also run `bun run test:sandbox`). Writes only ignored outputs (`node_modules`, `sdk/typescript/dist`, `dist`, `docs/node_modules`).
- Green `./init.sh` is part of Definition of Done, not a replacement for `bun run test:sandbox`.

## Contract Tests

`test/agent-harness-{instructions,state,init}.test.ts` (`test/agent-harness-support.ts`, run via `bun test test/agent-harness`) enforce:

- `CLAUDE.md` and `AGENTS.md` <= 12 KiB with all mandatory sections, routes, gates (`bun run test:sandbox` matched standalone), skeptic verdicts (`FAIL` blocks, `CONDITIONAL` requires confirmation), authorization rules, parallel-worktree conflict rules, and CI rules.
- Every relative link and `#anchor` in `CLAUDE.md`, `AGENTS.md`, `progress.md`, `session-handoff.md`, and `docs/agents/*.md` resolves to a real target/heading.
- `feature_list.json` schema, ordering, acyclicity, one-per-branch rule, and `done` evidence floor; `progress.md` and `session-handoff.md` required sections.
- `init.sh` executable bash contract and slow-test inventory completeness.
- No harness files leak into the npm `files` allow-list; `Dockerfile.test` and `Dockerfile.test.dockerignore` include every harness file and `docs/agents/`.

## Skills

Task-specific Agent Skills live in [`.agents/skills/`](../../.agents/skills/) (read by Codex, Gemini CLI, Cursor, Copilot) with relative symlinks in `.claude/skills/<name> -> ../../.agents/skills/<name>` for Claude Code (on Windows, clone with `git clone -c core.symlinks=true`). Skills encode procedures and gotchas and link to `CLAUDE.md`/`AGENTS.md` without overriding rules. (Root `skills/bunqueue/` and `agents/` are the separate end-user Claude Code plugin.)

| Skill | Purpose |
| --- | --- |
| [bunqueue-dev](../../.agents/skills/bunqueue-dev/SKILL.md) | Contributor orientation: architecture, source layout, conventions, skill routing |
| [bunqueue-working-sessions](../../.agents/skills/bunqueue-working-sessions/SKILL.md) | Session start/end, work items, `progress.md`, handoff, Definition of Done evidence |
| [bunqueue-fixing-bugs](../../.agents/skills/bunqueue-fixing-bugs/SKILL.md) | Reproduce-first bug workflow, subagents, docs/changelog, skeptic rounds until `PASS` |
| [bunqueue-profiling](../../.agents/skills/bunqueue-profiling/SKILL.md) | 5-layer CPU/heap/5-cycle leak proof (`heapStats`, V8 snapshots, `mimallocDump`, `smaps_rollup`), Linux `perf`/FlameGraph |
| [bunqueue-running-gates](../../.agents/skills/bunqueue-running-gates/SKILL.md) | Gate selection, sandbox KPIs, failure classification, `gate-delta.sh`, read-only `ci-watch.sh` (exit `0` green, `1` failed, `3` flaky rerun, `4` no verdict) |
| [bunqueue-running-machine-gates](../../.agents/skills/bunqueue-running-machine-gates/SKILL.md) | Proxmox clean Debian 13 KVM VM gate (`proxmox-gate.sh`), verified `qm destroy --purge` on every exit |
| [bunqueue-omega-certification](../../.agents/skills/bunqueue-omega-certification/SKILL.md) | 8-Act zero-mock full-surface Omega Certification Suite (`test:omega`, `test:omega:proxmox`): 4-language polyglot relay, `SIGKILL` SQLite/PG19 HA failover, hostile sandbox, transports/TLS, Workflows/MCP/CLI, zero-leak/orphan proof |
| [bunqueue-releasing](../../.agents/skills/bunqueue-releasing/SKILL.md) | Explicit-request-only release procedure (stops without user request; verified through tag, GitHub release, Docker, npm) |
| [bunqueue-working-autonomously](../../.agents/skills/bunqueue-working-autonomously/SKILL.md) | Explicit-request-only unattended local work loop (one item/branch/worktree, gates, skeptic, hard stops for releases/destructive actions) |

**Skill directory contract:**
- `SKILL.md`: portable frontmatter (`name` matching dir, single-line `description` <= 1024 chars without `<`/`>`, optional `license`/`metadata`), body < 500 lines with a Gotchas section.
- `references/` (1 level deep, linked from `SKILL.md`, Contents section if > 100 lines), `scripts/` (strict bash 3.2-compatible <= 300 lines, `--help`, `--dry-run`, distinct exit codes, stderr diagnostics, linked from `SKILL.md`), optional `assets/` and `agents/openai.yaml` (`policy.allow_implicit_invocation: false` for explicit-only skills).
- `evals/evals.json`: `skill_name`, >= 8 `should_trigger: true` queries, >= 8 near-miss `should_trigger: false` queries, >= 3 `evals` scenarios. Run trigger evals with `bun scripts/agents/run-skill-evals.ts` (see [skill-evals.md](./skill-evals.md)).
- Guarded by the 11 `test/agent-skills*.test.ts` suites (`bun test test/agent-skills`), checking layout, symlinks, frontmatter, links/anchors, eval shapes, script dry-runs, `gate-delta.sh`, Proxmox VM gate safety/cleanup, eval runner cancellation, `ci-watch.sh` verdicts, tools audit, npm exclusion, and `Dockerfile.test` inclusion.
