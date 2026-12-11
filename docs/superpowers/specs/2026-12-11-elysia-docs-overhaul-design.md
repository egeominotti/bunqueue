# Elysia-Style Documentation Overhaul & 16-Lesson Interactive Tutorial Design

**Date:** 2026-12-11
**Branch:** `feat-zero-dep-native-msgpack` (explicitly requested by user on current branch)
**Scope:** Full documentation simplification across `bunqueue.dev` public Astro/Starlight docs, root `README.md`, and ALL active internal engineering docs (`docs/*.md`, `docs/features/*.md`, `docs/agents/*.md`), plus a new `/table-of-content/` hub and a 16-lesson 3-pane in-browser `/tutorial/` interactive playground modeled on `elysiajs.com`.

---

## 1. Intent & Why

User feedback:
1. Current documentation feels overly verbose and exposes unnecessary internal implementation details.
2. Adopt the `https://elysiajs.com/` and `https://elysiajs.com/table-of-content.html` documentation style across **all** docs (public and internal).
3. Build an **insane, comprehensive Interactive Tutorial** (`/tutorial/`) modeled on `https://elysiajs.com/tutorial/` that lets developers try **every bunqueue feature live in the browser**.

Our 4-agent audit found:
- **Public site (`docs/src/content/docs/`, ~16,000 lines excluding blog, 103 leaf sidebar links across 3 levels):** leaks SQL schema versions (`v22`-`v27`), internal index/class names (`CompactJob`, `PostgresJobStreamHub`), TLA+ counts, CI logs, and `v2.9.27` RSS deltas; duplicates deploy/ops across 5 files (1,421 lines), workflow across 9 files (2,157 lines), TCP API across 9 files (1,529 lines), 35 language tab blocks in `examples.mdx` (643 lines), and 7 sidebar entries for one PG demo; has 30-60 lines of repetitive chrome before code; and ships obsolete guide pages (`version-performance-2-9-4.mdx`, stale `sdk-benchmarks.mdx`) plus live drift (`persistence.mdx` v37 vs v38; `README.md:262` 1,900-char single-line dump).
- **Internal engineering docs (`docs/*.md`, `docs/features/*.md`, `docs/agents/*.md`, 29,502 lines across 62 files):** grew via chronological patch/PR accretion (`postgres-multibroker.md` 2,353L, `data-model.md` 2,321L, `testing.md` 1,617L still containing 2 stale OrbStack paragraphs contradicting `AGENTS.md`).

---

## 2. Goals, Non-Goals & Anti-Goals

### Goals
1. **Elysia-style `/table-of-content/` hub & lean 2-level sidebar (~52 leaf links, down from 103 across 3 levels):** `/table-of-content/` becomes the guided entry map (header `Docs` link points here); sidebar stays strictly max 2 levels deep with ~52 curated primary entries while every secondary/SEO page remains live, linked from `/table-of-content/` and parent guides, and indexed in `sitemap-0.xml`.
2. **16-Lesson 3-Pane Interactive Tutorial (`/tutorial/`):** Zero-dependency React 19 + TypeScript in-browser playground covering **every** bunqueue capability live in the browser with syntax-highlighted editor, animated live job pipeline lanes (`waiting / delayed / active / completed / dlq`), live streaming token viewer, auto-graded assignments, diffable "Show Answer" + 1-click Apply, Sandbox free-play toggle, and `localStorage` progress tracking.
3. **Code-first public guides (~35-45% line cut):** 1-2 sentence explanations before runnable snippets; zero internal schema numbers, TLA+ counts, CI logs, or historical release deltas in user guides; keep high-signal `.k8s-iso` diagrams where they genuinely clarify concepts and strip repetitive chrome stacks.
4. **Targeted structural consolidation with 301 redirects & zero lost operational facts:** Consolidate truly redundant pages with permanent 301 redirects in `docs/vercel.json`, migrating all non-duplicate operational tables/diagrams before retiring any route. Keep `sitemap-0.xml` well above the `>= 60` CI floor (~90 canonical URLs).
5. **Current-state internal engineering docs (~42-45% cut across ALL 62 active internal files: 29,502 -> ~16,500-17,500 lines):** Rewrite diary-bloated internal docs into crisp current-state normative specs, delete stale OrbStack paragraphs in `docs/testing.md`, keep every file path intact (zero broken links), and preserve 100% of lock hierarchy, schema contracts, wire commands, and invariants.
6. **100% green CI, SEO, discovery, and test contracts:** Intentionally update structural doc tests, `docs/public/llms.txt`, `docs/src/pages/llms-full.txt.ts`, `docs/vercel.json`, and `docs/scripts/validate-discovery.ts` alongside the overhaul.

### Non-Goals
- No changes to runtime `src/` or `sdk/` library code.
- No rewriting/deleting historical release blog posts (`blog/bunqueue-v*.md`), `changelog.md`, `docs/superpowers/`, or `docs/benchmarks/`.
- No new npm dependencies in `docs/package.json` or root `package.json`.
- No removing `/simulator/`, `/k8s-simulator/`, `/academy/`, or generated TypeDoc `/reference/`.

### Anti-Goals (Failure Conditions)
- Any removed URL missing a permanent 301 redirect in `docs/vercel.json`.
- Dropping unique operational reference tables/diagrams when retiring a page.
- Breaking SEO hygiene (`title <= 65c`, `description 70-160c`, single `<h1>`, `.md` twin parity, zero raw JSX leaks in `llms-full.txt`).
- Breaking the 7 live executable code-block tests in `guide/workflow/agent-sdks.md`, the 79-tool MCP count check, Docker version tag checks, `firstJob.ts`/`README.md` sync, or `CLAUDE.md`/`AGENTS.md` 12 KiB budgets & anchor checks.
- Any new TypeScript/TSX file under `docs/src/` exceeding 300 lines.

---

## 3. Approaches Considered

| Approach | Summary | Trade-offs | Decision |
| --- | --- | --- | --- |
| **A. Full Elysia Redesign (Selected)** | Add `/table-of-content/` + 16-lesson `/tutorial/`; lean 2-level ~52-link sidebar; consolidate redundant pages with 301 redirects (migrating unique operational tables first); cut ~40-45% public lines and ~42-45% internal lines across all 62 active internal docs; preserve high-intent SEO pages, simulators, and high-value `.k8s-iso` diagrams. | Requires intentional updates to structural doc tests (`validate-discovery`, `llms-full.txt.ts`, `vercel.json`, `docs-examples-page`). Solves both prose verbosity and navigation sprawl at the root. | **Chosen by user** |
| **B. In-Place Text Diet Only** | Add `/table-of-content/` + `/tutorial/` and trim prose inside every existing page without consolidating URLs or shrinking the sidebar. | Minimal test/redirect churn, but leaves 103-link 3-level sidebar and fragmentation intact. | Rejected |
| **C. Ultra-Minimalist Pure Text Clone** | Strip all diagrams, simulators, and aggressively delete >50% of pages. | Throws away bunqueue's unique visual differentiators, simulators, and SEO landing coverage. | Rejected |

---

## 4. Detailed Architecture & Resolved Design Calls

### 4.1 Header Navigation, Homepage Hero & `/table-of-content/` Hub (Builder Call Resolved)
- **Header (`docs/src/lib/siteNav.ts`, stays strictly 5 links + CTA — zero `50rem` breakpoint overflow):**
  1. `Docs` -> `/table-of-content/` (repointed from `/guide/introduction/`)
  2. `Tutorial` -> `/tutorial/` (replaces `Terminal UI` in the 5-link top bar; `bunqueue top` remains featured in `/table-of-content/`, sidebar, and hero quick links)
  3. `AI Agents` -> `/guide/ai-gpu-queues/`
  4. `Academy` -> `/academy/`
  5. `Blog` -> `/blog/`
  - Primary CTA button: `Get started` -> `/guide/quickstart/`
- **Homepage Hero (`HomeHero.astro`):**
  - Primary button: `Quickstart in 30s` (`/guide/quickstart/`)
  - Secondary button: `Interactive Tutorial` (`/tutorial/`)
  - Quick links row directly below: `AI, LLM & GPU Guide` (`/guide/ai-gpu-queues/`), `Table of Content` (`/table-of-content/`), `Terminal UI` (`/guide/top/`), `GitHub`
- **`/table-of-content/` Hub (`docs/src/content/docs/table-of-content.mdx`):**
  Modeled on `elysiajs.com/table-of-content.html` — concise section headers + scannable link cards (zero filler paragraphs):
  1. **Interactive Tutorial** callout -> `/tutorial/` (16 live in-browser TypeScript lessons)
  2. **First Up:** `At a Glance` (`/guide/introduction/`), `Quick Start` (`/guide/quickstart/`), `Installation` (`/guide/installation/`)
  3. **AI Skills & For LLMs:** `/skill.md`, `/llms.txt`, `/llms-full.txt`, `/guide/mcp/`
  4. **From BullMQ?:** `Migration Guide` (`/guide/migration/`), `bunqueue vs BullMQ` (`/guide/bullmq-benchmark/`), `Comparison` (`/guide/comparison/`)
  5. **Essential Chapter:** `Queue` (`/guide/queue/`), `Worker` (`/guide/worker/`), `Workflow Engine` (`/guide/workflow/`), `Flows & Cron` (`/guide/flow/`, `/guide/cron/`), `Storage & Deployment` (`/guide/databases/`, `/guide/deployment/`)
  6. **More Patterns:** `Live Streaming`, `Rate Limiting & TPM`, `Dead Letter Queue`, `FIFO Groups`, `Simple Mode`, `AI & GPU Queues`, `CPU-Intensive Workers`, `Monitoring & CLI` (`monitoring`, `dashboard`, `cli`, `top`), `TLS & Security` (`tls`, `security`), `Configuration & Env` (`server`, `configuration`, `env-vars`, `webhooks`, `backup`, `iot-edge`, `kubernetes`)
  7. **SDKs & Integrations:** `TypeScript`, `Python`, `Go`, `Rust`, `Elysia`, `Hono`, `AI Agent SDKs`, `Code Examples`, `PostgreSQL HA Example`
  8. **Reference & Tools:** `TypeDoc API Reference`, `HTTP API`, `TCP Protocol`, `Architecture`, `Benchmarks`, `Simulators`, `Video Academy`, `Troubleshooting & FAQ`

### 4.2 Lean 2-Level Sidebar (`docs/astro.config.mjs`) — Strictly <= 55 Leaf Links, Max 2 Levels (Builder Call Resolved)
To satisfy **both** a crisp ~52-link, max-2-level sidebar **and** keeping all high-intent SEO/operational routes live (no broken `docs-docker-tags-version.test.ts` or `docs-mcp-tool-count.test.ts` checks), the sidebar lists ONLY the curated primary path (~52 leaf links across 6 flat 2-level groups — ZERO 3rd-level nesting!). Secondary/deep-dive routes (`server`, `env-vars`, `security`, `dashboard`, `top`, `webhooks`, `backup`, `iot-edge`, `bun-background-jobs`, `bullmq-benchmark`, `api/types`, `api/http/*`, `api/tcp/*`, `architecture/*`, `examples/postgres-multibroker/setup`) remain live canonical pages reachable via `/table-of-content/` and prominent in-page links on their hub pages:

1. **Start Here (7):** `Table of Content`, `Interactive Tutorial`, `At a Glance`, `Quick Start`, `Installation`, `From BullMQ`, `Comparison`
2. **Core Concepts (12):** `Queue`, `Deduplication`, `Queue Management`, `FIFO Groups`, `Worker`, `Error Handling`, `Reliability & Locks`, `CPU-Intensive Workers`, `Rate Limiting`, `Streaming`, `Dead Letter Queue`, `Cron & Flows` (2 items: `Cron Jobs`, `Flows (Parent-Child)`) + `Simple Mode` (14 total)
3. **Workflows & AI (9):** `Workflow Overview`, `Quickstart`, `Steps & Branching`, `Rollback & Saga`, `Durability & Engine Reference`, `Human Approvals`, `AI Agents`, `AI Agent SDKs`, `AI & GPU Queues` + `MCP Server` (10 total)
4. **SDKs & Recipes (10):** `SDK Overview`, `TypeScript`, `Python`, `Go`, `Rust`, `Elysia`, `Hono`, `Code Examples`, `PostgreSQL HA Example`, `Use Cases`
5. **Production (7):** `Deployment`, `Kubernetes`, `Storage & Databases`, `Configuration`, `TLS`, `Monitoring & CLI` (`Monitoring`, `CLI`), `Troubleshooting & FAQ` (`Troubleshooting`, `FAQ`) (9 total; `server`, `env-vars`, `security`, `dashboard`, `top`, `webhooks`, `backup`, `iot-edge` linked prominently from their hub + `/table-of-content/`)
6. **Reference & Playgrounds (8 — flat, no 3rd level!):** `Interactive Simulator`, `K8s Simulator`, `Video Academy`, `TypeDoc API Reference`, `HTTP API` (hub -> `/api/http/`), `TCP Protocol` (hub -> `/api/tcp/`), `Benchmarks`, `Architecture` (hub -> `/architecture/`) + `Changelog` & `Contributing`

Total sidebar leaf links: **~54 links, strictly max 2 levels deep** (down from 103 links across 3 levels).

### 4.3 Public Page Consolidation, Content Migration & 301 Redirects (Builder Calls #3 & #6 Resolved)
Every retired route gets a permanent 301 redirect in `docs/vercel.json`, and ALL unique non-duplicate operational content is explicitly migrated BEFORE deletion:

| Retired Route | Destination (301 Redirect) | Non-Duplicate Content Preserved |
| --- | --- | --- |
| `/guide/version-performance-2-9-4/` | `/guide/benchmarks/` | Historical release study; evergreen numbers live in `/guide/benchmarks/` & `/guide/bullmq-benchmark/` |
| `/guide/sdk-benchmarks/` | `/guide/benchmarks/` | Outdated v2.8.43 snapshot retired |
| `/guide/production/` | `/guide/deployment/#production-checklist` | Migrate crash-outcome matrix ("If it dies, what happens?"), `<OpsIsoDiagram variant="prod-durability">`, and buffered vs `durable: true` table into `deployment.mdx` |
| `/guide/glossary/` | `/guide/introduction/#key-concepts` | Migrate key term definitions into concise glossary table inside `introduction.mdx` |
| `/guide/integrations/` | `/table-of-content/#sdks-integrations` | Migrate shared `queues.ts` singleton, separate-worker split, and `shutdownManager()` patterns into `quickstart.mdx#project-structure` and update links in `hono.mdx` & `elysia.mdx` |
| `/guide/workflow/api/` | `/guide/workflow/durability/#engine-reference` | Migrate 7-state `<StateDiagram>`, `EngineOptions` defaults table, 16-event catalog, and operational boundaries table into `durability.mdx#engine-reference`; link raw TS interfaces to TypeDoc `/reference/`; update `skills/bunqueue/workflow.md` |
| `/api/tcp/{queries,dlq,cron,flows,workers}/` | Consolidated into 4 clean pages: `/api/tcp/` (Overview & Wire), `/api/tcp/jobs/` (Jobs & Flows), `/api/tcp/control/` (Control, DLQ & Cron), `/api/tcp/monitoring/` (Queries, Monitoring & Workers) with exact `#anchor` 301 redirects | Keep every command signature & key response field in compact tables; eliminate trivial 2-line per-command JSON boilerplate |
| `/examples/postgres-multibroker/{docker,queues-workers,reliability,flows,operations,validation}/` | Consolidated into 2 clean pages: `/examples/postgres-multibroker/` (Overview & Walkthrough) + `/examples/postgres-multibroker/setup/` (Docker Compose, Operations & Verification) with 301 redirects for all 6 old sub-routes | **Builder Call #6:** Replace the 6 full-file 775-line `?raw` code dumps with concise runnable excerpts + GitHub links to `examples/postgres-multibroker/*`; update `validate-discovery.ts` and `llms-full.txt.ts` for the 2-route canonical structure |
| `/architecture/{client-sdk,domain-layer,application-layer,model-based-testing}/` | Consolidated into 5 evergreen pages: `/architecture/` (Overview & Layers), `/architecture/data-structures/`, `/architecture/persistence/` (fix v38 bug & step count!), `/architecture/tcp-protocol/`, `/architecture/cron-scheduler/` with 301 redirects | Move contributor `src/` file maps & QA harness internals to internal `docs/architecture.md` & `docs/features/model-based-testing.md` |

**`examples.mdx` Strategy (Builder Call #4 Resolved):**
- Rewrite `examples.mdx` to be **TypeScript/Bun-first** (cut the 35 repetitive multi-language tab blocks, adding one clean top callout linking Python/Go/Rust parity to `/guide/sdks/*`), trimming it from 643 -> ~260 lines.
- **Keep** the 3 interactive widgets (`ExamplesLearningPath`, `JobJourney`, `TopologyExplorer`) and keep `examples.mdx`'s 13 section headings in order so `test/docs-examples-page.test.ts` stays green with minimal/zero churn!

**Explicitly preserved (trimmed in place, never deleted):**
- All 12 core tested guides (`queue/{index,deduplication,manage,groups}`, `worker/{index,errors,reliability}`, `cron/index`, `dlq/index`, `flow/index`, `rate-limiting`, `cpu-intensive-workers`) preserving their 4-language `<Tabs syncKey="lang">` on the 5 `*/index.mdx` hubs, `## Custom ID limits`, and compiling TS fences.
- All 7 live executable code-block headings in `guide/workflow/agent-sdks.md`.
- All 9 files tested for `79 tools` (`docs-mcp-tool-count.test.ts`) and all 6 files tested for Docker tags (`docs-docker-tags-version.test.ts`).
- `api/types.mdx` trimmed into a concise entry-point map linking to TypeDoc `/reference/` while keeping `DocIsoDiagram id="api/types"`.

### 4.4 The 16-Lesson "Insane" 3-Pane Interactive Tutorial (`/tutorial/`)
- **Route:** `docs/src/content/docs/tutorial.mdx` (`template: splash`, `tableOfContents: false`) rendering `<InteractiveTutorial client:load />`.
- **Zero new dependencies:** Pure React 19 + TypeScript (all files `<= 300` lines).
- **Real In-Browser Bunqueue Mini-Engine (`docs/src/lib/tutorial/`):**
  - `runtime.ts` (<= 295L) + `workflowRuntime.ts` (<= 260L) + `executor.ts` (<= 240L) + `highlighter.ts` (<= 180L):
  - Implements real async in-browser semantics for:
    - `Queue` (`add`, `addBulk`, `getJob`, `getJobState`, `getJobCounts`, `getDlq`, `retryDlq`, `purgeDlq`, `pause`, `resume`, `drain`, `setGlobalRateLimit`, `upsertJobScheduler`, `getJobStream`, `streamJob`, `getDeduplicationJobId`, `removeDeduplicationKey`, `close`)
    - `Worker` (`concurrency`, `tags`, `minWaitMs`, `minWaiting`, `job.updateProgress()`, `job.log()`, `job.stream()`, `job.getChildrenValues()`, event listeners `completed`/`failed`/`progress`, `close`)
    - `UnrecoverableError` (skips remaining retries -> immediate DLQ)
    - `QueueEvents` (`completed`, `failed`, `progress`, `delayed`, `stream`)
    - `Bunqueue` (Simple Mode all-in-one processor & multi-route `routes`)
    - `FlowProducer` (`add` nested parent + `children` tree, children execute first, parent receives `job.getChildrenValues()`)
    - `Workflow` + `Engine` (`.step(name, fn, { compensate })`, `.waitFor(event)`, `engine.start()`, `engine.signal()`, `engine.getExecution()`, reverse Saga rollback on step failure!)
  - Lightweight TS type-stripper + bounded async sandbox (`5s` timeout, captured `console`, zero DOM/network access).
  - Real-time snapshot emitter feeding the UI: job lanes (`waiting`, `delayed`, `active`, `completed`, `dlq`), per-job badges (`priority`, `attempts`, `progress%`, `groupId`, `tags`, `weight`, `delay`), live stream chunks, workflow execution graph states, and timestamped console logs!
- **16 Progressive Hands-On Lessons (`docs/src/data/tutorialLessons{1,2,3}.ts`, each <= 280L):**
  - **Ch. 1 Foundations:**
    1. `First Queue & Worker` — push a job and return a computed result
    2. `Job Priorities` — make a `priority: 10` urgent job overtake normal jobs
    3. `Delayed Jobs` — schedule future execution with `delay`
    4. `Progress & Logs` — emit `job.updateProgress()` and `job.log()` milestones
  - **Ch. 2 Reliability:**
    5. `Retries, Backoff & UnrecoverableError` — recover transient failures and short-circuit fatal errors
    6. `Dead Letter Queue (DLQ)` — inspect failed jobs with `getDlq()` and replay with `retryDlq()`
    7. `Deduplication & Idempotency` — prevent duplicate work with `deduplication: { id, ttl }`
    8. `Cron & Repeating Jobs` — schedule recurring executions with `upsertJobScheduler` / `repeat`
  - **Ch. 3 Scale & Control:**
    9. `FIFO Groups (Multi-Tenant)` — guarantee sequential per-tenant ordering via `groupId` while other tenants run concurrently
    10. `Weighted Rate Limiting (LLM TPM)` — enforce token budgets using `setGlobalRateLimit` + per-job `weight`
    11. `Queue Control & Batch Predicates` — `pause()`, `resume()`, and `minWaiting` pull gating
    12. `Simple Mode (Bunqueue)` — single-object queue + worker + named `routes`
  - **Ch. 4 AI Agents & GPU Fleets:**
    13. `GPU & Capability Tag Routing` — match `tags: ['gpu:h100', 'region:eu']` across specialized workers
    14. `Live Token Streaming` — emit incremental LLM chunks with `job.stream()` and consume via `queue.streamJob()`
  - **Ch. 5 Orchestration:**
    15. `Parent-Child Flows (FlowProducer)` — fan-out parallel children and aggregate via `job.getChildrenValues()`
    16. `Durable Workflows, Saga Rollback & Signals` — multi-step `Workflow` with `.compensate()` rollback AND `.waitFor('approved')` + `engine.signal()`!
- **3-Pane Elysia-Style UI (`docs/src/components/tutorial/` — each file <= 280L):**
  - `InteractiveTutorial.tsx`, `LessonPane.tsx`, `CodeEditor.tsx`, `OutputPane.tsx`, `PipelineLanes.tsx`, `tutorial.css`
  - **Left Pane:** Chapter selector + progress bar (`X/16 completed`) + concise Elysia-style explanation + Assignment card (live green checkmark when solved) + collapsible **Show Answer** (shows solution code + 1-click **Apply Solution**) + `Prev` / `Next` buttons.
  - **Top-Right Pane:** `index.ts` tab + **Sandbox Free-Play** toggle + lightweight syntax-highlighted monospace editor (`IBM Plex Mono`, line numbers, `Tab` indent, `Cmd/Ctrl+Enter` Run) + `Run` & `Reset` buttons.
  - **Bottom-Right Pane:** 3 live tabs:
    - **Console & Check:** live assignment pass/fail banner + timestamped logs + execution duration
    - **Queue Lanes:** real-time job cards across `Waiting`, `Delayed`, `Active`, `Completed`, `DLQ` (with priority, progress bar, group, tags, attempts)
    - **Live Stream & Workflow:** live token stream replay panel + workflow step/compensation timeline!
  - Persists completed lessons in `localStorage` (`bq-tutorial-progress-v1`); responsive vertical stack on mobile (`< 900px`); full dark/light Starlight theme compatibility.
- **Automated RED/GREEN Test (`test/docs-interactive-tutorial.test.ts`):**
  - Verifies all 16 lessons: every starter snippet executes without crashing AND starts with `passed === false` (RED), and every solution snippet passes with `passed === true` and exact runtime state invariants (GREEN)!

### 4.5 Public Prose Editorial Rules & `README.md`
- Code in the first screen (1-2 sentences -> runnable TypeScript snippet).
- Strip repetitive pre-code `Hero` + `TldrCard` + `DecisionGrid` stacks that repeat the same bullets.
- Zero internal SQL schema numbers, index/class names, TLA+ state counts, CI logs, or `v2.9.x` RSS deltas in user guides.
- Fix live drift: `architecture/persistence.mdx` consistent `v38` + accurate step count; `README.md:262` split from 1,900-char single line into 3 crisp bullets linking to `/guide/bullmq-benchmark/` (preserving `firstJob.ts` sync, `79 tools`, and Docker version tags).

### 4.6 Internal Engineering Docs Overhaul — ALL 62 Active Internal Files (Builder Call #2 Resolved)
Target: **29,502 -> ~16,500-17,500 lines (~42-45% cut)** across ALL active internal docs while keeping every file path and every anchor referenced by `CLAUDE.md`/`AGENTS.md` intact:
- **Wave 1 (11 largest files, 12,366L -> ~6,200L):** `postgres-multibroker.md` (2,353 -> ~800L), `data-model.md` (2,321 -> ~1,250L), `testing.md` (1,617 -> ~750L, deleting the 2 stale OrbStack paragraphs + retired exit-3 narration), `architecture.md` (1,371 -> ~700L), `client-worker-sdk.md` (929 -> ~450L), `documentation-tooling.md` (827 -> ~400L), `client-queue-sdk.md` (824 -> ~400L), `workflow-engine.md` (795 -> ~420L), `persistence.md` (750 -> ~380L), `docs/README.md` (289 -> ~140L), `docs/agents/skill-evals.md` (~120L cut). Keep `docs/protocol.md` (683L) concise and normative (~620L).
- **Wave 2 (remaining ~44 files under `docs/features/*.md` & `docs/agents/*.md`, 16,453L -> ~10,500L):** Strip chronological bugfix retrospectives, `:line` code narrations, and repeated tables across every feature doc while keeping current-state APIs, invariants, config defaults, and module boundaries crisp and accurate.

---

## 5. Verification & Gate Plan

1. `bun test test/docs-interactive-tutorial.test.ts` (16/16 lessons RED starter + GREEN solution).
2. `bun test test/docs-*.test.ts test/agent-harness-*.test.ts test/agent-skills-*.test.ts test/source-architecture.test.ts test/ci-change-detection.test.ts` (all green).
3. `bun run check:docs-data && bun docs/scripts/generate-release-posts.ts --check && bun run --cwd docs build` (`astro build` + `validate-discovery.ts` green, `sitemap-0.xml >= 60`, zero raw JSX leaks, all SEO checks green).
4. `bun run typecheck && bun run format:check && git diff --check`.
5. Full mandatory Linux gates on fresh Proxmox Debian 13 KVM VM (zero OrbStack!): `bun run test:sandbox` + `proxmox-gate.sh` + `./init.sh` green, with 0 VMs left on Proxmox.
