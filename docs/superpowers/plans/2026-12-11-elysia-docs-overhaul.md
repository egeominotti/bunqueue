# Elysia-Style Documentation Overhaul & 16-Lesson Interactive Tutorial Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `subagent-driven-development` + `dispatching-parallel-agents` across strictly disjoint file sets. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Redesign bunqueue's public and internal documentation into an Elysia-inspired, code-first editorial experience with a `/table-of-content/` hub, a lean 2-level ~54-link sidebar, a 16-lesson 3-pane in-browser `/tutorial/` playground, consolidated public pages with 301 redirects, and ~42-45% leaner current-state internal engineering docs.

**Architecture:** Stay on Astro 7 + Starlight + React 19 (zero new npm dependencies, 0 KB JS on guide pages, React island isolated strictly to `/tutorial/`). Execute in 2 disjoint parallel waves (Wave A: 6 parallel workers on zero-overlap file trees; Wave B: 2 workers wiring the Tutorial UI and `/table-of-content/` + sidebar + redirects + CSS + discovery), followed by full docs/test/sandbox verification.

**Tech Stack:** Astro 7.3.5, Starlight 0.42.5, React 19, TypeScript, Bun 1.4.5, `bun check`, `bun fmt`.

**Spec:** `docs/superpowers/specs/2026-12-11-elysia-docs-overhaul-design.md`

## Global Constraints

- Stay on branch `feat-zero-dep-native-msgpack`; do NOT touch `src/` or `sdk/` library code; do NOT add dependencies to `package.json` or `docs/package.json`.
- All repository content strictly in English; zero em/en dashes (`—`/`–`) in public docs, blog posts, or changelog.
- Every new TypeScript/TSX file under `docs/src/` MUST stay `<= 300` lines.
- Type check ONLY with `bun check` / `bun run typecheck` and format ONLY with `bun fmt` (never `tsc --noEmit`, ESLint, Prettier, Biome).
- Preserve all SEO hygiene rules (`title <= 65c` rendered with `| bunqueue`, `description 70-160c`, single `<h1>`, zero raw JSX leaks in `.md` twins/`llms-full.txt`), `sitemap-0.xml >= 60` URLs, `79 tools` MCP count across the 9 tested files, current Docker version tags across the 6 tested files, verbatim `firstJob.ts`/`README.md` sync, all 7 executable code-block headings in `guide/workflow/agent-sdks.md`, the 12 core tested guides' contracts (`<Tabs syncKey="lang">` on 5 hubs, `## Custom ID limits`, compiling TS blocks), `DocIsoDiagram` ids `guide/queue/deduplication` and `api/types`, and `CLAUDE.md`/`AGENTS.md` 12 KiB budgets & anchor resolution.
- Never run `git commit`, `git push`, `git reset`, `git checkout`, or `git clean`.

## Review Focus

1. **Infinite loops / runaway async user code in `/tutorial/`:** `executor.ts` must bound execution with a 5s timeout + clear error message and clean up all virtual timers/workers on completion or timeout (tested in `test/docs-interactive-tutorial.test.ts`).
2. **TS syntax edge cases in the zero-dep tutorial type-stripper:** User edits with `const x: number = 1`, `async (job: Job<{ id: string }>) =>`, `as const`, or `import { Queue } from 'bunqueue/client'` must strip cleanly without corrupting string literals or object colons (tested in `test/docs-interactive-tutorial.test.ts`).
3. **Broken inbound URLs or redirect chains after page consolidation:** Every retired route must have a direct 301 redirect in `docs/vercel.json` targeting a real canonical route/anchor (never another redirect), and zero internal markdown links may point to retired slugs.
4. **Silent loss of normative contracts in internal `docs/*.md`:** Lock hierarchy (`jobIndex -> completedJobs -> shards[N] -> processingShards[N]`), SQLite/PG schema tables, wire commands, Proxmox Debian 13 gate rules (zero OrbStack remnants!), and every `#anchor` linked from `CLAUDE.md`/`AGENTS.md`/`.agents/skills/` must survive intact.
5. **Mobile & dark/light theme regressions on `/tutorial/` and `/table-of-content/`:** Both new pages must use `--docs-*` / `--sl-*` CSS variables, never leak `.not-content` typography overrides (`test/docs-theme-not-content.test.ts`), and stack cleanly below `900px`.

---

## Wave A (6 Disjoint Parallel Tasks)

### Task 1: Interactive Tutorial In-Browser Runtime, 16 Lessons & RED/GREEN Test
**Files:**
- Create: `docs/src/lib/tutorial/types.ts` (<= 160L)
- Create: `docs/src/lib/tutorial/runtime.ts` (<= 295L)
- Create: `docs/src/lib/tutorial/workflowRuntime.ts` (<= 260L)
- Create: `docs/src/lib/tutorial/executor.ts` (<= 240L)
- Create: `docs/src/lib/tutorial/highlighter.ts` (<= 180L)
- Create: `docs/src/data/tutorialLessons1.ts` (<= 280L — Ch. 1-2, Lessons 1-6)
- Create: `docs/src/data/tutorialLessons2.ts` (<= 280L — Ch. 2-4, Lessons 7-12)
- Create: `docs/src/data/tutorialLessons3.ts` (<= 280L — Ch. 4-5, Lessons 13-16)
- Create: `docs/src/data/tutorialLessons.ts` (<= 40L — barrel exporting `TUTORIAL_LESSONS`, `TUTORIAL_CHAPTERS`)
- Test: `test/docs-interactive-tutorial.test.ts` (<= 220L)

**Interfaces:**
- Produces:
  - `export interface TutorialLesson { id: string; number: number; chapter: string; title: string; summary: string; explanation: string; assignment: string; hint: string; starterCode: string; solutionCode: string; verify: (ctx: TutorialRunResult) => { passed: boolean; message: string }; }`
  - `export interface TutorialSnapshot { jobs: TutorialJobView[]; logs: TutorialLogEntry[]; streams: Record<string, string[]>; workflows: TutorialWorkflowView[]; events: string[]; }`
  - `export interface TutorialRunResult { ok: boolean; error: string | null; durationMs: number; snapshot: TutorialSnapshot; passed: boolean; checkMessage: string; }`
  - `export function runTutorialLesson(code: string, lesson: TutorialLesson, options?: { timeoutMs?: number }): Promise<TutorialRunResult>`
  - `export function runTutorialSandbox(code: string, options?: { timeoutMs?: number }): Promise<TutorialRunResult>`
  - `export function highlightTypeScript(code: string): HighlightToken[][]`
- Verification: `bun test test/docs-interactive-tutorial.test.ts` passes all 16 lessons (16 starter RED + 16 solution GREEN + timeout + type-stripper edge cases).

### Task 4: Public Guides Wave 1 (Start Here + Core Queue/Worker/Flows/Cron/DLQ/Simple/Streaming/Rate-Limit/Frameworks)
**Files (ONLY these paths):**
- Modify: `docs/src/content/docs/guide/introduction.mdx` (absorb concise key-concepts glossary `#key-concepts`), `quickstart.mdx` (absorb shared `queues.ts` singleton + `shutdownManager()` `#project-structure`), `installation.mdx`, `migration.mdx`, `comparison.mdx`, `bun-background-jobs.mdx`, `queue/{index,deduplication,manage,groups}.mdx`, `worker/{index,errors,reliability}.mdx`, `cron/index.mdx`, `dlq/index.mdx`, `flow/index.mdx`, `rate-limiting.mdx`, `cpu-intensive-workers.mdx`, `streaming.mdx`, `simple-mode.mdx`, `hono.mdx`, `elysia.mdx`, `use-cases.mdx`.
- Editorial transformation: replace pre-code marketing `<div class="bq-wrap bq-hero">` + `<TldrCard>` + stacked diagram walls with crisp Elysia-style `# Title` (or concise lead) + immediate runnable code in Screen 1, short scannable sections, zero internal SQL schema/TLA+/class-name trivia, ~35-45% line cut. Preserve all 12 core tested guide contracts (`<Tabs syncKey="lang">` on the 5 hubs, `## Custom ID limits`, `DocIsoDiagram id="guide/queue/deduplication"`, compiling TS blocks, `79 tools` in `introduction`/`quickstart`, Docker tags in `installation`, updated links in `hono.mdx`/`elysia.mdx` pointing to `/guide/quickstart/#project-structure`).

### Task 5: Public Guides Wave 2 (Workflows, AI/MCP, SDKs, Ops/Deploy/K8s, Benchmarks, FAQ, `README.md`)
**Files (ONLY these paths):**
- Modify: `docs/src/content/docs/guide/workflow/{index,quickstart,steps,rollback,durability,approval,ai-agents}.mdx`, `docs/src/content/docs/guide/workflow/agent-sdks.md` (preserve ALL 7 tested code headings & runnable TS blocks!), `docs/src/content/docs/guide/ai-gpu-queues.mdx`, `mcp.mdx`, `sdks/{index,typescript,python,go,rust}.mdx`, `deployment.mdx` (absorb `production.mdx` crash-outcome matrix + `<OpsIsoDiagram variant="prod-durability">` + buffered vs durable table under `#production-checklist`; drop duplicate 78L K8s YAML -> link `kubernetes.mdx`), `kubernetes.mdx` (strip TLA+/schema v27/chaos bloat, keep crisp K8s manifests & probes), `server.mdx`, `databases.mdx`, `configuration.mdx`, `env-vars.mdx`, `tls.mdx`, `monitoring.mdx`, `dashboard.mdx`, `cli.mdx`, `top.mdx`, `webhooks.mdx`, `backup.mdx`, `iot-edge.mdx`, `benchmarks.mdx`, `bullmq-benchmark.mdx`, `docs/src/content/docs/faq.mdx`, `troubleshooting.mdx`, `security.mdx`, `contributing.mdx`, `skills/bunqueue/workflow.md`, `README.md` (split L262 wall into 3 crisp bullets; keep `firstJob.ts` sync, `79 tools`, Docker tags!).
- Migrate `guide/workflow/api.mdx`'s 7-state `<StateDiagram>`, `EngineOptions` defaults table, 16-event catalog, and engineering boundaries into `guide/workflow/durability.mdx#engine-reference` (do NOT delete `api.mdx` yet; Task 3 handles deletions + redirects atomically).

### Task 6: Public API (TCP 9->4, HTTP, Types), Architecture (9->5 + Fix v38) & Examples (643->260L + PG 7->2)
**Files (ONLY these paths):**
- Modify: `docs/src/content/docs/api/http/{index,jobs,queues,dlq-cron,monitoring,realtime-events}.mdx`, `docs/src/content/docs/api/tcp/{index,jobs,control,monitoring}.mdx` (absorb `flows` into `jobs`, `dlq`+`cron` into `control`, `queries`+`workers` into `monitoring` with clean `#anchors`), `docs/src/content/docs/api/types.mdx` (trim to lean index linking `/reference/`, keep `DocIsoDiagram id="api/types"`).
- Delete retired TCP pages: `docs/src/content/docs/api/tcp/{queries,dlq,cron,flows,workers}.mdx`.
- Modify: `docs/src/content/docs/architecture/{index,data-structures,persistence,tcp-protocol,cron-scheduler}.mdx` (fix `persistence.mdx` v37->v38 and 5/7-step count!).
- Delete retired Architecture pages: `docs/src/content/docs/architecture/{client-sdk,domain-layer,application-layer,model-based-testing}.mdx`.
- Modify: `docs/src/content/docs/examples.mdx` (TS/Bun-first ~260L, keep 3 interactive widgets & 13 `##` headings in order), `docs/src/content/docs/examples/postgres-multibroker/index.mdx` (concise walkthrough + GitHub links), Create `docs/src/content/docs/examples/postgres-multibroker/setup.mdx` (Docker Compose, operations & verification excerpts + GitHub links).
- Delete retired PG example pages: `docs/src/content/docs/examples/postgres-multibroker/{docker,queues-workers,reliability,flows,operations,validation}.mdx`.

### Task 7: Internal Engineering Docs Wave 1 (11 Largest Core/Feature Files)
**Files (ONLY these paths):**
- Modify: `docs/features/postgres-multibroker.md`, `docs/data-model.md`, `docs/testing.md` (MUST remove stale OrbStack Machine paragraphs L405-411 & L650-664 and retired exit-3 narration L630-648 while keeping all anchors linked by `CLAUDE.md`/`AGENTS.md`!), `docs/architecture.md`, `docs/features/client-worker-sdk.md`, `docs/features/documentation-tooling.md`, `docs/features/client-queue-sdk.md`, `docs/features/workflow-engine.md`, `docs/features/persistence.md`, `docs/README.md`, `docs/agents/skill-evals.md`.
- Cut ~50% lines (12,366L -> ~6,200L) while preserving 100% of current-state schemas, lock hierarchy, contracts, `79 tools` counts, and all `#anchors` referenced by `CLAUDE.md`, `AGENTS.md`, `docs/agents/*.md`, and `.agents/skills/**/*.md`.

### Task 8: Internal Engineering Docs Wave 2 (Remaining ~44 `docs/features/*.md` & `docs/agents/*.md` Files)
**Files (ONLY these paths):**
- Modify remaining files under `docs/features/*.md` (excluding the 6 files owned by Task 7) and `docs/agents/{README,project-reference,client-reference,debugging,release}.md` (excluding `skill-evals.md`).
- Strip release-patch retrospectives, `:line` code narrations, and repeated prose (~35-40% cut, 16,453L -> ~10,500L), preserving every file path, every `#anchor` linked by harness/skills, and `79 tools` in `mcp-server.md`.

---

## Wave B (After Wave A Completes)

### Task 2: Interactive Tutorial 3-Pane Elysia UI & `/tutorial/` Page
**Files:**
- Create: `docs/src/components/tutorial/InteractiveTutorial.tsx` (<= 260L)
- Create: `docs/src/components/tutorial/LessonPane.tsx` (<= 180L)
- Create: `docs/src/components/tutorial/CodeEditor.tsx` (<= 180L)
- Create: `docs/src/components/tutorial/OutputPane.tsx` (<= 220L)
- Create: `docs/src/components/tutorial/PipelineLanes.tsx` (<= 170L)
- Create: `docs/src/components/tutorial/tutorial.css` (<= 280L)
- Create: `docs/src/content/docs/tutorial.mdx` (<= 30L)
- Consumes exact interfaces from Task 1 (`docs/src/lib/tutorial/*`, `docs/src/data/tutorialLessons.ts`).

### Task 3: `/table-of-content/` Hub, Header/Hero/Sidebar Overhaul, Editorial CSS Polish, 301 Redirects & Discovery/Tests Sync
**Files:**
- Create: `docs/src/content/docs/table-of-content.mdx` + `docs/src/styles/table-of-content.css`
- Delete retired guide pages (whose content was migrated in Wave A): `docs/src/content/docs/guide/{version-performance-2-9-4,sdk-benchmarks,production,glossary,integrations}.mdx`, `docs/src/content/docs/guide/workflow/api.mdx`.
- Modify: `docs/src/lib/siteNav.ts`, `docs/src/components/HomeHero.astro`, `docs/astro.config.mjs` (lean 2-level ~54-link sidebar), `docs/vercel.json` (add permanent 301 redirects for all 19 retired routes with zero redirect chains), `docs/src/pages/llms-full.txt.ts` (`ORDER` updated with `table-of-content`, `tutorial`, 2 PG example routes, 4 TCP routes, 5 architecture routes, retired routes removed), `docs/public/llms.txt` (updated links), `docs/scripts/validate-discovery.ts` & `docs/scripts/validate-discovery-artifacts.ts` (update PG example 2-route check), `docs/src/styles/docs-theme.css` (elevate clean Elysia editorial rhythm & clean heading/code/callout styling without breaking `docs-theme-not-content.test.ts`), and align any affected assertions in `test/docs-*.test.ts`.

---

## Wave C (Final Verification & Gates)
- [ ] `bun test test/docs-interactive-tutorial.test.ts` (16/16 RED starter + GREEN solution)
- [ ] `bun test test/docs-*.test.ts test/agent-harness-*.test.ts test/agent-skills-*.test.ts test/source-architecture.test.ts test/ci-change-detection.test.ts`
- [ ] `bun run check:docs-data && bun docs/scripts/generate-release-posts.ts --check && bun run --cwd docs build`
- [ ] `bun run typecheck && bun run format:check && git diff --check`
- [ ] Update `docs/src/content/docs/changelog.md` `[Unreleased]`, `feature_list.json`, `progress.md`, and run fresh Proxmox Debian 13 KVM `test:sandbox` + `proxmox-gate.sh` + `./init.sh` (all green, 0 VMs left on Proxmox).
