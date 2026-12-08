# GSC-Driven SEO Overhaul Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Lift non-branded organic CTR and top-5 ranking across the exact Google Search Console query clusters (`bun background process`, `bullmq alternative/without redis/pro pricing/vs rabbitmq`, `sqlite job queue`, `bun cron`) while eliminating 100% of rendered title/description truncation regressions and verifying zero mobile (`390x844`) layout defects.

**Architecture:** Extract pure, unit-testable HTML/frontmatter SEO hygiene validators into `docs/scripts/validate-discovery-seo.ts` (wired into `docs/scripts/validate-discovery.ts` and `test/docs-seo-hygiene.test.ts`), enrich homepage Schema.org metadata in `docs/src/components/Head.astro`, publish one high-intent pillar guide (`/guide/bun-background-jobs/`) with a 2.5D `.k8s-iso` diagram, upgrade H1/title/description/sections/internal links across the top 15 GSC pages and `Footer.astro`, tighten all remaining oversized indexable titles/descriptions, and verify the built `docs/dist/` bundle on real `390x844` mobile & `1440x900` desktop headless Chrome before running the mandatory Docker sandbox gate.

**Tech Stack:** Astro 7, Starlight, TypeScript (ESM), Bun 1.4.5 (`bun test`, `bun check`, `bun fmt`), Headless Chrome (local verification only; zero new npm dependencies).

**Spec:** [docs/superpowers/specs/2026-12-08-seo-gsc-ctr-and-mobile-overhaul-design.md](../specs/2026-12-08-seo-gsc-ctr-and-mobile-overhaul-design.md)

## Global Constraints

- `0` modifications under `src/` or `sdk/`; `0` new dependencies in `package.json` or `docs/package.json`.
- `0` URL removals or breaking redirect changes in `docs/vercel.json`.
- All new/modified TypeScript files `<= 300` lines; typecheck ONLY with `bun run typecheck` (`bun check`), format ONLY with `bun run format:check` (`bun fmt`); never `tsc --noEmit`, ESLint, Prettier, Biome, or lint-suppression comments.
- Every indexable content page (`!isNonIndexableContentEntry(id, body)` and `id !== '404'`) MUST render: unique `<title>` (`<= 65` chars), unique `<meta name="description">` (`70..160` chars), exactly `1` `<h1>`, valid JSON-LD, and `og:type="article"` + valid `datePublished` on indexable `/blog/<slug>/` posts.
- Preserve `docs/src/lib/gitLastmod.ts`'s strict no-fake-dates contract: never inject `new Date()` into `TechArticle` when git history is absent; validate `TechArticle` date ISO format only when present.
- Every benchmark claim must match verified repo numbers (`docs/src/data/benchmark-vs-bullmq.json` or `0def20f6` / `v2.9.26`).
- License-only framing for BullMQ Pro (`Commercial license (BullMQ Pro)` vs `Free (MIT)`), never hardcoded external USD figures, and never falsely attribute open-source `FlowProducer` to BullMQ Pro.
- `0` added em (`—`) or en (`–`) dashes in `docs/src/content/docs/changelog.md`.
- Do NOT commit or push until explicitly authorized after full sandbox + Skeptic verification.

## Review Focus

1. **Starlight title suffix & HTML entity decoding mismatch:** Starlight appends ` | bunqueue` when frontmatter `title` omits `bunqueue` and HTML-encodes `&` as `&amp;` (`&#38;`). Source-level length checks must compute the rendered title (with suffix) and HTML validators must decode HTML entities before counting chars so `&amp;` doesn't falsely fail or pass length bounds. *(Pinned in Task 1 `test/docs-seo-hygiene.test.ts`.)*
2. **Uncommitted new guide & shallow-clone `TechArticle` dates:** A brand-new uncommitted `.mdx` file (`/guide/bun-background-jobs/`) has no git commit yet so `gitLastmod.ts` returns `undefined`. The validator MUST accept omitted `datePublished`/`dateModified` on `TechArticle` while strictly rejecting invalid date strings when present and strictly requiring `datePublished` on indexable `BlogPosting` pages. *(Pinned in Task 1 `test/docs-seo-hygiene.test.ts`.)*
3. **Existing `test/repro-docs-discovery-links.test.ts` fixture compatibility & `Dockerfile.test` sandbox context:** Adding `docs/scripts/validate-discovery-seo.ts` will fail `bun run test:sandbox` with `ENOENT` unless BOTH `Dockerfile.test` (`COPY`) AND `Dockerfile.test.dockerignore` (`!docs/scripts/validate-discovery-seo.ts`) include it AND `test/repro-docs-discovery-links.test.ts` copies it and gives each fixture route a distinct valid title, 70+ char description, and single `<h1>`. *(Pinned in Task 1.)*
4. **Raw JSX leak & executable snippet checks on new `/guide/bun-background-jobs/` page:** `validate-discovery.ts` inspects `llms-full.txt` and `dist/guide/bun-background-jobs.md` for raw JSX leaks (`<DocIsoDiagram>`, `<TldrCard>`) and checks `llms.txt` links; `docs/src/data/isoDiagrams/getStarted.ts` MUST stay `<= 300` lines and `docs/scripts/check-docs-data.ts` must pass. *(Pinned in Task 2 & Task 6.)*
5. **Milestone release post edits vs `generate-release-posts.ts --check`:** Tightening frontmatter descriptions on `blog/bunqueue-v2-9-{19,20,21,22,25,26}.md` must NOT break `bun docs/scripts/generate-release-posts.ts --check` (all 6 are hand-written milestone posts without `GENERATED_RELEASE_MARKER`). *(Pinned in Task 4.)*

---

### Task 1: Metadata Hygiene Validator, `Head.astro` Schema Polish & Automated SEO Contract Tests

**Files:**
- Create: `docs/scripts/validate-discovery-seo.ts` (`<= 180` lines)
- Modify: `docs/scripts/validate-discovery.ts` (import and call `validateIndexableSeoHtml`, stay `<= 300` lines)
- Modify: `docs/src/components/Head.astro` (add `WebSite.alternateName`, `SoftwareApplication.screenshot` & `featureList`)
- Modify: `Dockerfile.test` (add `COPY` for `docs/scripts/validate-discovery-seo.ts`)
- Modify: `Dockerfile.test.dockerignore` (add `!docs/scripts/validate-discovery-artifacts.ts` and `!docs/scripts/validate-discovery-seo.ts`)
- Modify: `test/repro-docs-discovery-links.test.ts` (copy `validate-discovery-seo.ts`; update fixture HTML to unique titles, 70-160c descriptions, single `<h1>`)
- Create: `test/docs-seo-hygiene.test.ts` (`<= 220` lines)

**Interfaces:**
- Produces (`docs/scripts/validate-discovery-seo.ts`):
  - `export const MAX_TITLE_CHARS = 65;`
  - `export const MIN_DESC_CHARS = 70;`
  - `export const MAX_DESC_CHARS = 160;`
  - `export function decodeHtmlEntities(input: string): string`
  - `export function renderedTitleLength(rawTitle: string): number`
  - `export function validateIndexableSeoHtml(entries: Array<{ url: string; html: string }>, failures: string[]): void`
- Consumes: `readSeoHead` from `../src/lib/reference-seo`.

- [ ] **Step 1: Write failing unit tests in `test/docs-seo-hygiene.test.ts`**
  Cover:
  1. `decodeHtmlEntities` decodes `&amp;`, `&lt;`, `&gt;`, `&quot;`, `&#39;`, `&#x27;` accurately before length counting (`"A &amp; B"` counts as 5 chars, not 9).
  2. `renderedTitleLength` accounts for ` | bunqueue` suffix only when `bunqueue` is absent (case-insensitive).
  3. `validateIndexableSeoHtml` catches: title > 65 chars, duplicate title across two URLs, description < 70 or > 160 chars, duplicate description across two URLs, missing `<h1>` or `> 1` `<h1>`, blog post missing `og:type="article"` or missing `BlogPosting.datePublished`, malformed JSON-LD, invalid `TechArticle.dateModified` string — while **passing** a valid `TechArticle` with omitted `datePublished`/`dateModified` (shallow-clone / uncommitted file contract).
  4. Source-tree contract test scanning every indexable file in `docs/src/content/docs/` (`!isNonIndexableContentEntry(id, body)` and `id !== '404'`): asserts rendered title `<= 65` chars, unique titles, description `70..160` chars, unique descriptions. (This test MUST FAIL initially on the current 38+ violating pages!)

- [ ] **Step 2: Run test to verify RED**
  Run: `BUNQUEUE_EMBEDDED=1 bun test test/docs-seo-hygiene.test.ts`
  Expected: FAIL (missing `docs/scripts/validate-discovery-seo.ts` and failing source-tree length checks).

- [ ] **Step 3: Implement `docs/scripts/validate-discovery-seo.ts` and wire into `validate-discovery.ts`, `Dockerfile.test`, `Dockerfile.test.dockerignore`, `test/repro-docs-discovery-links.test.ts`, and `Head.astro`**
  - Implement `decodeHtmlEntities`, `renderedTitleLength`, and `validateIndexableSeoHtml` cleanly in `docs/scripts/validate-discovery-seo.ts` (`<= 180` lines).
  - Call `validateIndexableSeoHtml(indexableHtmlEntries, failures)` in `docs/scripts/validate-discovery.ts`.
  - Update `Dockerfile.test`, `Dockerfile.test.dockerignore`, and `test/repro-docs-discovery-links.test.ts` so the sandbox container copies `validate-discovery-seo.ts` and fixture routes satisfy the new hygiene assertions.
  - Update `docs/src/components/Head.astro`: add `alternateName: ['bunQ', 'bunqueue.dev']` on `WebSite`, and `screenshot: \`${SITE}/og/index.png\`` + truthful `featureList` array on `SoftwareApplication`.

- [ ] **Step 4: Run unit & discovery link tests**
  Run: `BUNQUEUE_EMBEDDED=1 bun test test/docs-seo.test.ts test/repro-docs-discovery-links.test.ts test/docs-seo-hygiene.test.ts`
  Expected: `docs-seo.test.ts` and `repro-docs-discovery-links.test.ts` PASS; helper unit tests in `docs-seo-hygiene.test.ts` PASS while the source-tree frontmatter test stays RED until Tasks 3 & 4 fix the ~38 violating docs!

---

### Task 2: New Pillar Guide `/guide/bun-background-jobs/` & `.k8s-iso` Diagram

**Files:**
- Create: `docs/src/content/docs/guide/bun-background-jobs.mdx`
- Modify: `docs/src/data/isoDiagrams/getStarted.ts` (add `'guide/bun-background-jobs'` `DocIsoSpec`, keep file `<= 300` lines)
- Modify: `docs/astro.config.mjs` (add sidebar entry under `Get Started` or top of `Core Guides`)
- Modify: `docs/src/lib/sitemap.ts` (include `bun-background-jobs` in `0.9` priority regex)
- Modify: `docs/public/llms.txt` (add link under `Get Started` / `Core Guides`)

**Interfaces:**
- Produces: Canonical route `/guide/bun-background-jobs/` (`<DocIsoDiagram id="guide/bun-background-jobs" />`), auto-emitting `/guide/bun-background-jobs.md` and `/og/guide/bun-background-jobs.png`.
- Consumes: `DocIsoSpec` from `docs/src/components/diagrams/isoTypes.ts`, `TldrCard` and `DocIsoDiagram` components.

- [ ] **Step 1: Add `'guide/bun-background-jobs'` 2.5D isometric diagram in `docs/src/data/isoDiagrams/getStarted.ts`**
  Use `kind: 'compare'` comparing ad-hoc `setInterval` / detached `Bun.spawn` / PM2 scripts (lost on crash, no retries/backoff/concurrency caps) vs persistent `bunqueue` embedded or standalone broker (SQLite WAL / PostgreSQL, retries, stall recovery, `bunqueue top`). Verify `getStarted.ts` stays `<= 200` lines (`<= 300` cap).

- [ ] **Step 2: Author `docs/src/content/docs/guide/bun-background-jobs.mdx`**
  - Title: `'Bun Background Processes & Job Queues Without Redis'` (`51c` + ` | bunqueue` = `62c`).
  - Description (`<= 155c`): `'Run durable background processes and job queues in Bun without Redis or PM2: compare setInterval, Bun.spawn, embedded SQLite WAL, and dedicated worker processes.'` -> trim cleanly to `<= 155c` (`'Run durable background processes and task queues in Bun without Redis or PM2: compare setInterval, Bun.spawn, embedded SQLite WAL, and worker processes.'`, 152c).
  - H1: `Run background processes and job queues in Bun.`
  - Sections: `<TldrCard>`, `<DocIsoDiagram id="guide/bun-background-jobs" />`, comparison table (`setInterval` / `Bun.spawn` / PM2 / `bunqueue` Embedded / `bunqueue` Server), executable Bun TypeScript Pattern 1 (in-process SQLite WAL with `embedded: true`), Pattern 2 (dedicated worker process + `bunqueue start` + graceful `SIGTERM` + `bunqueue top`), Pattern 3 (scheduled background tasks with `upsertJobScheduler` + CPU-heavy offloading links), concise 4-item FAQ section, and **Related guides** links (`/guide/worker/`, `/guide/worker/errors/`, `/guide/cron/`, `/guide/databases/`, `/guide/comparison/`, `/guide/use-cases/`).

- [ ] **Step 3: Wire `/guide/bun-background-jobs/` into `docs/astro.config.mjs`, `docs/src/lib/sitemap.ts`, and `docs/public/llms.txt`**
  - Add `{ label: 'Bun Background Processes', link: '/guide/bun-background-jobs/' }` to `Get Started` in `docs/astro.config.mjs`.
  - Add `bun-background-jobs` to the `0.9` priority pattern in `docs/src/lib/sitemap.ts`.
  - Add `- [Bun Background Processes](https://bunqueue.dev/guide/bun-background-jobs/): ...` to `docs/public/llms.txt`.

- [ ] **Step 4: Run targeted checks**
  Run: `bun run check:docs-data && BUNQUEUE_EMBEDDED=1 bun test test/docs-llms-full.test.ts test/docs-diagram-zoom.test.ts test/docs-queue-snippets.test.ts`
  Expected: PASS (`0` errors, valid TypeScript fences, clean Markdown conversion).

---

### Task 3: Top-15 GSC Pillar Pages Search-Intent H1, Title, Description, Content & De-Cannibalization

**Files:**
- Modify:
  - `docs/src/content/docs/index.mdx`
  - `docs/src/content/docs/guide/comparison.mdx`
  - `docs/src/content/docs/guide/migration.mdx`
  - `docs/src/content/docs/guide/databases.mdx`
  - `docs/src/content/docs/guide/cron/index.mdx`
  - `docs/src/content/docs/architecture/cron-scheduler.mdx`
  - `docs/src/content/docs/guide/worker/index.mdx`
  - `docs/src/content/docs/guide/worker/errors.mdx`
  - `docs/src/content/docs/guide/introduction.mdx`
  - `docs/src/content/docs/faq.mdx`
  - `docs/src/content/docs/guide/use-cases.mdx`
  - `docs/src/content/docs/guide/benchmarks.mdx`
  - `docs/src/content/docs/guide/bullmq-benchmark.mdx`
  - `docs/src/content/docs/guide/sdks/index.mdx`
  - `docs/src/content/docs/guide/server.mdx`
  - `docs/src/content/docs/guide/quickstart.mdx`
  - `docs/src/content/docs/blog/index.mdx`

**Interfaces:**
- Consumes: Canonical `/guide/bun-background-jobs/` route from Task 2 and SEO length constraints (`title <= 65c` rendered, `70 <= desc <= 160c`) from Task 1.
- Produces: De-cannibalized topical pillar ownership, search-intent H1s, new comparison/migration/SQLite/FAQ sections, and bidirectional contextual "Related guides" links.

- [ ] **Step 1: Upgrade BullMQ & Storage cluster (`comparison.mdx`, `migration.mdx`, `databases.mdx`, `bullmq-benchmark.mdx`, `benchmarks.mdx`)**
  - `comparison.mdx`: Title `'BullMQ Alternative Without Redis: bunqueue vs BullMQ'` (`52c`), desc `<= 155c`, H1 `bunqueue vs BullMQ: open-source BullMQ alternative.`; add **BullMQ Pro Pricing & Licensing vs MIT bunqueue** table (strictly license-based — *"Commercial license (BullMQ Pro)"* vs *"Free (MIT)"* — covering Job Groups, native processor batches, group flows, Pro telemetry/NestJS while accurately stating basic `FlowProducer` is MIT in both, plus bunqueue's built-in Durable Saga Workflows, `bunqueue top`, Web Dashboard, 79-tool MCP) + concise **When to choose bunqueue vs BullMQ vs RabbitMQ** table; add Related guides links.
  - `migration.mdx`: Title `'Replace BullMQ Without Redis: Migrate in 5 Minutes'` (`50c` -> `61c`), desc `<= 155c`, H1 `Replace BullMQ without Redis: migrate to bunqueue.`; add concise **Migrating from BullMQ Pro** and **Switching from Redis to SQLite WAL or PostgreSQL** subsections; cross-link `/guide/comparison/`, `/guide/databases/`, `/guide/bullmq-benchmark/`.
  - `databases.mdx`: Title `'SQLite Job Queue & PostgreSQL 17-19 Storage'` (`43c` -> `54c`), desc `<= 155c`, H1 `SQLite job queue without Redis, or PostgreSQL HA.`; add clear **SQLite WAL Mode in Bun** subsection (`journal_mode = WAL`, single-file durability, write buffer, concurrency rule) targeting `sqlite job queue` & `bun sqlite wal mode`.
  - `benchmarks.mdx`: Tighten title (`'bunqueue Benchmarks: Queue, PostgreSQL & Workflows'`, `50c`) and desc (`<= 155c`); prominently link `/guide/bullmq-benchmark/` for the dedicated BullMQ head-to-head report.
  - `bullmq-benchmark.mdx`: Verify title/desc `<= 60c`/`155c` and cross-link `/guide/comparison/`, `/guide/migration/`, `/guide/benchmarks/`.

- [ ] **Step 2: Upgrade Bun Background / Worker / Cron / Use-Cases cluster (`cron/index.mdx`, `architecture/cron-scheduler.mdx`, `worker/index.mdx`, `worker/errors.mdx`, `use-cases.mdx`)**
  - `cron/index.mdx`: Title `'Bun Cron Jobs & Job Schedulers (upsertJobScheduler)'` (`51c` -> `62c`), desc `<= 155c`, H1 `Bun cron jobs & durable job schedulers.`; add clear cross-links to `/guide/bun-background-jobs/` and `/architecture/cron-scheduler/`.
  - `architecture/cron-scheduler.mdx`: Tighten title (`<= 54c`) and desc (`<= 155c`); add top callout routing users looking for Bun cron usage directly to `/guide/cron/`.
  - `worker/index.mdx`: Title `'Bun Worker API: Process Background Jobs at Scale'` (`48c` -> `59c`), desc `<= 155c`, H1 `Bun Worker API: process background jobs.`; cross-link `/guide/bun-background-jobs/`, `/guide/worker/errors/`, `/guide/worker/reliability/`.
  - `worker/errors.mdx`: Tighten desc (`<= 155c`), sharpen H1 `Worker retries, backoff & error handling.`, cross-link `/guide/worker/` and `/guide/dlq/`.
  - `use-cases.mdx`: Title `'Bun Background Job Use Cases & Production Patterns'` (`50c` -> `61c`), desc `<= 155c`, H1 `Production background job patterns for Bun.`; cross-link `/guide/bun-background-jobs/`, `/guide/comparison/`, `/guide/cron/`.

- [ ] **Step 3: Upgrade Entry & Authority cluster (`index.mdx`, `introduction.mdx`, `faq.mdx`, `sdks/index.mdx`, `server.mdx`, `quickstart.mdx`, `blog/index.mdx`)**
  - `index.mdx`: Keep `title` `<= 55c` (`'Bun Job Queue & Durable Workflows Without Redis'` -> `58c` with ` | bunqueue`), desc `<= 155c`.
  - `introduction.mdx`: Tighten desc (`<= 155c`), sharpen H1 `How bunqueue works: embedded, SQLite & PostgreSQL.`, add routing links to `/guide/bun-background-jobs/`, `/guide/comparison/`, `/guide/migration/`, `/guide/databases/`, `/faq/`.
  - `faq.mdx`: Add 4 truthful, concise `###` Q&As (auto-extracted into `FAQPage` JSON-LD by `Head.astro`):
    1. `### Can bunqueue replace BullMQ without Redis?`
    2. `### How does bunqueue compare to BullMQ Pro pricing?`
    3. `### How do I run background processes in Bun without PM2 or setInterval?`
    4. `### How does bunqueue work as a SQLite job queue (WAL mode)?`
  - `sdks/index.mdx`, `server.mdx`, `quickstart.mdx`, `blog/index.mdx`: Tighten descriptions (`<= 155c`) and add contextual pillar links.

- [ ] **Step 4: Run docs snippet & language-tab contract tests**
  Run: `BUNQUEUE_EMBEDDED=1 bun test test/docs-queue-snippets.test.ts test/docs-language-tabs.test.ts test/docs-homepage-snippets.test.ts test/docs-quickstart.test.ts`
  Expected: PASS (`0` fail).

---

### Task 4: Complete Metadata Length Hygiene Across All Remaining Indexable Pages

**Files:**
- Modify frontmatter `title` / `description` (zero prose or URL changes) across all remaining pages flagged by Task 1's source scan:
  - `docs/src/content/docs/k8s-simulator.mdx`
  - `docs/src/content/docs/guide/configuration.mdx`
  - `docs/src/content/docs/guide/cpu-intensive-workers.mdx`
  - `docs/src/content/docs/guide/env-vars.mdx`
  - `docs/src/content/docs/guide/integrations.mdx`
  - `docs/src/content/docs/guide/kubernetes.mdx`
  - `docs/src/content/docs/guide/monitoring.mdx`
  - `docs/src/content/docs/guide/version-performance-2-9-4.mdx`
  - `docs/src/content/docs/guide/sdks/rust.mdx`
  - `docs/src/content/docs/guide/sdks/typescript.mdx`
  - `docs/src/content/docs/guide/dlq/index.mdx`
  - `docs/src/content/docs/guide/queue/groups.mdx`
  - `docs/src/content/docs/guide/worker/reliability.mdx`
  - `docs/src/content/docs/guide/workflow/{agent-sdks.md,ai-agents.mdx,api.mdx,approval.mdx,durability.mdx,rollback.mdx,steps.mdx}`
  - `docs/src/content/docs/blog/{bunqueue-v2-9-19.md,bunqueue-v2-9-20.md,bunqueue-v2-9-21.md,bunqueue-v2-9-22.md,bunqueue-v2-9-25.md,bunqueue-v2-9-26.md,cutting-memory-footprint-60-percent.md}`
  - `docs/src/content/docs/architecture/{index.mdx,client-sdk.mdx,data-structures.mdx}`
  - `docs/src/content/docs/examples/postgres-multibroker/{index.mdx,docker.mdx,reliability.mdx,validation.mdx}`
  - `docs/src/content/docs/api/types.mdx`

- [ ] **Step 1: Tighten every remaining oversized `<title>` (`<= 65c` rendered) and `<meta description>` (`70..160c`, target `130..155c`)**
  Preserve every factual metric and unique phrasing while eliminating truncation (and watch out for YAML single-quote escaping when apostrophes appear, e.g. `cutting-memory-footprint-60-percent.md`).

- [ ] **Step 2: Run SEO hygiene & release-post checks**
  Run: `BUNQUEUE_EMBEDDED=1 bun test test/docs-seo-hygiene.test.ts test/docs-seo.test.ts && bun docs/scripts/generate-release-posts.ts --check`
  Expected: **GREEN (`0` fail)** — `test/docs-seo-hygiene.test.ts` flips RED -> GREEN across ALL 127 indexable pages, and `generate-release-posts.ts --check` reports `263 posts match the changelog`.

---

### Task 5: Global Footer Hub Upgrade + Internal Docs, Changelog & State Files

**Files:**
- Modify: `docs/src/components/Footer.astro`
- Modify: `docs/features/documentation-tooling.md`
- Modify: `docs/src/content/docs/changelog.md` (`[Unreleased]` section, `0` added em/en dashes)
- Modify: `feature_list.json` (close `package-dist-bundling-and-dts-pruning` as `done` with commit `f78c82cb` + CI run `48099000051`; add `docs-seo-gsc-ctr-and-mobile-overhaul` as `in-progress` on branch `docs-seo-gsc-ctr-overhaul`)
- Modify: `progress.md` (update Current State & prepend dated Session Log entry)

- [ ] **Step 1: Upgrade `docs/src/components/Footer.astro` link columns**
  Add high-impression pillar links without cluttering mobile 2-column footer layout:
  - Product column: add `Migrate from BullMQ` (`/guide/migration/`), `vs BullMQ Benchmarks` (`/guide/bullmq-benchmark/`), `SQLite & PostgreSQL` (`/guide/databases/`).
  - Docs column: add `Background Jobs in Bun` (`/guide/bun-background-jobs/`), `Cron & Schedulers` (`/guide/cron/`), `Client SDKs` (`/guide/sdks/`), `FAQ` (`/faq/`).

- [ ] **Step 2: Update `docs/features/documentation-tooling.md` and `docs/src/content/docs/changelog.md`**
  - Document `docs/scripts/validate-discovery-seo.ts`, the new rendered `<title>`/`<meta description>`/`<h1>`/`og:type`/JSON-LD hygiene guards, `Head.astro` homepage `@graph` additions, and `/guide/bun-background-jobs/`.
  - Add concise `[Unreleased]` entry in `docs/src/content/docs/changelog.md` with `0` added em/en dashes.

- [ ] **Step 3: Update `feature_list.json` and `progress.md`**
  - Mark `package-dist-bundling-and-dts-pruning` `done` with commit `f78c82cbc18a4410e893553a454ca48c32e97053` and CI run `48099000051` (attempt 1 GREEN, `ci-watch.sh` exit `0`).
  - Insert `docs-seo-gsc-ctr-and-mobile-overhaul` in strict alphabetical `id` order as `in-progress` on `docs-seo-gsc-ctr-overhaul`.

---

### Task 6: Full Astro Build, Real `390x844` Mobile & `1440x900` Desktop Audit, and Mandatory Gates

**Files:**
- Modify (only if headless mobile audit uncovers real overflow/clipping/tap-target defects): `docs/src/styles/*.css`
- Update evidence after green sandbox: `feature_list.json`, `progress.md`

- [ ] **Step 1: Full Astro build + `validate:discovery` + docs unit suites**
  Run: `bun run --cwd docs build && bun run check:docs-data && bun docs/scripts/generate-release-posts.ts --check && BUNQUEUE_EMBEDDED=1 bun test test/docs-*.test.ts test/repro-docs-discovery-links.test.ts`
  Expected: `0` Astro warnings, `Discovery outputs OK` (including new SEO HTML hygiene checks across all 127 indexable pages), `docs data OK`, `263 posts match`, all docs tests PASS.

- [ ] **Step 2: Live Headless Chrome `390x844` (Mobile) + `1440x900` (Desktop) audit on built `docs/dist/`**
  Serve `docs/dist/` on an ephemeral localhost port (do NOT touch any existing dev server on `:4322`) and run a temporary script against locally installed Chrome via CDP (zero new deps) across all 10 top landing pages (`/`, `/guide/bun-background-jobs/`, `/guide/comparison/`, `/guide/migration/`, `/guide/databases/`, `/guide/cron/`, `/guide/worker/`, `/guide/benchmarks/`, `/guide/bullmq-benchmark/`, `/faq/`):
  - Assert `document.documentElement.scrollWidth <= window.innerWidth` on every route at both `390x844` and `1440x900`.
  - Check hero CTA / nav / footer touch spacing and table/diagram bounding boxes (no horizontal bleed outside viewport).
  - Fix any real CSS defect found, rebuild `docs`, and re-run the audit to `0` issues.

- [ ] **Step 3: Freeze tree & run mandatory validation gates**
  Run:
  ```bash
  bun run typecheck
  bun run format:check
  git diff --check
  ./init.sh </dev/null
  ```
  Stage all changes, record `git write-tree`, run `bun run test:sandbox` on the frozen staged tree, inspect `artifacts/test-sandbox/<timestamp>/summary.md`, update `feature_list.json`/`progress.md`, verify `gate-delta.sh --gated <hash>` exit `3` + focused readers, and invoke Pre-Commit Skeptic (`PASS`). Wait for user commit/push authorization before committing or pushing.
