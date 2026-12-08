# Design: GSC-Driven SEO Overhaul (CTR, Search-Intent Pillars, Metadata Hygiene & Mobile Audit)

- **Date:** 2026-12-08
- **Branch:** `docs-seo-gsc-ctr-overhaul` (base `f78c82cb`)
- **Work item:** `docs-seo-gsc-ctr-and-mobile-overhaul`
- **Scope:** `docs/` + `test/` + `docs/features/documentation-tooling.md` + `docs/src/content/docs/changelog.md` (`0` files under `src/` or `sdk/`, `0` new dependencies, `0` URL removals or breaking redirects)

---

## 1. Intent & Why

Analysis of the 3-month Google Search Console export (`bunqueue.dev-Performance-on-Search-2026-12-08.xlsx`, data through `2026-12-06`) combined with a direct audit of the built HTML in `docs/dist/` and source files in `docs/src/content/docs/` shows two things:

1. **Baseline timing context:** Commit `4943accc` (`docs-seo-geo-perf-perfection`, shipped `2026-12-07`, one day after the GSC window) already resolved crawl-budget bloat (262 auto-generated patch posts marked `noindex, follow`, sitemap reduced from `382` to `126` URLs), switched to 7 Latin-only `@fontsource` fonts, eliminated duplicate `<h1>` tags (`PageTitle.astro`), and added JSON-LD (`SoftwareApplication`, `TechArticle`, `BlogPosting`, `FAQPage`, `BreadcrumbList`). In addition, the `34.29` Mobile average position was heavily skewed by two 2-day Discover/broad-SERP spikes (`Nov 26-28`: `2,697` impressions at pos `32.5-37.9`; `Dec 3-4`: `3,597` impressions at pos `39.5-40.6`), while normal daily average position sits at `6-11`.
2. **Unresolved high-impact SEO & CTR gaps still live on `main` today:**
   - **Severe search-intent & keyword mismatch on page-1 queries:** Searching all `130+` pages in `docs/src/content/docs/` for `"background process" | "without redis" | "sqlite job queue" | "bullmq alternative"` matches only **4 files**. Neither `/guide/comparison/` (`1,500` impr), `/guide/migration/` (`2,187` impr, `0.27%` CTR), `/guide/databases/`, `/guide/worker/`, nor `/guide/cron/` contain the exact phrases developers are searching in GSC.
   - **Poetic H1s replacing search-intent H1s:** Because `PageTitle.astro` downgrades `frontmatter.title` to a hidden `<div>` on `.bq-hero` pages, the only `<h1>` Google sees on top landing pages is poetic copy (e.g., *"The use cases teams run."*, *"BullMQ code, minus Redis."*, *"Cron jobs & schedulers on a clock."*, *"Worker API: pull, process, ack."*).
   - **SERP truncation across 38+ indexable pages:** Live rendered HTML audit found **37+ indexable pages with `<meta name="description">` over `160` characters** (up to `416` chars on `/blog/bunqueue-v2-9-22/`, `312c` on `/blog/bunqueue-v2-9-26/`, `225c` on `/k8s-simulator/`, `201c` on `/blog/cutting-memory-footprint-60-percent/`, `192c` on `/guide/benchmarks/`, `175c` on `/guide/use-cases/`, `164c` on `/guide/introduction/` and `/guide/cron/`) and **10 indexable pages with rendered `<title>` over `65` characters** (up to `84` chars).
   - **Uncovered high-intent page-1 GSC query clusters (`0-1.5%` CTR):**
     - `bun background process` (83 impr, pos 3.64, 1 click) + `bun task manager` (30, pos 5.60) + `what is bun background process` (12, pos 5.58) + `bun process task manager` (12, pos 7.75) + `bun worker(s)` (60, pos 8.1-9.1) + `bun job(s)` (39, pos 4.6-4.9) + `pm2 bun` (6, pos 8.17) -> **242+ impressions in top 9, only 3 clicks**.
     - BullMQ cluster: `bullmq alternative(s)` (103 impr, pos 5.38-14.94, 2 clicks) + `replace bullmq` (54, pos 12.72, 0 clicks) + `bullmq vs` (41, pos 7.88) + `bullmq vs rabbitmq` (46, pos 27.33) + `bullmq sqlite` (23, pos 1.74, 1 click) + `bullmq without redis` (14, pos 5.29, 0 clicks) + `bullmq (pro) pricing` (14, pos 13-17.7, 0 clicks) -> **346+ impressions, only 8 clicks**, with `/guide/comparison/`, `/guide/migration/`, `/guide/bullmq-benchmark/`, and `/guide/benchmarks/` competing without clear topical boundaries.
     - `bun cron` (52, pos 8.15) + `bun.cron` (7, pos 6.71) + `bun cron job` (5, pos 9.20) + `upsertjobscheduler` (6, pos 7.00) -> **70 impressions in top 9, 0 clicks**, split across `/guide/cron/`, `/architecture/cron-scheduler/` (`239` impr), and `/api/tcp/cron/` (`65` impr).
     - `sqlite job queue` (23, pos 7.09) + `queue without redis` (20) + `bun sqlite wal mode` (6, pos 6.83) -> `/guide/databases/` does not target these queries.
   - **Internal link starvation on top-impression pages:** `/guide/introduction/` (1,072 impr) has only `2` inbound body links, `/faq/` (754 impr) has `2`, `/guide/comparison/` (1,500 impr) has `4`, `/guide/migration/` (2,187 impr) has `5`; `Footer.astro` omits `/guide/migration/`, `/guide/bullmq-benchmark/`, `/guide/databases/`, `/guide/cron/`, `/guide/sdks/`, and `/faq/`.
   - **Unverified mobile `390px` layout hygiene on updated/pillar pages:** Mobile accounts for `44%` of impressions (`7,498`), requiring an automated `390px` viewport check for horizontal overflow, table/SVG clipping, and tap-target sizing.

---

## 2. Goals, Non-Goals & Anti-Goals

### Goals
- Lift organic CTR and top-3/top-5 conversion across the exact non-branded query clusters GSC already surfaces in positions `1-20`.
- Eliminate **100%** of rendered `<title>` (`> 65` chars) and `<meta name="description">` (`> 160` chars or `< 70` chars) violations across all indexable pages, and lock that invariant into automated tests + `validate-discovery.ts`.
- Create one authoritative, technically grounded pillar guide for Bun background processes/jobs (`/guide/bun-background-jobs/`) and enrich existing pillar pages (`/guide/comparison/`, `/guide/migration/`, `/guide/databases/`, `/guide/cron/`, `/guide/worker/`, `/guide/worker/errors/`, `/guide/introduction/`, `/faq/`, `/guide/use-cases/`, `/guide/benchmarks/`, `/guide/bullmq-benchmark/`, `/guide/sdks/`, `/guide/server/`, `/guide/quickstart/`, `/blog/`) with clear search-intent H1s, de-cannibalized scope, and contextual cross-links.
- Enrich homepage Schema.org `@graph` metadata (`WebSite.alternateName`, `SoftwareApplication.featureList` and `screenshot`) while keeping all structured data strictly truthful.
- Audit and fix any real mobile (`390x844`) horizontal overflow, diagram/table clipping, or touch-target issues across top landing pages.

### Non-Goals
- No edits to runtime source (`src/`), SDKs (`sdk/`), CLI, or npm packaging.
- No speculative blog campaign (`vs Celery`, `vs Sidekiq`, `vs Temporal`, etc.) unbacked by GSC data.
- No URL renames or breaking changes to existing canonical paths or redirects in `docs/vercel.json`.
- No fake ratings (`AggregateRating`), hidden SEO text, or keyword-stuffed prose.

### Anti-Goals (Failure Conditions)
- Degrading visual polish, editorial credibility, or `docs` build speed.
- Breaking any existing docs contract test (`test/docs-*.test.ts`, `validate:discovery`, `check:docs-data`, `generate-release-posts.ts --check`, `llms.txt` / `llms-full.txt` / `.md` twins).
- Making unverified performance claims: every benchmark number cited MUST match `docs/src/data/benchmark-vs-bullmq.json` or verified repo benchmarks (`0def20f6` / `v2.9.26`).

---

## 3. Approaches Considered

1. **Approach 1 — Metadata & Technical Quick-Fix (~15 files):** Shorten oversized titles/descriptions, add footer links, and tweak H1s on existing pages only. *Rejected:* leaves the highest-CTR-opportunity clusters (`bun background process` / `task manager` / `pm2 bun`, `sqlite job queue`, `bullmq pro pricing`, `bullmq vs rabbitmq`) without dedicated intent-matched sections or landing pages.
2. **Approach 2 — Full GSC-Driven SEO Overhaul + Targeted Pillar Content & Automated Hygiene Gates (Selected by User):** Combines complete metadata hygiene across all 38+ truncated pages, search-intent H1/title/description & FAQ upgrades on the top 15 GSC pages, one new pillar guide (`/guide/bun-background-jobs/`), targeted sections on `/guide/comparison/` (BullMQ Pro Pricing vs MIT + RabbitMQ comparison) and `/guide/databases/` (SQLite Job Queue Without Redis), internal linking & footer hub upgrades, Schema.org polish, real `390px` mobile viewport verification, and automated CI regression guards.
3. **Approach 3 — Aggressive Editorial Blog Campaign (6-10 new comparison articles):** Broad competitor articles without GSC demand proof. *Rejected:* dilutes maintenance and editorial quality before converting traffic Google already sends.

---

## 4. Technical Design

### 4.1 Automated Metadata Hygiene & Technical SEO (`Head.astro`, `validate-discovery.ts`, `test/docs-seo.test.ts`)

1. **Fix all oversized rendered `<title>` (`> 65` chars) and `<meta name="description">` (`> 160` chars) across all indexable pages:**
   - Every indexable content page (`!isNonIndexableContentEntry(id, body)`) MUST render:
     - `<title>` length `<= 65` characters (including Starlight's ` | bunqueue` suffix when the frontmatter title does not already contain `bunqueue`, targeting `<= 60` chars on edited pages).
     - `<meta name="description">` length between `70` and `160` characters (targeting `135-155` chars on top landing pages).
   - Special care for milestone release posts (`blog/bunqueue-v2-9-19.md` through `v2.9.26.md` and `blog/cutting-memory-footprint-60-percent.mdx`):
     - Check whether `docs/scripts/generate-release-posts.ts` generates or validates any of `v2.9.19..v2.9.26` (`--check` MUST remain green!). For hand-written milestone posts (which omit `GENERATED_RELEASE_MARKER`), tighten frontmatter `title`/`description` directly; if any indexable generated post exceeds `160` chars, cap the generator's excerpt cleanly and regenerate so `generate-release-posts.ts --check` passes with `0` diffs.
2. **Schema.org & Head polish (`docs/src/components/Head.astro`):**
   - Add `alternateName: ['bunQ', 'bunqueue.dev']` to `WebSite` in the homepage `@graph`.
   - Add truthful `screenshot: '${SITE}/og/index.png'` and concise `featureList` array (SQLite WAL persistence, PostgreSQL 17-19 multi-broker HA, BullMQ-compatible API, Cron & Job Schedulers, Dead Letter Queue, Durable Saga Workflows, 79-tool MCP Server, 4 Official SDKs) to `SoftwareApplication`.
   - Ensure `publisherOrg.logo` remains a valid `ImageObject`, guarantee `BlogPosting` always emits valid `datePublished`/`dateModified` (sourced from frontmatter `article:published_time` + git lastmod), and on `TechArticle` preserve `docs/src/lib/gitLastmod.ts`'s strict no-fake-dates contract (validate ISO date format whenever git history supplies `datePublished`/`dateModified`, without injecting build-time `new Date()` fallbacks on uncommitted files or shallow clones). *(Builder-check call: Option A.)*
   - Note: all 8 hand-written milestone posts (`v2.9.19..v2.9.26`) omit `GENERATED_RELEASE_MARKER` and all 255 auto-generated patch posts are already `noindex`, so tightening milestone frontmatter descriptions directly keeps `docs/scripts/generate-release-posts.ts --check` green without modifying the generator.
3. **Automated SEO regression gates:**
   - Extend `docs/scripts/validate-discovery.ts` (extracting helper `docs/scripts/validate-discovery-seo.ts` to keep every script `<= 300` lines, and adding the corresponding `COPY` line in `Dockerfile.test` + updating any discovery script path checks such as `test/repro-docs-discovery-links.test.ts`) to verify on every indexable built HTML page:
     - Rendered `<title>` is present, unique across all indexable pages, and `<= 65` chars.
     - Rendered `<meta name="description">` is present, unique across all indexable pages, and `70 <= len <= 160` chars.
     - Exactly `1` visible `<h1>` per indexable page (`0` duplicates, `0` missing).
     - Every indexable blog post (`/blog/<slug>/`) emits exactly one `<meta property="og:type" content="article">` and valid `BlogPosting` `datePublished`.
     - Every `<script type="application/ld+json">` block parses cleanly as valid JSON.
   - Add unit tests in `test/docs-seo-hygiene.test.ts` (keeping `test/docs-seo.test.ts` `<= 300` lines) verifying these rules on source frontmatter and helper logic so regressions fail fast even before Astro builds.

### 4.2 New High-Intent Pillar Guide: `/guide/bun-background-jobs/`

- **File:** `docs/src/content/docs/guide/bun-background-jobs.mdx`
- **Target GSC queries:** `bun background process` (83 impr, pos 3.64), `what is bun background process` (12, pos 5.58), `bun task manager` (30, pos 5.60), `bun process task manager` (12, pos 7.75), `bun job` / `bun jobs` (39, pos 4.6-4.9), `pm2 bun` (6, pos 8.17), `bun worker(s)` (60, pos 8.1-9.1).
- **Title (`<= 58c`):** `Bun Background Processes & Job Queues Without Redis` (or `Bun Background Jobs & Process Queue Without Redis` — `49c` + ` | bunqueue` = `60c`).
- **H1:** `Run background processes and job queues in Bun.`
- **Content structure (strictly technical, real runnable Bun TypeScript, zero fluff):**
  1. `<TldrCard>` answering directly: what a background process / job worker is in Bun and when to move off `setInterval`, detached `Bun.spawn`, or PM2 scripts into a persistent queue.
  2. `<DocIsoDiagram id="guide/bun-background-jobs" />` (2.5D `.k8s-iso` diagram registered in `docs/src/data/isoDiagrams/getStarted.ts` — keeping `coreGuides.ts`, already 287 lines, under the 300-line cap — so `check:docs-data` and `DocIsoDiagramMarkup` stay clean and click-to-zoom works automatically).
  3. **Comparison table: `setInterval` vs `Bun.spawn` / PM2 vs `bunqueue` Embedded vs `bunqueue` Server** (crash persistence, retries, backoff, concurrency caps, stall recovery, scheduling, multi-process isolation).
  4. **Pattern 1: In-process background jobs in Bun (`embedded: true` + SQLite WAL)** — single process, zero external daemon.
  5. **Pattern 2: Dedicated worker process / PM2 replacement (`bunqueue start` + Worker process)** — clean process isolation + `bunqueue top` monitoring + graceful `SIGTERM` shutdown.
  6. **Pattern 3: Scheduled background tasks (`upsertJobScheduler`) & CPU-heavy offloading** — linking directly to `/guide/cron/`, `/guide/cpu-intensive-workers/`, `/guide/worker/`, `/guide/worker/errors/`, `/guide/databases/`.
  7. **FAQ section** answering 3-4 direct search questions (e.g., *"Can Bun run background processes without Redis or PM2?"*).
- **Integration points (all required so `validate:discovery` & `check:docs-data` pass):**
  - `docs/astro.config.mjs` sidebar (`Core Guides` or `Get Started` right after `Quick Start` / `Core Concepts`).
  - `docs/src/lib/sitemap.ts` priority `0.9` (`weekly`).
  - `docs/public/llms.txt` under `Get Started` / `Core Guides`.
  - `docs/src/data/isoDiagrams/getStarted.ts` + `index.ts` for `<DocIsoDiagram id="guide/bun-background-jobs" />`.
  - Dynamic `/og/guide/bun-background-jobs.png` and `/guide/bun-background-jobs.md` are auto-generated by existing Astro dynamic routes.

### 4.3 Search-Intent H1, Title, Description & De-Cannibalization Across Top 15 GSC Pages

Each high-impression page gets a distinct topical owner so pages stop competing with each other:

| Page | Primary GSC Cluster Owned | Concrete Upgrade |
| --- | --- | --- |
| `/` (`index.mdx` + `HomeHero.astro`) | `bunqueue`, `bun queue`, `open source queue`, `queue without redis` | Keep crisp hero visual design; verify `<title>` (`<= 60c`) & `<meta description>` (`<= 155c`) lead with `Bun Job Queue & Durable Workflows Without Redis`; ensure homepage links cleanly to `/guide/bun-background-jobs/`, `/guide/comparison/`, `/guide/migration/`, `/guide/databases/`. |
| `/guide/comparison/` | `bullmq alternative`, `bullmq alternatives`, `bullmq vs`, `bullmq bun`, `bullmq pro pricing`, `bullmq vs rabbitmq` | Title: `BullMQ Alternative Without Redis: bunqueue vs BullMQ` (`52c`, no duplicate brand); H1: `bunqueue vs BullMQ: open-source BullMQ alternative.`; add **BullMQ Pro Pricing & Licensing vs MIT bunqueue** table using accurate license-based framing (*"Commercial license (BullMQ Pro)"* vs *"Free (MIT)"* — no hardcoded external USD figures that go stale) comparing actual BullMQ Pro-gated features (Job Groups, native processor batches, group flows, Pro telemetry/NestJS) alongside MIT-included basic `FlowProducer` (kept consistent with existing row 77) and bunqueue's built-in Durable Saga Workflows, `bunqueue top`, Web Dashboard, and 79-tool MCP server + concise **When to choose bunqueue vs BullMQ vs RabbitMQ** table (`bullmq vs rabbitmq` + `bun rabbitmq`). *(Builder-check call: license-only framing, no false `flows` claim.)* |
| `/guide/migration/` | `replace bullmq`, `bullmq without redis`, `migrate from bullmq` | Title: `Replace BullMQ Without Redis: Migrate in 5 Minutes` (`50c` + ` | bunqueue` = `61c`); H1: `Replace BullMQ without Redis: migrate to bunqueue.`; add explicit **"Migrating from BullMQ Pro"** and **"Switching from Redis to SQLite WAL or PostgreSQL"** subsections; link `/guide/comparison/` for benchmarks/trade-offs. |
| `/guide/databases/` | `sqlite job queue`, `bullmq sqlite`, `queue without redis`, `bun sqlite wal mode` | Title: `SQLite Job Queue & PostgreSQL 17-19 Storage` (`43c` + ` | bunqueue` = `54c`); H1: `SQLite job queue without Redis — or PostgreSQL HA.`; add clear **SQLite WAL Mode in Bun** explanation (`journal_mode = WAL`, single-file durability, write buffering) and explicit link from `/guide/migration/` & `/guide/comparison/`. |
| `/guide/cron/` | `bun cron`, `bun.cron`, `bun cron job`, `upsertjobscheduler` | Title: `Bun Cron Jobs & Job Schedulers (upsertJobScheduler)` (`51c` + ` | bunqueue` = `62c`); H1: `Bun cron jobs & durable job schedulers.`; shorten description (`<= 155c`); add cross-link callout distinguishing this guide from `/architecture/cron-scheduler/` internals. |
| `/architecture/cron-scheduler/` | Internal cron architecture (`239` impr) | Clarify intro & top callout pointing practitioners looking for Bun cron usage straight to `/guide/cron/`; tighten title (`<= 54c`) and description (`<= 155c`). |
| `/guide/worker/` | `bun worker`, `bun workers`, `job processor` | Title: `Bun Worker API: Process Background Jobs at Scale` (`48c` + ` | bunqueue` = `59c`); H1: `Bun Worker API: process background jobs.`; link cleanly to `/guide/bun-background-jobs/` and `/guide/worker/errors/`. |
| `/guide/worker/errors/` | Worker retries, backoff, error handling (`555` impr) | Tighten description (`<= 155c`), sharpen H1 (`Worker retries, backoff & error handling.`), link to `/guide/dlq/` and `/guide/worker/`. |
| `/guide/introduction/` | Core concepts & overview (`1,072` impr) | Tighten description (`<= 155c`), sharpen H1 (`How bunqueue works: embedded, SQLite & PostgreSQL.`), add clear quick-routing links to `/guide/bun-background-jobs/`, `/guide/comparison/`, `/guide/migration/`, `/guide/databases/`. |
| `/faq/` | `bunqueue faq`, long-tail Q&A (`754` impr) | Add 4 high-intent Q&As directly matching GSC queries (*"Can bunqueue replace BullMQ without Redis?"*, *"How does bunqueue compare to BullMQ Pro pricing?"*, *"How do I run background processes in Bun without PM2?"*, *"How does the SQLite WAL job queue work?"*) — auto-indexed into `FAQPage` JSON-LD by `Head.astro`. |
| `/guide/use-cases/` | Background job patterns (`128` impr, pos 6.89) | Title: `Bun Background Job Use Cases & Production Patterns` (`50c` + ` | bunqueue` = `61c`); H1: `Production background job patterns for Bun.`; shorten description (`<= 155c`). |
| `/guide/benchmarks/` & `/guide/bullmq-benchmark/` | `bunqueue benchmarks`, `bullmq benchmark` (`632` + `148` + `475` redirected impr) | Clear separation: `/guide/benchmarks/` owns internal core/SQLite/PG/Workflow benchmarks (title `<= 54c`, desc `<= 155c`), while `/guide/bullmq-benchmark/` owns the dedicated BullMQ vs bunqueue benchmark report, with prominent cross-links between both and `/guide/comparison/`. |
| `/guide/sdks/`, `/guide/server/`, `/guide/quickstart/`, `/blog/` | Polyglot SDKs (`678` impr), Server (`511`), Quickstart (`340`), Blog (`794`) | Sharpen descriptions (`<= 155c`) with concrete value propositions (4 languages, zero Redis, 60-second setup) and cross-links to top pillar pages. |

### 4.4 Internal Linking Hub & Footer Upgrade

- **`docs/src/components/Footer.astro`:** Add direct footer links to the highest-impression pillar pages currently missing from the global footer:
  - Product column: add `Migrate from BullMQ` (`/guide/migration/`), `vs BullMQ Benchmarks` (`/guide/bullmq-benchmark/`), `SQLite & PostgreSQL` (`/guide/databases/`).
  - Docs column: add `Background Jobs in Bun` (`/guide/bun-background-jobs/`), `Cron & Schedulers` (`/guide/cron/`), `Client SDKs` (`/guide/sdks/`), `FAQ` (`/faq/`).
- **Contextual "Related guides" footer strips** on the top pillar pages connecting the BullMQ cluster (`comparison` <-> `migration` <-> `bullmq-benchmark` <-> `databases`), the Bun Background/Worker cluster (`bun-background-jobs` <-> `worker` <-> `worker/errors` <-> `cron` <-> `use-cases`), and the Entry cluster (`introduction` <-> `quickstart` <-> `faq` <-> `sdks`).

### 4.5 Mobile-First (`390px`) Viewport & CWV Verification

- *(Builder-check call: Option A — one-time local headless browser verification pass on the host against built `docs/dist/`, with CSS fixes committed and zero new dependencies or `.github/workflows/ci.yml` browser runner added.)*
- Build `docs/` (`bun run --cwd docs build`), serve `docs/dist/` locally on an ephemeral port, and run a real headless Chrome inspection at **`390x844` (Mobile)** and **`1440x900` (Desktop)** across the top 10 landing pages (`/`, `/guide/bun-background-jobs/`, `/guide/comparison/`, `/guide/migration/`, `/guide/databases/`, `/guide/cron/`, `/guide/worker/`, `/guide/benchmarks/`, `/guide/bullmq-benchmark/`, `/faq/`):
  - Assert `document.documentElement.scrollWidth <= window.innerWidth` (zero horizontal overflow).
  - Verify code blocks, tables (`docs-tables.css` card layout), `.k8s-iso` diagrams, and hero CTAs never clip or overlap on `390px`.
  - Check touch targets (`>= 40px` / comfortable spacing) in mobile nav, hero buttons, tabs, and footer links, and fix any real CSS defects found under `docs/src/styles/`.

---

## 5. Constraints & Verification Plan

- **Code hygiene:** All new/modified TypeScript files `<= 300` lines; typecheck strictly with `bun run typecheck` (`bun check`), format with `bun run format:check` (`bun fmt`); `0` `src/` or `sdk/` modifications; `0` new dependencies; `0` em/en dashes added to `docs/src/content/docs/changelog.md`.
- **Documentation & state:** Update `docs/features/documentation-tooling.md` and `docs/src/content/docs/changelog.md` `[Unreleased]`; close `package-dist-bundling-and-dts-pruning` (`done`, commit `f78c82cb`, CI run `48099000051`) and track `docs-seo-gsc-ctr-and-mobile-overhaul` in `feature_list.json` & `progress.md`.
- **Required validation gates:**
  1. `bun run --cwd docs build` (`0` warnings, `validate:discovery` OK with new title/description/H1/JSON-LD hygiene guards).
  2. `bun run check:docs-data` and `bun docs/scripts/generate-release-posts.ts --check`.
  3. `BUNQUEUE_EMBEDDED=1 bun test test/docs-*.test.ts` (including new SEO hygiene tests).
  4. Real `390x844` mobile & `1440x900` desktop headless browser audit (zero horizontal overflow / clipping).
  5. `bun run typecheck`, `bun run format:check`, `./init.sh`.
  6. `bun run test:sandbox` on frozen staged tree (mandatory before commit).
  7. Pre-Commit Skeptic `PASS` -> authorized commit -> Pre-Push Skeptic `PASS` -> push & watch CI green.

---

## 6. Left to the Builder

- Exact wording of shortened `<meta name="description">` and `<title>` strings on the remaining ~25 secondary pages (must preserve technical accuracy, stay unique, and pass `70 <= desc <= 160` and `title <= 65`).
- Exact SVG layout details for `<DocIsoDiagram id="guide/bun-background-jobs" />` following the existing `docs/src/data/isoDiagrams/` schema.
- Exact CSS selectors for any `390px` mobile overflow/spacing fixes uncovered during the live headless browser audit.
