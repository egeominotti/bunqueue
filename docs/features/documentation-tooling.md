# Documentation Tooling

The public documentation site is an Astro/Starlight project under
`docs/src/content/docs/`. Repository scripts keep generated API metadata, social images,
discovery artifacts, and executable documentation claims reproducible.

## Framework versions and upgrade constraints

`docs/package.json` pins the site to Astro 7.3 (Vite 8 with Rolldown), Starlight 0.42,
`@astrojs/react` 7, `@astrojs/sitemap` 3.7, `@astrojs/markdown-remark` 7.3, and `sharp`
0.35.5. These are security floors: Astro `< 7.2.8` and `sharp < 0.35.4` carry known CVEs,
Starlight 0.42 requires Astro `>= 7.2.10`, and Astro 7 requires Node.js `>= 22.12.0`.
`docs/bun.lock` must resolve a single `sharp >= 0.35.4`.

- **Markdown processor:** `docs/astro.config.mjs` keeps
  `markdown.processor: unified({ gfm: true })` from `@astrojs/markdown-remark` (instead of
  Astro 7's default Sätteri processor) so GFM tables, heading anchors, Starlight asides,
  and Expressive Code blocks remain consistent. `@astrojs/mdx` 8 inherits `gfm` from it.
- **Whitespace:** `compressHTML: true` is explicit (Astro 7's default `'jsx'` strips
  spaces between inline elements).
- **Warning-free builds:** `vite.build.rolldownOptions.onwarn` filters only Rolldown's
  dead `"use astro:head-inject"` `MODULE_LEVEL_DIRECTIVE` warning. `docs/src/content/i18n/en.json`
  is an intentional empty Starlight override preventing the missing `i18n` collection
  warning under Astro 7.
- **Starlight 0.42 constraints:** The mobile drawer toggle is `.sl-menu-button` opening
  `#starlight__sidebar` (no `<starlight-menu-button>` wrapper or `aria-expanded`; style
  open state via `:has(~ :popover-open)`). Tab IDs are page-scoped (`tab-0-0`), so never
  link directly to generated tab IDs.

After any framework upgrade, verify a warning-free `bun run build`, docs unit tests, a
link/anchor check over `docs/dist`, and dark/light desktop + mobile inspection.

## Type checking, library build, and formatting

The root repository and `sdk/typescript/` use only Bun's built-in checker and formatter
(no ESLint, Prettier, Biome, or `tsc --noEmit`):

- **Type checking (`bun run typecheck`):** runs `bun run typecheck:prepare` (rebuilding
  the SDK, `bun scripts/build-lib.ts --noCheck`, and docs deps), then
  `bun check --no-script` on root `tsconfig.json` (`src/**/*`, including `src/mcp`) and
  `bun check --no-script -p tsconfig.test.json` (entire test tree).
  `test/tsconfig-test-exclusions.test.ts` fails if any test file is excluded or compiler
  options are weakened. The TypeScript SDK checks both `tsconfig.json` and
  `tsconfig.legacy.json`; `sdk/conformance` is checked after building `sdk/typescript/dist`.
- **Library build (`bun run build:lib`):** `scripts/build-lib.ts` (`scripts/lib/pruneDts.ts`,
  `scripts/lib/syncDist.ts`) emits `.d.ts` via `tsc -p tsconfig.build.json --emitDeclarationOnly`,
  prunes internal declarations unreachable from `exports[*].types`, bundles Bun entrypoints
  with `Bun.build({ splitting: true, minify: { whitespace: true, syntax: true, identifiers: false } })`
  (hoisting standalone zero-import `dist/require-bun.js` to the top of `dist/client/index.js`
  and `dist/client/workflow/index.js`, omitting `package.json` `sideEffects`, and emitting
  standalone `dist/bun-only.js`), and atomically syncs `dist/` under an owner-verified
  lockfile (15 s stale threshold, 60 s wait) while preserving any compiled `dist/bunqueue`
  binary.
- **Formatting (`bun fmt` / `bun run format:check`):** runs `bun fmt --no-script` over
  `src`, `test`, `scripts`, `bench`, `examples`, and `sdk/conformance` at root (and
  `src tests` in `sdk/typescript/`), excluding generated `bench/vs-bullmq/results/`. Rules
  live in `[fmt]` of `bunfig.toml` (2 spaces, single quotes, semicolons, 100 columns,
  `es5` trailing commas, `as-needed` property quotes, `always` arrow parens).
- **`--no-script` invariant:** scripts, hooks, and CI always pass `--no-script` so Bun
  invokes the built-in tool instead of recursing into package scripts. `bun run check`
  runs typecheck, format check, and `check:docs-data`.

## Generated API reference & Open Graph covers

- **API reference (`bun run docs:api`):** generates `/reference/<version>/` via TypeDoc
  against `tsconfig.typedoc.json` (warnings treated as errors). Reachable public types must
  be exported or explicitly whitelisted as internal helpers in `typedoc.json`. Both current
  and historical reference trees carry `noindex, follow` and are excluded from the sitemap;
  see [Generated API Reference](../generated-api-reference.md).
- **Open Graph covers (`docs/scripts/generate-og.ts` + `docs/scripts/og-covers.ts`):**
  cover definitions live in `og-covers.ts` and rendering/SVG-to-PNG output in
  `generate-og.ts`. Run `bun generate-og.ts` from `docs/scripts/` to write PNGs to
  `docs/scripts/out/` before intentionally refreshing `docs/public/`. Both files must stay
  at or below 300 lines and pass `bun fmt --check` and `bun check`.

## LLM discovery outputs & Markdown twins

- `docs/public/llms.txt` is the curated low-token index. Same-site links must target
  canonical HTML, with the single exception of `https://bunqueue.dev/llms-full.txt`.
- `/llms-full.txt` (`docs/src/pages/llms-full.txt.ts`) and per-page Markdown twins
  (`/<slug>.md`, `docs/src/pages/[...slug].md.ts`) inline tracked `?raw` imports,
  `<FirstJobCode>`, and shared server commands via `docs/src/lib/rawSourceLoader.ts`,
  `docs/src/lib/llms-full.ts`, and `docs/src/lib/agent-markdown-jsx.ts`. Builds fail if an
  import cannot be read or if raw JSX / `.map(...)` expressions leak into `.md` outputs
  (`test/docs-llms-full.test.ts`).
- Pages follow the `ORDER` array in `docs/src/pages/llms-full.txt.ts` (remaining non-blog
  pages append alphabetically; `404` and `changelog` are excluded).
- Additional discovery endpoints generated and validated on build: `/skill.md`,
  `/skill/<name>.md`, `/openapi.json`, `/.well-known/mcp/server-card.json`,
  `/.well-known/agent-skills/index.json`, and `docs/public/robots.txt`.

## Shared snippets, site architecture & UI invariants

| Surface | Source of truth | Key contracts & tests |
| --- | --- | --- |
| First-job snippets | `docs/src/data/firstJob.ts`, `FirstJobCode.astro` | Shared across homepage, `/guide/quickstart/`, `README.md`, and `sdk/typescript/README.md`. `test/docs-homepage-snippets.test.ts` compiles TS snippets and checks README parity. Go examples access job data via `any(job.Data()).(map[string]any)` for v0.1.0/v0.2.0 compatibility. |
| Standalone installers | `docs/public/install.sh` (POSIX `sh`), `docs/public/install.ps1` | Enforces TLS 1.2, fail-closed `SHA256SUMS` verification, traversal guards, `--version` smoke check, atomic swap with rollback, optional Sigstore `--verify-attestation`, and hardened Linux `--systemd`. Served as `text/plain` with `nosniff` (`docs/vercel.json`); verified by `test/installer-scripts.test.ts`. |
| Homepage & navigation | `docs/src/components/home/Home*.astro`, `docs/src/lib/siteNav.ts`, `docs/src/lib/homeInteractions.ts`, `docs/astro.config.mjs` | Mission Control layout (`.bq-home`), shared primary nav (`siteNav.ts`), WAI-ARIA keyboard tablists, and interactive Quickstart/Benchmark/Kubernetes/Top TUI sections. |
| Unified 2D & 2.5D diagrams | `docs/src/components/diagrams/` (`TldrCard`, `DecisionGrid`, `DiagramFrame`, `ArchDiagram`, `FlowDiagram`, `StateDiagram`, `SequenceDiagram`, `MetricBars`, `Bench*`, `K8sIsoDiagram`, `OpsIsoDiagram`, `DocIsoDiagram`) | All diagram/widget roots are `.not-content` and use `--docs-*` / `--docs-state-*` tokens in dark and light themes down to `390px`. Every MDX diagram component is registered in `agent-markdown-jsx.ts` so `.md` twins emit plain Markdown. `Bench*` components read `docs/src/data/benchmark-vs-bullmq.json`. |
| MCP & Dashboard diagrams | `McpArchitecture.astro`, `HttpHandlerFlow.astro`, `DashboardArchitecture.astro` | Must stay synced with `src/mcp/toolPolicy.ts` (**79 primary MCP tools**, 3 prompts, 5 resources — checked by `test/docs-mcp-tool-count.test.ts`), `src/mcp/httpHandler.ts`, and dashboard defaults. |
| Interactive tools & Academy | `docs/src/components/examples/`, `docs/src/components/simulator/`, `docs/src/components/k8s-simulator/`, `docs/src/data/academy.ts`, `VideoPlayer.astro` | Progressive-enhancement/React islands using `@container` layouts and reduced-motion rules (`test/docs-examples-page.test.ts`). `VideoPlayer.astro` click-loads `youtube-nocookie.com` iframes only on play; unreleased episodes omit `videoId`. |
| Reading, tables & changelog | `docs/src/styles/docs-theme.css`, `docs-reading.css`, `docs-tables.css`, `docs/src/lib/rehypeTableLabels.ts`, `ChangelogPage.astro`, `DocsContext.astro`, `docs/ec.config.mjs` | Every `.sl-markdown-content` rule in `docs-theme.css` / `docs-reading.css` MUST exclude `.not-content` (`test/docs-theme-not-content.test.ts`). Tables remain native `<table>` inside horizontally scrollable `.docs-table-scroll` wrappers. Code themes live in `docs/ec.config.mjs`. `/changelog/` renders SSG timeline from `changelog.md`. |

Before deleting any CSS rule in `docs/src/styles/` as unused, check `docs/src`,
`docs/public`, `docs/scripts`, `docs/astro.config.mjs`, runtime class builders, and
Starlight/Expressive Code/Pagefind generated classes (`sl-*`, `ec-*`, `pagefind-ui__*`).

## Editorial and click-to-zoom 2.5D isometric diagram standard

Every public guide, benchmark report, release post, and changelog entry under
`docs/src/content/docs/` must follow:

- **Plain engineering prose (`bun-v1.4.3` structure, zero AI slop, zero em/en dashes):**
  release posts (`docs/src/content/docs/blog/bunqueue-vX-Y-Z.md`) and dated changelog
  entries (`docs/src/content/docs/changelog.md`) follow `https://bun.com/blog/bun-v1.4.3`
  (`To install`/`To upgrade`, short 1-2 sentence paragraphs with runnable code,
  subsystem-grouped `Bugfixes` with `- Fixed:` bullets, `Before you upgrade`, contributor
  thanks). Lead with exact measured figures; never invent numbers; avoid marketing clichés
  and em/en dashes (`—`/`–`).
- **Accessible 2.5D isometric diagrams (`.bqd.not-content.k8s-iso`):** use `k8s-iso.css`
  tokens inside `viewBox="0 0 760 ..."` with readable labels (`>= 9.5px` mono/body,
  `>= 10.5px` headers, zero text overlap), `<title>` + `aria-labelledby` +
  `<figcaption class="k8s-iso-caption">`, `prefers-reduced-motion: reduce` support, and
  zero blank lines inside raw HTML `<figure>` blocks.
- **Site-wide vector zoom (`docs/public/bq-diagram-zoom.js`):** deferred script enhancing
  every `figure.k8s-iso` containing `svg.k8s-iso-svg` with an `Expand` button and
  click/keyboard lightbox (`<dialog class="bq-iso-modal">`, prefixed SVG IDs, 75-300%
  zoom, pan, `Esc`, focus restore, zero overhead on non-diagram pages).

## Search indexing, canonical URLs, and hosting policy

- **`docs/src/lib/reference-seo.ts`:** post-processes current TypeDoc HTML in `docs/dist/`
  with self canonicals, unique titles/descriptions, `/og-image.png` social tags, and
  `noindex, follow` (without mutating tracked source files).
- **`docs/src/lib/sitemap.ts`:** emits canonical indexable routes with Git `lastmod`
  dates, omitting `404`, redirects, generated patch release posts
  (`GENERATED_RELEASE_MARKER`), TypeDoc trees, `.md` twins, and text endpoints.
- **`docs/src/components/Head.astro`:** emits a single `robots` meta tag, canonical,
  Open Graph, explicit Twitter tags, `<link rel="alternate" type="text/markdown">` +
  `describedby` (`/llms.txt`), per-page `/og/<id>.png` fallbacks, Latin font preloads,
  and JSON-LD (`@graph` on homepage, `BlogPosting`, `TechArticle`, `BreadcrumbList`,
  `CollectionPage`/`ItemList` on changelog; suppressed on `404`).
- **`docs/src/routeData.ts`:** strips duplicate ` | bunqueue` suffix when the title
  already contains `"bunqueue"` so rendered `<title>` stays `<= 65` chars.
- **`docs/vercel.json`:** enforces `trailingSlash: true` (308 on missing slash except file
  extensions), `Accept: text/markdown` content negotiation rewrites (excluding
  `/reference/`, `/404/`, and static assets), permanent redirects for retired routes,
  HTML-only `Link: </llms.txt>; rel="describedby"` + `Vary: Accept`, `X-Robots-Tag: noindex`
  on raw `.md` and `/llms-full.txt`, and immutable caching for `/_astro/`.
- **`docs/src/lib/dist404.ts`:** copies `dist/404/index.html` to `dist/404.html` for
  Vercel static hosting.
- **On-demand diagram CSS:** `docs-diagrams.css` and `k8s-iso.css` load only on pages that
  render diagrams (via diagram components, or injected once by `Head.astro` for
  `guide/workflow/agent-sdks` and raw `<figure ... k8s-iso>` posts).

## Release checks and packaging

- `bun run check:docs-data`: validates generated docs metadata and resolves local module
  imports (stripping Vite `?raw` query suffixes).
- `bun run docs:api`: rebuilds the current minor's TypeDoc reference.
- `bun run --cwd docs build`: builds the Astro site + Pagefind index and executes
  `docs/scripts/validate-discovery.ts` (`validate-discovery-artifacts.ts`,
  `validate-discovery-seo.ts`), asserting:
  - sitemap/full-text URL parity and zero stale `llms.txt` links;
  - zero raw JSX leaks and complete `?raw` inlining in `llms-full.txt` and `.md` twins;
  - valid discovery artifacts (`skill.md`, `openapi.json`, `.well-known/*`, `robots.txt`);
  - rendered HTML SEO hygiene on every indexable page: unique `<title>` (`<= 65` chars),
    unique description (`70..160` chars), exactly one `<h1>`, valid JSON-LD dates, and
    `og:type="article"` on indexable blog posts (`test/docs-seo.test.ts`,
    `test/docs-seo-hygiene.test.ts`).
- `Dockerfile.test`: copies the discovery/full-text libs, `sdk/typescript` sources/README,
  installer scripts, and the executable PostgreSQL multi-broker example into the unit
  validation image; root and `docs/bun.lock` are frozen dependency inputs.
- `scripts/generate-package-manifests.ts`: deterministically generates Homebrew
  (`homebrew/bunqueue.rb`), Scoop (`scoop/bunqueue.json`), and Winget v1.9.0
  (`winget/egeominotti.bunqueue*.yaml`) from release `SHA256SUMS`, failing closed on
  missing archives, duplicate entries, or invalid semver (`test/package-manifests.test.ts`).
  CI attaches Homebrew/Scoop files to GitHub Releases and syncs `egeominotti/homebrew-tap`
  when `HOMEBREW_TAP_TOKEN` is configured.
- Executable guide contracts are tracked in
  [Documented Feature Verification](./documented-feature-verification.md).
