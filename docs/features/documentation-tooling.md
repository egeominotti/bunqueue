# Documentation Tooling

The public documentation site is an Astro/Starlight project under
`docs/src/content/docs/`. Repository scripts keep generated API metadata,
social images, and executable documentation claims reproducible.

## Framework versions and upgrade constraints

`docs/package.json` pins the site to Astro 7.3 (Vite 8 with Rolldown and the
Rust compiler), Starlight 0.42, `@astrojs/react` 7, `@astrojs/sitemap` 3.7,
`@astrojs/markdown-remark` 7.3 and `sharp` 0.35.5. These are security floors,
not just current releases: Astro below 7.2.8 and `sharp` below 0.35.4 carry
known advisories (AVIF image-optimization RCE, base-path authorization bypass
and XSS in Astro; libvips and libheif CVEs in `sharp`), and Starlight 0.42
requires Astro 7.2.10 or later. Astro 7 needs Node.js 22.12.0 or later, the
same floor as Astro 6, so the Vercel project and the CI docs job are
unchanged. `docs/bun.lock` must resolve a single `sharp` at or above 0.35.4.
The build currently feeds no raster image through Astro's image service (the
logo is SVG and screenshots are served from `public/`), but `sharp` remains
Astro's optional image backend and is kept patched.

- **Markdown pipeline.** Astro 7 defaults to the Sätteri processor. The site
  keeps `markdown.processor: unified({ gfm: true })` from the explicitly
  declared `@astrojs/markdown-remark`, so heading anchors, Starlight asides and
  Expressive Code blocks render exactly as before. `@astrojs/mdx` 8 (bundled by
  Starlight) inherits `gfm` from that processor, which is why the deprecated
  top-level `markdown.gfm` flag is gone. Without `gfm: true`, every GFM table
  renders as literal `|---|` text. Moving to Sätteri is a separate change that
  must be checked against every anchor and aside.
- **Whitespace.** `compressHTML: true` is explicit. Astro 7 otherwise defaults
  to `'jsx'`, which strips spaces between inline elements.
- **Build log.** A clean build prints no warnings. `vite.build.rolldownOptions.onwarn`
  drops only Rolldown's `MODULE_LEVEL_DIRECTIVE` warning for the dead
  `"use astro:head-inject"` directive that Astro 7.3 still adds to every MDX
  `?astroPropagatedAssets` module. Remove the filter once Astro stops emitting
  that directive. `docs/src/content/i18n/en.json` is an intentionally empty
  Starlight UI-string override. Starlight always queries an `i18n`
  collection. Under Astro 7 a missing collection logs "collection i18n does
  not exist or is empty" on every build, because Starlight's `console.warn`
  silencing no longer reaches Astro's logger.
- **Mobile menu.** Starlight 0.42 renders the drawer toggle as a bare
  `.sl-menu-button` that opens the `#starlight__sidebar` popover. The
  `<starlight-menu-button>` wrapper, its `aria-expanded` attribute and the
  `data-mobile-menu-expanded` body attribute no longer exist. Style the open
  state with `.sl-menu-button:has(~ :popover-open)`. `docs/src/styles/custom.css`
  pins `--sl-menu-button-size: 2.5rem` (40px) with centered flex layout below
  `50rem`, `min-width`/`min-height: 40px` on `.sl-menu-button` and
  `.header a.site-title`, and `margin-inline-end: 3.25rem` on
  `:root[data-has-sidebar] .header-cta-mobile` so the compact CTA stays clear of
  the toggle. While the drawer is open, Starlight marks `.main-frame` as `inert`.
- **Sidebar width.** Starlight 0.39+ sets `scrollbar-gutter: stable` on the
  sidebar pane. With the site's classic 8px `::-webkit-scrollbar`, Chromium
  would reserve that width permanently and wrap longer labels, so
  `docs-navigation.css` resets the pane to `scrollbar-gutter: auto`.
- **Tabs.** Starlight 0.41.8 made tab ids page-scoped (`tab-0-0`, not a global
  `tab-N`). Do not link to generated tab ids.

After any framework upgrade, require a warning-free `bun run build`, the docs
unit tests, a link and anchor check over `docs/dist`, and before/after
screenshots of the homepage, a guide, the changelog and the mobile drawer in
both themes.

## Open Graph image generator

`docs/scripts/generate-og.ts` owns SVG rendering, font loading, lane artwork,
and PNG output. Static page copy and image metadata live separately in
`docs/scripts/og-covers.ts`; adding or changing a cover does not expand the
rendering pipeline or require an unsafe payload cast.

Run the generator from `docs/scripts/` so its relative font and output paths
resolve as documented:

```bash
bun generate-og.ts
```

It writes generated PNGs below `docs/scripts/out/`. Generated output is copied
to `docs/public/` only when the corresponding public asset is intentionally
being refreshed. Both source modules must remain below the repository's
300-line limit and pass `bun fmt --check` and `bun check`.

## Type checking and formatting

The root project and the TypeScript SDK use only Bun's built-in tools; there is
no separate linter.

- **Type checking**: `bun run typecheck` runs `bun check --no-script` on the
  root `tsconfig.json` (all of `src`, including `src/mcp`), then the test tree
  with `bun check --no-script -p tsconfig.test.json` (about 2,000 files with
  their imports; `bun run typecheck` first runs `bun run typecheck:prepare`,
  which rebuilds the SDK, the package (`bun scripts/build-lib.ts --noCheck`,
  so `tsc --emitDeclarationOnly --noCheck` emits declarations without
  type-checking) and the docs dependencies those files import, so no run
  reads a stale build). No test file
  is excluded, and
  `test/tsconfig-test-exclusions.test.ts` fails if one is, or if the project
  weakens the compiler options it inherits (for example `noCheck`).
  `sdk/conformance` imports the built SDK (`sdk/typescript/dist`, gitignored),
  so the SDK workflow type-checks it after building the SDK. The checker
  follows TypeScript 7, so it can report
  errors `tsc` 5.9 accepts (for example the `Uint8Array<ArrayBuffer>` cast in
  `src/infrastructure/cloud/wsSender.ts`); `build:lib` still compiles
  declarations with full `tsc` type-checking, so both must stay clean.
  The SDK checks both `tsconfig.json` and `tsconfig.legacy.json` with
  `bun check --no-script -p <project>`. `bun check` never writes files, so
  `build:lib` (`scripts/build-lib.ts` + `scripts/lib/pruneDts.ts` +
  `scripts/lib/syncDist.ts`) emits
  `.d.ts` declarations with `tsc -p tsconfig.build.json --emitDeclarationOnly`,
  prunes internal `.d.ts` files unreachable from the public `exports[*].types`
  entrypoints via `ts.preProcessFile()`, code-splits the Bun entrypoints with
  `Bun.build({ splitting: true, minify: { whitespace: true, syntax: true, identifiers: false } })`
  (deriving external packages from `package.json` `dependencies` +
  `peerDependencies` plus `zod`, emitting `dist/require-bun.js` as a standalone
  zero-import module hoisted to the first static import of `dist/client/index.js`
  and `dist/client/workflow/index.js` so `#93` ESM evaluation hits the guard
  before any top-level `Bun.*` read, omitting `package.json` `sideEffects` so
  neither `Bun.build` nor downstream bundlers strip the guard or prototype
  initializers, and building `dist/bun-only.js` standalone for Node), and syncs
  the staged tree into `dist/` atomically under an owner-verified stale-evicting
  lockfile (`15 s` stale threshold, `60 s` wait timeout) while preserving any
  compiled `dist/bunqueue` binary; the `typescript` package stays for that, for
  typedoc and for the compiler-API tests.
- **Formatting**: `bun fmt`, `bun run fmt`, `bun run format` and
  `bun run format:check` run
  `bun fmt --no-script` (with `--check` for the latter) over `src`, `test`,
  `scripts`, `bench`, `examples` and `sdk/conformance` at the root and over
  `src tests` in the SDK. Generated benchmark reports
  (`bench/vs-bullmq/results/`) are excluded so they stay byte-identical to the
  generator's output. The options live in the `[fmt]` section of
  each project's `bunfig.toml`: two spaces, single quotes, semicolons,
  100 columns, `es5` trailing commas, `as-needed` property quotes and
  `always` arrow parentheses, on top of Prettier's defaults. `bun fmt` also
  skips files ignored by `.gitignore`.

Inside scripts, hooks and CI, both commands always pass `--no-script`: without
it, `bun check` runs the package.json `check` script and `bun fmt` runs the
`fmt` script instead of the built-in tool (Bun 1.4.4 ignores a `format`
script). Each project defines `fmt` so that a bare `bun fmt` stays inside the
formatted scope; without it, `bun fmt` would rewrite the whole tree, docs and
generated files included.

Run `bun run check` at the repository root (type check, format check and the
docs-data guard). The TypeScript SDK exposes `bun run check` (format check and
type check) from `sdk/typescript/` and owns its own `bunfig.toml`, so it also
works as a standalone checkout. CI, the pre-commit hook, and both isolated
validation images invoke these same scripts.

## Generated API reference

`bun run docs:api` generates the current minor's TypeDoc tree from every public
package entry point. TypeDoc reads `tsconfig.typedoc.json`, which extends the
root `tsconfig.json` over `src/**/*` (matching production type-checking, which
already includes `src/mcp`). Private and protected implementation members stay
out of the published surface.

Generation treats warnings as errors. A type reachable from a public signature
must either be documented through a real entry point or listed as a deliberate
internal structural helper in `typedoc.json`; an unmatched entry-point pattern or
unresolved type link blocks the release. Older minor trees receive
`noindex, follow` at generation time; the current tree receives it when the site
is built, and no generated page joins the sitemap. The complete contract and
versioning rationale live in [Generated API Reference](../generated-api-reference.md).

## LLM discovery outputs

`docs/public/llms.txt` is the curated, low-token documentation index.
`/llms-full.txt` is generated from the content collection and includes every
non-blog documentation page except the 404 route, with a title, description,
canonical URL, and source body. When an MDX page renders a tracked `?raw`
import through Starlight's `Code` component, the generator replaces the MDX
variable with the actual source in a fenced block. It fails the build if the
import has no code destination or cannot be read, preventing an apparently
complete dump from silently omitting executable examples.

Pages follow the `ORDER` list in `docs/src/pages/llms-full.txt.ts`; pages it
does not name are appended alphabetically after it. A section split into
several pages lists them right after its hub: the TCP protocol overview
(`api/tcp`) is followed by its eight command pages (`api/tcp/jobs`, `queries`,
`control`, `dlq`, `cron`, `flows`, `monitoring`, `workers`). The overview keeps
the wire format, connection, negotiation, pipelining, authentication, response
format, connection lifecycle and limits, plus a command summary whose rows link
to each command's section, so a new TCP command needs a section on its family
page and a linked summary row.

`docs/public/robots.txt` advertises the curated and full-text endpoints and the
sitemap index. Astro's sitemap integration emits only canonical indexable
routes, derives per-page `lastmod` values from Git history when available, and
omits the 404, Markdown mirrors, Open Graph images, and text endpoints.

## Progressive examples and interactive explainers

`docs/src/content/docs/examples.mdx` is ordered as a learning path. It begins
with one embedded queue and worker, adds lifecycle and reliability controls,
introduces process boundaries, and ends with workflows and the PostgreSQL
multi-broker project. Existing section headings retain their anchors when the
reading order changes, so inbound links remain valid.

The page's small visual system lives under `docs/src/components/examples/`.
`ExamplesLearningPath.astro` provides direct anchor navigation, while
`JobJourney.astro` and `TopologyExplorer.astro` use guarded custom elements for
progressive enhancement; their first server-rendered state is meaningful without
JavaScript, and the load-time sync never writes to a live region. Each root is
`.not-content` and uses only the docs tokens. Layout follows the widget's own
width, not the viewport: `.ex-panel` and `.ex-learning` are named inline-size
containers and every breakpoint is an `@container` query (journey and topology
stack at 44rem, measured to need 41rem side by side; the learning path stacks at
36rem), because the content column is 504 to 818px wide on desktop windows
depending on the open sidebars. Styles live in `examples-learning.css`,
`examples-explainers.css` (shared frame, choice buttons, state chips, the failure
cue, option stacking), `examples-journey.css` and `examples-topology.css`. Each
lifecycle step carries the state `getJobState()` reports, and attempts that
throw (`attemptFails`) also show an icon-and-text "fails" cue. Options share one
grid cell (`[hidden]` = `visibility: hidden`), so switching never changes height;
the journey card's size-holding copies are `aria-hidden` and
`data-pagefind-ignore`. Native buttons, `aria-pressed`, `aria-current`,
`aria-disabled` previous/next that keep focus, live status text, visible focus,
and reduced-motion styling are part of the contract.

`explainerModels.ts` is the shared source for routes, topologies,
`describeTopology()` (the diagram's text alternative) and `detailParts()`;
`test/docs-examples-page.test.ts` covers page order, anchors, models, these
helpers, accessibility hooks, the container-query layout, and the 300-line
limit for every file in the directory. The unit validation image copies only
this explicit component subtree in addition to the documentation content
already required by the test suite.

## Homepage onboarding and standalone installers

The homepage at `docs/src/content/docs/index.mdx` uses a full-width, theme-aware
"Live Mission Control" layout (`max-width: 1380px`, `1480px` wide stage for
`bunqueue top`, `home-v2-*.css` scoped under `.bq-home`, hiding Starlight's
default title panel via
`main:has(.bq-home) .content-panel:first-of-type { display: none; }` and aligning
`.bq-footer` to the same container width). On splash routes without a sidebar,
`docs/src/components/SplashMobileMenu.astro` provides a compact mobile menu
drawer (`<50rem`) with all top-level site links, homepage section jumps, social
icons, and theme selection; tablet viewports (`50rem-63.999rem`) keep header
links visible with compacted spacing in `docs/src/styles/docs-navigation.css`.
Shared clipboard fallback and WAI-ARIA tablist keyboard handling live in
`docs/src/lib/homeInteractions.ts`:

1. `HomeHero` (`home-v2-hero.css`, `home-v2-hero-code.css`,
   `docs/src/data/homeHero.ts`): two-column AI/LLM/GPU hero with a dynamic
   release announcement pill (`blog/bunqueue-v*` by semver), keyboard-navigable
   multi-mode copyable install deck (`macOS / Linux`, `Bun`, `Docker` bound to
   `127.0.0.1`, `Windows`), interactive 7-tab code stage (`Jobs`, `AI / LLM`,
   `Python`, `Go`, `Rust`, `Saga`, and 4-line `BullMQ` diff) with
   tab-aware 4-stage `WAITING -> ACTIVE -> STREAMING -> COMPLETED` trace
   simulation, and a four-cell clickable proof ribbon (measured
   `benchmark-vs-bullmq.json` plus v2.9.26 3-AZ K8s & Jepsen linearizability).
   Followed by sticky `HomeSectionNav` quick-jump navigation with active-section
   scrollspy and an `AI & LLM guide ->` CTA pill.
2. `HomeTopShowcase` (`home-v2-top.css`): segmented switcher between the live
   `TopTuiSimulator` (`showPresets={true}`, `client:visible`, reserved
   `min-height` anti-CLS bezel, responsive desktop hotkey vs mobile touch hint)
   and the open-source `Web Dashboard` (`/dashboard/overview.webp` preview,
   copyable `bunx bunqueue-dashboard`, and YouTube tour link).
   `docs/src/components/top-tui/top-tui-panes.css` and `top-tui-footer.css`
   explicitly isolate `.tt-window table.tt-table`, its cells, and
   `pre.tt-payload` from global `custom.css` and `docs-tables.css` table/code
   rules so column layout and terminal colors stay crisp in both dark and light
   themes.
3. `HomeBento` (`HomeBentoDeploy`, `HomeBentoWorkflow`, `HomeBentoPolyglot`,
   `HomeBentoBench`, `HomeCapabilities`; `home-v2-bento.css`,
   `home-v2-bento-bench.css`, `home-v2-capabilities.css`): asymmetric 12-column
   grid with an Expressive Code 4-mode deployment spectrum switcher (`Memory`,
   `Embedded SQLite`, `Server + SQLite`, `Multi-Broker PG 17-19`), an
   interactive Workflow Engine Saga SVG (`Happy path` vs `Saga rollback`) paired
   with a real TypeScript workflow snippet, the 4 official SDKs / 6 runtimes card
   (each chip linking to its dedicated SDK guide) with a copyable Claude Code
   `79 primary MCP tools` command (checked by `test/docs-mcp-tool-count.test.ts`),
   and measured BullMQ comparison bars with an interactive `In-Memory` /
   `Durable (Disk)` toggle backed by `benchmark-vs-bullmq.json` (deriving host
   CPU/OS metadata dynamically via `docs/src/lib/benchFormat.ts` and preserving
   light-mode bar contrast in `home-v2-bento-bench.css`). Below the bento
   sits `HomeCapabilities`, an 8-card batteries-included primitive grid (leading
   with Weighted TPM Limits, Capability Tag Routing, Live SSE Streaming, and
   Overflow Burst Tiers) plus an interactive learning/simulator strip
   (`/guide/ai-gpu-queues/`, `/simulator/`, `/k8s-simulator/`,
   `/guide/migration/`).
4. `HomeKubernetes` (`HomeKubernetesStage`; `home-v2-k8s.css`,
   `home-v2-k8s-side.css`, `docs/src/data/homeKubernetes.ts`,
   `docs/src/lib/homeKubernetesController.ts`): interactive 4-scenario
   Kubernetes & High Availability showcase (`Active-Active HA`, `Rolling Drain`,
   `Pod Crash`, `PostgreSQL Restart`) with horizontally swipeable mobile SVG,
   v2.9.26 formal verification scorecard (`345,990` chaos jobs, Porcupine
   `LINEARIZABLE`, `193.69M` TLA+/TLC states + 10k-seed DST, `4 s` drain /
   `171-183 MiB` RSS), 3-tab Expressive Code copyable YAML manifest, and direct
   links to `/k8s-simulator/`, `/guide/kubernetes/`,
   `/blog/kubernetes-active-active-ha-verification/`, and
   `/blog/bunqueue-v2-9-27/`.
5. `HomeInstaller` (`home-v2-installer.css`): interactive target switcher
   (`macOS & Linux`, `Linux systemd`, `Windows`, `Sigstore + Pin`) driven by
   `package.json` version, six-point supply-chain verification checklist, and a
   reactive always-dark verified install transcript that updates per target.
6. `HomeQuickstart` (`home-v2-quickstart.css`, `home-v2-quickstart-editor.css`,
   `docs/src/data/homeQuickstart.ts`, `docs/src/lib/homeQuickstartController.ts`):
   unified single-card interactive Quickstart Launchpad backed by
   `docs/src/data/firstJob.ts`. One top runtime picker (`Bun (Embedded)`,
   `Node.js`, `Bun (Server)`, `Deno`, `Python`, `Go`, `Rust`) drives a 3-step
   left launchpad rail (with inline `Docker` / `Bun CLI` launcher and
   `Alpine`/`Debian`/`Slim`/`Distroless` variant pills for server SDKs) beside a
   focused Expressive Code editor with one-click file and command copy.
7. `HomeTrustFooter` (`home-v2-footer.css`, `#in-the-open`, section `06`):
   four-column production guarantees bar (including TLA+, Jepsen & DST formal
   verification), four dated public GitHub adopters, and the closing CTA band.

Production-grade single-binary installers ship directly from `docs/public/`:

- `docs/public/install.sh` (strictly POSIX `sh`, served at
  `https://bunqueue.dev/install.sh`): detects macOS (`arm64`/`x64`, including
  Rosetta 2 translation) and Linux (`glibc` and `musl`/Alpine), enforces
  HTTPS + TLS 1.2 (`curl`/`wget`), resolves the release tag atomically from
  `/releases/latest` or `--version`, performs mandatory fail-closed `SHA256SUMS`
  checksum verification, rejects archive traversal or unexpected tar entries,
  smoke-tests `--version` before swapping atomically (with rollback and
  actionable `libstdc++`/`libgcc` runtime hints), updates shell PATH idempotently,
  supports optional GitHub Sigstore attestation verification
  (`--verify-attestation`), `--dry-run`, `--uninstall`, and hardened Linux
  `--systemd` provisioning (`bunqueue` system user, `/var/lib/bunqueue` `0750`,
  `/etc/bunqueue/bunqueue.env` `0640` with generated 32-byte `AUTH_TOKENS`
  preserved on upgrades, `ProtectSystem=strict`, `NoNewPrivileges=true`, and live
  `bunqueue healthcheck`).
- `docs/public/install.ps1` (Windows PowerShell 5.1+ and 7+, served at
  `https://bunqueue.dev/install.ps1`): TLS 1.2 enforcement, fail-closed
  `Get-FileHash` `SHA256SUMS` verification, zip-slip `GetFullPath` guard,
  `--version` smoke check, atomic swap with rollback, `-VerifyAttestation`,
  `-DryRun`, `-Uninstall`, and `-NoModifyPath`.
- `docs/vercel.json` serves both scripts with `Content-Type: text/plain;
  charset=utf-8` and `X-Content-Type-Options: nosniff`. `test/installer-scripts.test.ts`
  exercises the shell and PowerShell installers against a local mock GitHub
  Releases server (and is copied into `Dockerfile.test` alongside both scripts).

The `#quickstart` section (`HomeQuickstart.astro`) renders a unified single-card
launchpad with a top runtime picker (defaulting to `Bun (Embedded)`, alongside
`Node.js`, `Bun (Server)`, `Deno`, `Python`, `Go`, and `Rust`), a 3-step left
checklist rail (including an inline `Docker` / `Bun CLI` server launcher with
`Alpine`/`Debian`/`Slim`/`Distroless` base-image pills and healthcheck for
server runtimes), and a right Expressive Code editor with one-click copy. Every
command and program comes from one module, `docs/src/data/firstJob.ts` (install
command, files and run command per runtime, plus the Docker and Bun CLI server
commands and the health check), shared with `/guide/quickstart/` (via
`docs/src/components/FirstJobCode.astro`) and verified by
`test/docs-homepage-snippets.test.ts` so the homepage, `/guide/quickstart/`,
`README.md`, and `sdk/typescript/README.md` stay identical. The SDK programs
target the released SDK packages
(constructor options, job data access, blocking `run`). Every Go
example on the site that indexes job data does it through
`any(job.Data()).(map[string]any)`, which compiles against both `sdk/go`
v0.1.0 (`Data() map[string]any`) and v0.2.0 (`Data() any`); examples that pass
`job.Data()` along whole compile against both as is. Recheck the programs when
an SDK release changes its public API. `test/docs-homepage-snippets.test.ts`
checks that every runtime has an install command, files and a run command,
compiles the two TypeScript programs (Deno and embedded Bun), and fails if the
README's Bun and Node.js examples, or the `bunqueue-client` README's quick start
(Docker and Bun CLI server commands, health check, Node.js file), drift from the
module.

`docs/src/components/home/` contains only the active Mission Control homepage
components (`HomeHero.astro`, `HomeSectionNav.astro`, `HomeTopShowcase.astro`,
`HomeBento.astro`, `HomeBentoDeploy.astro`, `HomeBentoWorkflow.astro`,
`HomeBentoPolyglot.astro`, `HomeBentoBench.astro`, `HomeCapabilities.astro`,
`HomeKubernetes.astro`, `HomeKubernetesStage.astro`, `HomeInstaller.astro`,
`HomeQuickstart.astro`, and `HomeTrustFooter.astro`), styled exclusively
by `docs/src/styles/home-v2-*.css` scoped under `.bq-home`. Earlier v1 homepage components, `home-*.css`
stylesheets, and 3D isometric blueprints (`HomeIso*`, `WorkflowIso*`, `iso.ts`)
were deleted once replaced by the Mission Control homepage and the unified 2D
diagram primitives under `docs/src/components/diagrams/`.

Every episode is declared once in `docs/src/data/academy.ts`: number, title, topic,
summary, the guide it follows and, once public, its YouTube video ID and running
time. An episode without a `videoId` is announced as coming soon and never
embedded. Publishing an episode means adding its `videoId` and `duration`, an
`uploadDate` when it differs from `ACADEMY_UPLOAD_DATE` (the structured-data
default), and its thumbnail as a local 960x540 JPEG in `docs/public/academy/NN.jpg`
(episode number, zero-padded); nothing checks the thumbnail at build time.
The `/academy/` page (`docs/src/content/docs/academy.mdx`, linked as "Video Course" in
the sidebar and as "Academy" in the header) renders the full list through
`docs/src/components/academy/AcademyCourse.astro`, which also emits `ItemList` +
`VideoObject` structured data for the released episodes.
`docs/src/components/academy/GuideEpisode.astro` renders a compact expandable
horizontal bar (collapsed by default so reading starts immediately) under the
guide it follows and renders nothing until that episode has a `videoId`. On
`/guide/quickstart/` the episode follows the first job instead, as "Prefer to
watch?", so the first command is visible without scrolling.

All videos use `components/VideoPlayer.astro`, a click-to-load player: the page
ships only the local thumbnail and a button, and the privacy-enhanced
`youtube-nocookie.com` iframe is created on the first click, so no third-party
request happens before the reader chooses to play. Players above the fold
(under a guide hero, the first episode on `/academy/`, the dashboard guide) load
their thumbnail eagerly. Its styles live in the global `styles/video-player.css`,
because the iframe is created at runtime and scoped styles would not reach it; it
also styles the captioned `.bq-video-figure` used under guide heroes. The play
button's focus ring is drawn inside the clipped frame, overriding the homepage's
outward focus offset so keyboard focus stays visible.

### Unified 2D diagram and reading primitives

Every technical guide, architecture page, workflow guide, and benchmark page
uses the unified 2D diagram and reading primitives under
`docs/src/components/diagrams/` styled by `docs/src/styles/docs-diagrams.css`
(all `.not-content`, container-queried down to `390px`, sharing `--docs-*` and
`--docs-state-*` tokens in both dark and light themes):

- `TldrCard.astro`: concise summary box at the top of canonical guides.
- `DecisionGrid.astro`: responsive 2-4 column comparison/choice cards.
- `DiagramFrame.astro`: shared captioned `.not-content` figure shell with
  eyebrow, title, caption, and `@container` query context.
- `ArchDiagram.astro`: layered node/connector architecture diagram (used across
  MCP, security, multi-broker PostgreSQL, monitoring, architecture internals,
  and HTTP/TCP overviews).
- `FlowDiagram.astro`: sequential or branching pipeline steps with tone chips
  (used across onboarding, retries, DLQ, cron, workflows, crash recovery, and
  troubleshooting).
- `StateDiagram.astro` + `state-geometry.ts`: pure 2D state-machine diagram for
  job and workflow execution lifecycles.
- `SequenceDiagram.astro`: actor-to-actor timeline with optional interactive
  mode toggles (such as sequential vs pipelined TCP framing).
- `MetricBars.astro`: horizontal comparative benchmark bars derived from
  measured data (used across `/guide/comparison/`, `/guide/benchmarks/`,
  `/guide/bullmq-benchmark/`, and release performance posts).
- `BenchScorecard.astro`, `BenchIsoDiagram.astro` (`BenchIsoRig.astro`,
  `BenchIsoCompare.astro`), `BenchIsoChart.astro`, `BenchMetricBars.astro`, and
  `BenchCompareTable.astro` (sharing `docs/src/lib/benchFormat.ts` and
  `docs/src/lib/benchMarkdown.ts`): data-driven executive scorecard, 2.5D
  isometric test-rig / architecture / durability diagrams, 2.5D extruded 3D
  column charts (`throughput` and per-pair-scaled `precision`), and grouped
  engineering comparison tables backing `/guide/bullmq-benchmark/` directly from
  `docs/src/data/benchmark-vs-bullmq.json`. All five components are registered
  in `docs/src/lib/agent-markdown-jsx.ts` (with `BenchCompareTable` emitting the
  complete plain-Markdown table verbatim) and `docs/scripts/validate-discovery.ts`
  so `/llms-full.txt` and `/guide/bullmq-benchmark.md` stay 100% synced with
  zero raw JSX leaks (verified by `test/docs-llms-full.test.ts`).
- `K8sIsoDiagram.astro`, `OpsIsoDiagram.astro`, and `DocIsoDiagram.astro`
  (`isoGeometry.ts`, `isoTypes.ts`, `IsoScene*.astro`, `IsoOps*.astro`,
  `docs/src/styles/k8s-iso.css`, and typed per-section specs in
  `docs/src/data/isoDiagrams/`): 2.5D animated isometric SVG diagrams covering
  the Kubernetes guide (`/guide/kubernetes/`), all `Production & Operations`
  pages, and every section of the documentation (`Get Started`, `Core Guides`,
  `Workflows & AI Agents`, `SDKs, Recipes & Learning`, and `Reference`).
  All three primitives are registered in `docs/src/lib/agent-markdown-jsx.ts`
  and `docs/scripts/validate-discovery.ts` so `/llms-full.txt` and per-page
  `.md` endpoints emit plain-Markdown summaries with zero raw JSX leaks.
  `docs/src/components/Head.astro` injects `docs-diagrams.css` and `k8s-iso.css`
  on demand for `guide/workflow/agent-sdks` and any hand-written Markdown post
  carrying `<figure class="... k8s-iso">` so articles under
  `docs/src/content/docs/blog/` render the same theme-aware animated 2.5D
  isometric diagrams without global CSS bloat.
  `docs/src/components/home/HomeKubernetes.astro` and `HomeKubernetesStage.astro`
  (`docs/src/styles/home-v2-k8s.css`) render the interactive 4-scenario
  Kubernetes & HA showcase on the homepage (`/#kubernetes`), and
  `docs/src/components/k8s-simulator/` + `docs/src/lib/k8s-simulator/` power
  the interactive Kubernetes Cluster Simulator at `/k8s-simulator/`.

### Editorial and Click-to-Zoom 2.5D Isometric Diagram Standard

Every public documentation guide, benchmark report, release note, and engineering
blog post under `docs/src/content/docs/` must follow this editorial and visual
standard:

- **Plain engineering prose in `bun-v1.4.3` structure (zero AI slop, zero em/en dashes):**
  every release blog post (`docs/src/content/docs/blog/bunqueue-vX-Y-Z.md`) and dated
  changelog section (`docs/src/content/docs/changelog.md`) must follow the exact structure
  and voice of `https://bun.com/blog/bun-v1.4.3` (`To install` / `To upgrade`, headline
  `##` + `###` sections with short 1-2 sentence paragraphs and runnable snippets,
  `New in ...`, `Other improvements`, subsystem-grouped `Bugfixes` with `- Fixed:`
  bullets, `Before you upgrade`, and `Thanks to N contributors!`). Lead with concrete
  outcomes and exact measured figures, never invent unmeasured numbers, avoid marketing
  clichés (`operational backbone`, `modern apps`, `purpose-built`), and keep public docs,
  blog posts, and new changelog entries free of em-dashes (`—`) and en-dashes (`–`).
- **Legible 2.5D isometric diagrams (`.bqd.not-content.k8s-iso`):** draw
  architecture, before/after, and data-flow visuals using the theme-aware
  `k8s-iso.css` palette (`--bqd-*`, `.iso-top-*`, `.iso-left-*`, `.iso-right-*`)
  inside `viewBox="0 0 760 ..."` with crisp readable inline typography
  (`>= 9.5px` body/mono labels, `>= 10.5px` headers, zero overlapping or clipped
  text), accessible `<title>` + `aria-labelledby` + `<figcaption class="k8s-iso-caption">`,
  `prefers-reduced-motion: reduce` support, and zero blank lines inside raw HTML
  `<figure>` blocks (CommonMark integrity).
- **Site-wide vector click-to-zoom lightbox (`docs/public/bq-diagram-zoom.js`):**
  loaded deferred via `docs/astro.config.mjs` and styled in
  `docs/src/styles/k8s-iso.css`, it automatically enhances every
  `figure.k8s-iso` containing `svg.k8s-iso-svg` across the entire site (guides,
  architecture, Kubernetes, benchmarks, and blog posts) with an `Expand` (`Zoom`)
  header button and click/keyboard (`Enter`/`Space`) trigger on `.k8s-iso-body`
  opening a native `<dialog class="bq-iso-modal">` lightbox. The lightbox clones
  the SVG with prefixed IDs (zero duplicate DOM IDs), scales SVG width directly
  from `75%` to `300%` (`+`/`-`/`0`, `Ctrl/Cmd+wheel`, drag-to-pan, `Esc`, focus
  restore) so vector text stays sharp on HiDPI screens in both Dark and Light
  modes, and exits immediately with zero DOM overhead on non-diagram pages.

`/guide/mcp/` has two diagrams, both plain HTML in reading order (no canvas or
SVG text) inside a `.not-content` figure, drawn with the theme tokens
(`--docs-line`, `--docs-panel`, `--docs-muted`, `--docs-accent`, and the
`--docs-state-*` job-state palette) so they follow dark and light mode. Each
figure is its own query container, so the layout follows the figure's width,
not the window's (the content column is only about 500 to 700px wide between
800 and 1280px windows): left to right from 44rem (architecture) or 46rem (handler
flow), stacked below. `McpArchitecture.astro` shows where the queue
lives: the AI client, the stdio or Streamable HTTP link, `bunqueue-mcp` (the only
node in the brand color) and a fork to the embedded and TCP modes. The fork's
bar and branches are drawn on the mode list itself so they meet the card centers
at every width (on phones one spine on the left ends in a branch into each mode
card); its styles are in `styles/mcp-architecture.css` (global, every class name
starts with `mcpd`). `HttpHandlerFlow.astro` shows a handled job as four numbered
steps with chips in the job-state palette (waiting, active, completed, failed).
Their figures (79 tools, 3 prompts, 5 resources, port 6789, the HTTP methods,
which methods send a body, `timeoutMs`) come from `guide/mcp.mdx` and
`src/mcp/httpHandler.ts`; update them together. Inline code inside these
figures is styled with `.<root>.not-content :not(pre) > code`, because
`custom.css`'s global inline-code chip also reaches `.not-content` blocks.

The queue simulator on `/simulator/` is a React island
(`components/simulator/`, engine in `lib/simulator/`) styled with the same
tokens and job-state palette: waiting gray, delayed indigo, retry amber, active
pink, completed teal and the dead-letter lane rose, applied to lanes, chips,
counters, the event log and the shard map. Labels are sentence case; monospace
is kept for ids, queue and job names, numbers, timers and code. Its styles are
split across `simulator.css`, `transport.css`, `controls.css`, `pipeline.css`,
`panels.css` and `activity.css` in that directory, and the layout follows the
simulator's own width (the `sim` container): the side panel sits beside the
board only when all five lanes still fit, and lanes scroll inside the board on
phones. Speed and queue selections use `aria-pressed`, the last scenario run is
`aria-current` (scenarios are one-shot actions), the event log is
`role="log"` without live announcements (it updates several times a second),
`transport.css` and `activity.css` size `.speed-btn`, `.scenario-chip`, and
`.worker-stats .btn-xs` for touch and mobile/tablet viewports (`max-width: 64rem`
and `pointer: coarse`), and reduced motion turns off the chip entry and shard
flash animations.

The guide page `guide/dashboard.mdx` opens with the full-tour video (anchor
`#tour`, thumbnail `public/dashboard/tour-thumbnail.jpg`), then uses
`components/DashboardArchitecture.astro`, a diagram of the browser, the
dashboard process (the only node in the brand color) and the server in the same
style as the MCP diagrams: a `.not-content` figure with its own stylesheet
`styles/dashboard-architecture.css` (every class name starts with `dashd`), two
separate wires to the server (`HTTP :6790` from the UI server's `/api/*` proxy,
`TCP :6789` from the control agent's SDK bridges, aligned with a CSS subgrid),
the UI server bridging `/agent/*` to the agent, and the optional Copilot calling
the AI provider from the browser. It is left to right once its own width
reaches 48rem (a container query) and stacked below, and uses the `.bq-shot`
figure style from `docs-reading.css` for captioned screenshots; the Overview
screenshot is the static WebP `public/dashboard/overview.webp`, converted from
the dashboard repository's own screenshots. Facts on that page come from the
dashboard repository's README, user guide and known-issues page; recheck them
when the dashboard changes its defaults, ports or fail-closed operations.

`HomeQuickstart.astro` provides the unified interactive embedded and server
setup inside `#quickstart`, with four Linux Docker base-image pills (`Alpine`,
`Debian`, `Slim`, `Distroless`) inside step 1, loopback port mappings, a
persistent named volume, an HTTP readiness check, an inline Bun CLI toggle, and
one-click copy controls backed by `docs/src/data/firstJob.ts`.

Both homepage and documentation pages use `@fontsource/inter` throughout
(`--home-display: 'Inter'`, `font-stretch: normal`, tight negative tracking
`-0.035em` on homepage `h1`/`h2`), so hierarchy comes from size and weight;
`@fontsource/ibm-plex-mono` is reserved for job data and code, and the pink
identity marks the active state and primary actions. Internal links carry no
arrow; the "Source on GitHub" button and the GitHub dependents link carry `↗`.
Lists styled without markers keep `role="list"` so VoiceOver still announces
them as lists.

The shared footer also states the distinction between engine and client runtimes.
The generated homepage social card uses its page title and a free/open-source
eyebrow, including when the hero is rendered through an Astro component.
WAI-ARIA tablists (`docs/src/lib/homeInteractions.ts`) provide full keyboard
navigation (`ArrowLeft`/`ArrowRight`/`Home`/`End` and roving `tabindex`) across
the hero install deck, runtime code tabs, operate switcher, bento switchers,
Kubernetes scenarios/manifests, production installer, and `#quickstart`
launchpad (`HomeQuickstart.astro`); theme tokens, visible focus states, and
reduced-motion rules cover both themes and mobile/desktop viewports.

`test/docs-homepage-snippets.test.ts` reads the first-job examples from
`docs/src/data/firstJob.ts` and compiles each TypeScript program as an independent
virtual module against the real public engine and network-client exports. This catches missing job payload types and
API drift without duplicating the examples. The unit validation image includes
the TypeScript SDK source subtree and its README for that check; it does not copy
SDK caches or install an additional SDK dependency tree.

Validate changes with the snippet regression, docs build/discovery checks and browser inspection
of server/client tabs, embedded mode, FAQs, desktop/mobile layouts, and both
themes. No queue lifecycle or SDK implementation changes are involved.

## Search indexing and canonical URLs

`docs/src/lib/reference-seo.ts` collects the current version's TypeDoc HTML and
adds canonical URLs, page-specific titles/descriptions and a single
`noindex, follow` robots meta to the build output; none of those pages join the
sitemap, so crawling goes to the hand-written pages (see
[Generated API Reference](../generated-api-reference.md) for the Search Console
evidence). It leaves the tracked generated sources untouched.
It also gives every current reference page `og:image` and `twitter:image`
(the site-wide `/og-image.png`), because TypeDoc emits no social image.
Historical reference trees retain their generated `noindex, follow` metadata;
the hosting configuration only adds `noindex` to raw Markdown mirrors.
`docs/src/lib/sitemap.ts` owns sitemap priorities and real Git modification dates.
`docs/src/components/Head.astro` emits canonical, Open Graph, explicit Twitter
(`twitter:title`, `twitter:description`, guarded so frontmatter entries are not
duplicated), `BlogPosting` (`Organization` publisher, `inLanguage: 'en'`), and
`BreadcrumbList` JSON-LD (covering all 11 indexable section hubs and omitted on
`404`).

`docs/vercel.json` sets `trailingSlash: true`, so a page URL without its slash
answers with a 308 redirect to the canonical URL instead of a duplicate 200;
paths with a file extension, such as TypeDoc `.html` pages, are not redirected.
`docs/src/routeData.ts` is Starlight route middleware: when a page title already
contains "bunqueue", it drops Starlight's ` | bunqueue` suffix so the brand is
not repeated and the title stays within search-result width. Meta descriptions are kept at 160 characters or fewer. The changelog sets
`tableOfContents: false` and renders its own SSG timeline, sticky search/filter
bar, and series-grouped archive (`ChangelogPage.astro`) instead of Starlight's
sidebar table of contents. The `www.bunqueue.dev` to `bunqueue.dev` redirect is
a Vercel domain setting rather than repository configuration and should be
permanent (308).

`test/docs-seo.test.ts` covers the hosting policy, deterministic current-only
page discovery, escaped/idempotent metadata, and actual temporary build output.
The discovery validator checks authored pages against the sitemap, requires every
current reference page to carry `noindex`, a self canonical and unique metadata,
and verifies historical exclusion. See
[Generated API Reference](../generated-api-reference.md) for the version policy.

## Shared documentation interface

`docs/src/styles/docs-theme.css`, imported last by
`docs/src/components/Header.astro`, sets the documentation's look: a translucent
header; page titles and section headings in Inter (`font-stretch: normal`,
tight negative tracking `-0.032em` on page titles), without the hero eyebrow and
with the title in one color;
inline code as a neutral chip; callouts with one thin border and a faint wash in
the homepage's job-state colors (note = delayed, tip = completed, caution =
retry, danger = failed), plus `--docs-state-waiting` and `--docs-state-active`
so diagrams can show every job state; a header row with no labels hidden; tabs,
steps, pagination, the sidebar and the table of contents marking the current
item with a pink rail; and under `@media (hover: none), (pointer: coarse)`,
permanently visible `44px × 44px` Expressive Code copy buttons for touch
devices. Every rule in `docs-theme.css` and `docs-reading.css` that
styles headings, paragraphs, links, inline code or tables inside
`.sl-markdown-content` skips `.not-content` blocks, as Starlight's own Markdown
styles do, so widgets such as the queue simulator keep their own typography;
`test/docs-theme-not-content.test.ts` fails on any such rule without the
exclusion. Code blocks are configured in `docs/ec.config.mjs`, not in
`docs/astro.config.mjs`: GitHub dark/light themes on the docs surface, shell blocks
without the terminal window frame, and file names on a tab underlined in pink.
They live there because their theme-aware style functions are not
JSON-serializable and the `<Code>` component (used by `FirstJobCode.astro`)
loads its options from that file. `inlineFirstJobCode` in
`docs/src/lib/llms-full.ts`
expands `<FirstJobCode>`, the shared server commands and string-literal inline
code into Markdown for `/llms-full.txt` and every page's Markdown twin
(`/<slug>.md`, the "View Markdown" link), so those carry the code itself
(`test/docs-llms-full.test.ts`).

`docs/src/lib/siteNav.ts` is the single source of truth for primary header
navigation (`Docs`, `Terminal UI`, `Academy`, `AI Agents`, and `Blog`) shared by
`docs/src/components/Header.astro`, `docs/src/components/MobileMenuFooter.astro`,
and `docs/src/components/SplashMobileMenu.astro`, with active-route highlighting
so `Docs` stays active across `/guide/`, `/api/`, and `/architecture/`. Tablet
header navigation is coordinated in `docs/src/styles/docs-navigation.css`:
`.header .nav-links` stays visible in the `50rem`–`63.999rem` band using compact
grid tracks (`minmax(112px, auto) minmax(40px, 1fr) auto`), tighter `0.55rem`
gaps, and hidden search-shortcut `<kbd>` badges, transitioning to standard
spacing from `64rem` (`64rem`–`72rem` uses `0.7rem` gaps). "vs BullMQ" lives in
the sidebar's
Get Started group and the footer, the simulator in SDKs, Recipes & Learning and
the footer, and `llms.txt`, which is for AI tools, in the footer's Docs column
next to the MCP server.

The sidebar (`docs/astro.config.mjs`) is organized into 6 top-level groups:
Get Started (Quick Start with a "1 min" badge, Core Concepts, AI, LLM & GPU
Queues, Bun Background Processes, Installation, Migrate from BullMQ, vs BullMQ),
Core Guides (Queue, Deduplication, Inspect & Control, Rate Limiting & TPM, Job
Groups, Workers, Job Streaming & SSE, Errors, Reliability, CPU-Intensive
Workers, Cron, Dead Letter Queue, Flow Producer, and Simple Mode across 14
canonical pages, with 32 permanent `308` redirects in `docs/vercel.json`
preserving retired routes), Workflows & AI Agents (Workflow Engine + MCP Server
+ AI Agent Integrations), SDKs, Recipes & Learning (SDK index + 4 dedicated
language guides, Web Frameworks, Examples & Use Cases, Video Course, Queue
Simulator), Production & Operations (Server, Deployment, Kubernetes, Kubernetes
Simulator, Production, Databases, Configuration, Env Vars, Security, Native TLS,
`bunqueue top`, Dashboard, Monitoring & Telemetry, Webhooks, S3 Backups, IoT &
Edge, Troubleshooting, FAQ), and Reference (TypeScript Types, HTTP API split
into overview + 5 sub-pages, TCP Protocol, Benchmarks, Architecture Internals,
Glossary, Changelog, Contributing). Blog posts are
listed on `/blog/`, where `BlogIndex.astro` defaults to the `Featured` filter
so engineering posts are surfaced ahead of generated `bunqueue-v*` release
notes. `Header.astro` also loads the shared navigation, reading, diagram, and
table styles from `docs-navigation.css`, `docs-reading.css`,
`docs-diagrams.css`, and `docs-tables.css`.

`DocsContext.astro` derives clickable breadcrumbs from the current Starlight
sidebar tree, provides a one-click `Copy Markdown` button alongside the
existing `View Markdown` link (`/<slug>.md`), and adds a "Blog" crumb for blog
posts. Below 50rem the source actions and hero eyebrow are compacted so the
title starts higher on phones. `PageTitle.astro` renders the context above
standard headings; `MarkdownContent.astro` renders it before pages with a custom
hero (and orders blog breadcrumbs cleanly). The homepage owns its single
visible H1. Custom hero pages receive a visible `#_top` focus target so the skip
link and overview anchor do not lead into Starlight's hidden title panel.

`docs/src/lib/rehypeTableLabels.ts`, registered as a rehype plugin on the
Markdown processor (MDX inherits it), wraps authored tables in
`.docs-table-scroll` at build time, copies each column header's text onto the
cells below it as `data-label`, and gives the table explicit ARIA roles. On
mobile and tablet widths, `docs-tables.css` and `BenchCompareTable.astro` keep
every table as a real native HTML `<table>` (`display: table`) with visible
`<thead>` headers, unbroken inline code values, and smooth touch horizontal
scroll inside `.docs-table-scroll` / `.bqt-wrap` (never collapsing rows into
stacked cards), while scoping all rules via `:not(:where(.not-content *))`.
`DocsTables.astro` enhances those scroll wrappers with ResizeObserver
keyboard-focusable landmarks and scroll-shadow overflow indicators when
overflowing.

Content width is `--sl-content-width: 56rem` with prose capped at
`--docs-measure: 70ch` (inside `docs-theme.css` and `docs-reading.css`,
preserving `.not-content` isolation checked by
`test/docs-theme-not-content.test.ts`); code blocks, tables, asides, and
diagrams align cleanly with the column.

Introduction and installation copy explicitly separate the Bun engine from
client runtimes and link new readers to the server/embedded setup choices.
Verify shared changes on guide, SDK, API and blog pages in both themes, with
keyboard navigation, wide tables, search, and a narrow mobile viewport.

`docs/src/styles/custom.css` is the site-wide stylesheet registered as Starlight
`customCss`. Besides the theme tokens and Starlight overrides (including the
`--sl-menu-button-size` 40px menu toggle, 40px brand-logo touch target, WCAG AA
contrast on primary buttons and `::selection`, and opaque frosted
`mobile-starlight-toc nav` bar), it holds the remaining `bq-*` primitives that
authored pages and scripts use directly: the page hero and wrapper, scrollable
`.bq-figure` inline SVG figures, cards, and blog cards. The `/changelog/` timeline
is pre-rendered at build time by `docs/src/components/ChangelogPage.astro`
(`docs/src/lib/changelogParser.ts`, `docs/src/lib/changelogController.ts`, scoped
`docs/src/styles/changelog.css`) directly from `docs/src/content/docs/changelog.md`,
paired with `CollectionPage` + `ItemList` JSON-LD in `Head.astro` and the raw
`/changelog.md` Markdown twin. Legacy `.bq-diag-*`, `.bq-sim-*`,
`.hp-code-window`, `docs/public/bq-inter.js`, and `docs/public/bq-sim.js` rules
and scripts were removed after every page migrated to the unified 2D diagram
primitives under `docs/src/components/diagrams/`. Before deleting a rule as unused,
search for its class in `docs/src`, `docs/public`, `docs/scripts` and
`docs/astro.config.mjs`, in class names built at runtime (template literals in
components, `classList` calls in `docs/public/*.js`) and in the markup that Starlight,
Expressive Code and Pagefind generate (`sl-*`, `ec-*`, `pagefind-ui__*`, `hero`,
`card`); a class inside `:not()` does not make a selector dead.

## Release checks

- `bun run check:docs-data` verifies generated documentation metadata and
  resolves local module imports after removing Vite query or fragment suffixes
  such as `?raw`, so executable source imports remain tracked-file checked.
- `bun run docs:api` rebuilds the versioned TypeDoc reference.
- `bun run build` from `docs/` builds the complete public site and search
  index, then runs `scripts/validate-discovery.ts`. The validator compares the
  full-text and sitemap URL sets with the content tree (excluding `404`,
  redirected duplicates, and auto-generated patch release posts carrying
  `GENERATED_RELEASE_MARKER` from `sitemap-0.xml` while asserting they render
  `noindex, follow`, and excluding `changelog` from `llms-full.txt`), detects
  duplicates and stale curated links, verifies discovery artifacts (`skill.md`,
  `openapi.json`, `.well-known/mcp/server-card.json`,
  `.well-known/agent-skills/index.json`), proves every `?raw` executable source
  is inlined into both `llms-full.txt` and its individual `.md` twin, catches
  raw JSX and `.map(...)` leaks, checks multi-broker reading order, and
  verifies the robots discovery pointers.
- SEO, AI-agent discovery, and Core Web Vitals controls:
  - `docs/astro.config.mjs` enforces `trailingSlash: 'always'`, `prefetch: { defaultStrategy: 'hover' }`,
    `dist404Page()` (`docs/src/lib/dist404.ts`, copying `dist/404/index.html` to
    root `dist/404.html` for Vercel static hosting), and Latin-only
    `@fontsource/inter` and `@fontsource/ibm-plex-mono` subsets;
    `docs-diagrams.css` and `k8s-iso.css` are loaded on demand by diagram
    components (`MarkdownContent.astro` uses CSS-free `DocIsoDiagramMarkup.astro`
    for `guide/workflow/agent-sdks.md`, while `Head.astro` injects both
    stylesheets once only for `guide/workflow/agent-sdks` and raw
    `<figure ... k8s-iso>` markup).
  - `docs/src/components/Head.astro` emits a single authoritative `robots` meta
    tag, `<link rel="alternate" type="text/markdown">` + `describedby`
    (`/llms.txt`), per-page `/og/<id>.png` social fallbacks with dynamic alt
    text, Latin font preloads, and a unified homepage-only Schema.org `@graph`
    (suppressing JSON-LD on `404` and `TechArticle` on `faq`).
  - `docs/vercel.json` serves `Accept: text/markdown` content negotiation
    rewrites (excluding `/reference/<ver>/`, `/404/`, and static asset prefixes),
    301 redirects for obsolete duplicates (`/blog/benchmarks-vs-bullmq`,
    `/guide/tcp-protocol`), HTML-only `Link: </llms.txt>; rel="describedby"` +
    `Vary: Accept` headers (keeping `/_astro/` and `/og/` CDN caches unfragmented),
    `X-Robots-Tag: noindex` on raw `.md` and `/llms-full.txt` (never HTML), and
    immutable cache headers for `/_astro/` assets.
  - `docs/src/lib/rawSourceLoader.ts`, `docs/src/lib/releasePostPolicy.ts`,
    `docs/src/components/ApiVersionsList.astro`, `docs/src/pages/skill.md.ts`,
    `docs/src/pages/skill/[name].md.ts`, `docs/scripts/validate-discovery-artifacts.ts`,
    and `docs/scripts/validate-discovery-seo.ts`
    keep Markdown twins (`[...slug].md.ts`), `llms-full.txt`, `/skill.md` +
    `/skill/<name>.md` companion guides, `dist/404.html`, `openapi.json`,
    `robots.txt`, `sitemap.ts`, and rendered HTML SEO hygiene validated on every
    build: every indexable page must emit a unique `<title>` (`<= 65` chars),
    unique `<meta name="description">` (`70..160` chars), exactly one visible
    `<h1>`, valid JSON-LD (`BlogPosting` requiring valid `datePublished`;
    `TechArticle` validating ISO dates when git history provides them without
    injecting fake build-time dates), and `og:type="article"` on indexable blog
    posts (`test/docs-seo-hygiene.test.ts`). `docs/src/components/Head.astro`
    also populates `WebSite.alternateName` and `SoftwareApplication.screenshot`,
    `keywords`, and `featureList` in the homepage `@graph`, while
    `/guide/bun-background-jobs/` (`getStarted.ts`), `/guide/ai-gpu-queues/`
    (`workflows.ts`), and `/guide/streaming/` (`workflows.ts`) serve pillar
    guides with click-to-zoom 2.5D `.k8s-iso` diagrams ordered explicitly in
    `docs/src/pages/llms-full.txt.ts`.
- `Dockerfile.test` copies the full-text transformer and the executable
  PostgreSQL multi-broker example into the sanitized unit image. This keeps the
  discovery regressions plus CLI, timeout, HTTP-bound, multi-phase cleanup, and
  verifier failure-path tests inside the same isolated gate as the repository.
  Its Dockerfile-specific ignore allowlist admits only that example subtree,
  not unrelated examples or host files.
- The tracked root and `docs/bun.lock` files are the frozen dependency inputs
  for CI, the documentation build, and both disposable validation images; a
  release snapshot must never rely on an ignored local lockfile.
- The executable guide contract is mapped in
  [Documented Feature Verification](./documented-feature-verification.md).
- `scripts/generate-package-manifests.ts` deterministically generates Homebrew
  (`homebrew/bunqueue.rb`), Scoop (`scoop/bunqueue.json`), and Winget v1.9.0
  (`winget/egeominotti.bunqueue*.yaml`) manifests from release `SHA256SUMS`,
  failing closed on missing archives, duplicate entries, or invalid semver
  (`test/package-manifests.test.ts`). The `release` job in
  `.github/workflows/ci.yml` attaches `bunqueue.rb` and `bunqueue.json` to each
  GitHub Release, and the non-blocking `publish-homebrew-tap` job syncs
  `Formula/bunqueue.rb` to `egeominotti/homebrew-tap` when
  `HOMEBREW_TAP_TOKEN` is configured.
- All guide, workflow, architecture, and benchmark pages use the unified 2D
  diagram and reading primitives under `docs/src/components/diagrams/` styled
  by `docs/src/styles/docs-diagrams.css` for dark and light themes down to
  `390px` viewports.
