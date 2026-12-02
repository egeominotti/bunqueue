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
  which rebuilds the SDK, the package (`tsc --noCheck`: emit only, so `tsc`
  never type-checks) and the docs dependencies those files import, so no run
  reads a stale build). No test file
  is excluded, and
  `test/tsconfig-test-exclusions.test.ts` fails if one is, or if the project
  weakens the compiler options it inherits (for example `noCheck`).
  `sdk/conformance` imports the built SDK (`sdk/typescript/dist`, gitignored),
  so the SDK workflow type-checks it after building the SDK. The checker
  follows TypeScript 7, so it can report
  errors `tsc` 5.9 accepts (for example the `Uint8Array<ArrayBuffer>` cast in
  `src/infrastructure/cloud/wsSender.ts`); `build:lib` still compiles with
  `tsc`, so both must stay clean.
  The SDK checks both `tsconfig.json` and `tsconfig.legacy.json` with
  `bun check --no-script -p <project>`. `bun check` never writes files, so
  `build:lib` still emits declarations with `tsc -p tsconfig.build.json`, and
  the `typescript` package stays for that, for typedoc and for the
  compiler-API tests.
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
"Live Mission Control" layout (`max-width: 1920px`, `home-v2-*.css` scoped under
`.bq-home`, hiding Starlight's default title panel via
`main:has(.bq-home) .content-panel:first-of-type { display: none; }` and aligning
`.bq-footer` to the same container width):

1. `HomeHero` (`home-v2-hero.css`, `home-v2-hero-code.css`): two-column hero with
   a single dynamic release announcement pill (`blog/bunqueue-v*` by semver),
   multi-mode copyable install deck (`macOS / Linux`, `Bun`, `Docker`, `Windows`),
   interactive Bun/Node.js/Python/Go code stage with live `WAITING -> ACTIVE ->
   COMPLETED` trace simulation backed by `docs/src/data/firstJob.ts`, and a
   four-cell measured proof ribbon derived from `benchmark-vs-bullmq.json`.
2. `HomeTopShowcase` (`home-v2-top.css`): embeds `TopTuiSimulator`
   (`showPresets={true}`, `client:visible`) with five one-click guided workflow
   presets (`1` Live Queues, `4` Clustered DLQ Triage, `Enter` Inspect Job & Logs,
   `p` Pause Queue & Triage, `:` Command Palette), 3-step CLI strip, and hotkey
   guide. `docs/src/components/top-tui/top-tui-panes.css` and
   `top-tui-footer.css` explicitly isolate `.tt-window table.tt-table`, its cells,
   and `pre.tt-payload` from global `custom.css` and `docs-tables.css` table/code
   rules so column layout and terminal colors stay crisp in both dark and light
   themes.
3. `HomeBento` (`HomeBentoDeploy`, `HomeBentoWorkflow`, `HomeBentoPolyglot`,
   `HomeBentoBench`; `home-v2-bento.css`, `home-v2-bento-bench.css`): asymmetric
   12-column grid with an interactive 4-mode deployment spectrum switcher
   (`Memory`, `Embedded SQLite`, `Server + SQLite`, `Multi-Broker PG 16-19`), an
   interactive Workflow Engine Saga SVG (`Happy path` vs `Saga rollback`), the 8
   runtimes + 79-tool MCP server card (checked by
   `test/docs-mcp-tool-count.test.ts`), and measured in-memory BullMQ comparison
   bars with explicit durable-mode trade-off footnote.
4. `HomeInstaller` (`home-v2-installer.css`): interactive target switcher
   (`macOS & Linux`, `Linux systemd`, `Windows`, `Sigstore + Pin`), six-point
   supply-chain verification checklist, and an always-dark verified install
   transcript terminal preview.
5. `#quickstart` (`home-v2-quickstart.css`): full three-step Server + language
   and Embedded in Bun quickstart for all eight runtimes backed by
   `docs/src/data/firstJob.ts`, `FirstJobCode.astro`, and
   `HomeDockerQuickstart.astro`.
6. `HomeTrustFooter` (`home-v2-footer.css`): four-column production guarantees
   bar, four dated public GitHub adopters, and the closing CTA band.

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

The `#quickstart` anchor opens with a segmented switch between two
paths, each laid out as three numbered steps joined by a connector line: the
explanation sits in a left column (sticky on wide screens) and the commands and
code on the right. The server path is "Start the server" (Docker or Bun CLI,
explicit loopback TCP/HTTP ports), "Connect your app and worker" with a complete
program for every official SDK (Node.js, Bun, Deno, Python, PHP, Go, Rust and
Elixir) that connects to `127.0.0.1:6789`, adds one job and prints it from the
worker, and "See it work" with the expected worker output. The Bun embedded path
sets `embedded: true` on both clients. The SQLite server example binds to
loopback and explicitly enables persistence; the embedded example describes its
ephemeral default. Every command and program of both paths comes from one
module, `docs/src/data/firstJob.ts` (install command, files and run command per
runtime, plus the Docker and Bun CLI server commands and the health check), and
is rendered by `docs/src/components/FirstJobCode.astro`; `HomeDockerQuickstart.astro`
builds its Docker variants from the same module. `/guide/quickstart/` renders the
same examples at its top, so the header's "Get started" and the homepage's "Run
your first job" lead to identical, tested files, and the README's quickstart
repeats them verbatim. The SDK programs target the released SDK packages
(constructor options, job data access, blocking `run`), except Elixir, which
uses a path dependency on a bunqueue checkout until its Hex release. Every Go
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

`docs/src/components/home/HomeHero.astro` owns the headline ("Background jobs
without Redis. Embed in Bun, or serve any language.", which keeps the primary
keyword in the H1), the MIT link, a single dynamic "New" announcement pill
linking to the latest release blog post (`/${latestRelease.id}/`, selected from
`blog/bunqueue-v*` by semver order), the synced one-click copyable install bar,
the calls to action, the interactive Bun/Node.js/Python/Go code preview card
backed by `docs/src/data/firstJob.ts`, and the four-column facts strip.
`docs/src/components/home/HomeHowItWorks.astro` embeds the interactive 3D
isometric architecture blueprint (`HomeIsoBlueprint.astro`, styled in
`docs/src/styles/home-iso.css` and `docs/src/styles/home-iso-blueprint.css`)
with switchable Standalone Server (`HomeIsoServer.astro`), Embedded in Bun
(`HomeIsoEmbedded.astro`), and Multi-Broker PostgreSQL (`HomeIsoCluster.astro`)
scenes computed via pure 30-degree isometric projection in
`docs/src/lib/iso.ts`, clickable subsystem highlighting, and `HomeLedger.astro`.
`docs/src/components/home/HomeScale.astro` renders three progressive isometric
infrastructure sculptures (`HomeIsoStorage.astro`) for `:memory:`, SQLite WAL,
and multi-broker PostgreSQL alongside BullMQ migration notes.
`docs/src/components/home/HomeCapabilities.astro` provides the interactive
six-pillar capability explorer and the four-stage job lifecycle strip.
`HomeLedger.astro` renders the simulated `orders` queue: five jobs, each
added from one client language and processed by a worker in another, move
through `waiting`, `delayed`, `active`, `retry` and `completed`. The
server-rendered snapshot already shows every state, so it is the picture that
stays when `prefers-reduced-motion: reduce` is set at load; pausing, or turning
reduced motion on while the page is open, freezes the rows in their current
state. Otherwise a small script
advances the rows every 900 ms, fills each active row by its progress, fails
`charge-card` once before its retry, and recycles completed rows with new job
names. It runs only while the ledger is on screen, the tab is visible, reduced
motion is off (re-evaluated when the preference changes) and the viewer has not
pressed the Pause button, which satisfies WCAG 2.2.2 for auto-updating
content. The rows are decorative (`aria-hidden`) and carry `data-nosnippet`, so
simulated job names never appear in search snippets; the caption states that
the data is simulated and stays indexable.

`docs/src/components/home/HomeBenchmarks.astro`, directly below the hero,
presents the bunqueue vs BullMQ on Redis benchmark charts from
`docs/src/data/benchmark-vs-bullmq.json` (generated by
`bench/vs-bullmq/src/export.ts`, never edited by hand), showing in-memory
headline ratios and per-unit comparison charts against BullMQ's faster runtime
for each metric, with links to `/guide/bullmq-benchmark/` for full durable-store
tables. Its styles live in `docs/src/styles/home-benchmarks.css`.

`docs/src/components/home/HomeAcademy.astro`, below `HomeBenchmarks.astro`
(anchor `#academy`), presents
bunqueue Academy, the free video course on the `@bunqueue` YouTube channel: the
60-second overview (episode 00) in a player beside the copy, counters derived
from the episode data (episodes out, total running time, episodes still to
come), calls to action for `/academy/` and the YouTube playlist, a grid of the
released lessons linking to their `/academy/#episode-NN` anchors, and a
"Coming next" row. Its styles live in `docs/src/styles/home-academy.css`.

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
`docs/src/components/academy/GuideEpisode.astro` places an episode under the hero of the
guide it follows (introduction, queue, worker, cron, DLQ and flow overviews) and
renders nothing until that episode has a `videoId`. On `/guide/quickstart/` the
episode follows the first job instead, as "Prefer to watch?", so the first
command is visible without scrolling.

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

`HomeAgents.astro`, below the Academy section (anchor `#agents`), presents the
MCP server's opt-in agent features: the copy with a `claude mcp add` command that
enables toolsets and confirmation, an example confirmation exchange (the agent's
`bunqueue_obliterate_queue` call, the server's impact text, the user's decline and
the `executed: false` refusal, all worded as the server words them), three
columns keyed by the variable that turns each feature on
(`BUNQUEUE_MCP_TOOLSETS`, `BUNQUEUE_MCP_CONFIRM`, `BUNQUEUE_MCP_DECISION_*`) and
the supported decision models (Jev, Clef, Clef-flash, Kev 9B, Laya,
DiffusionGemma Jev, with where each one runs). Its figures (79 tools, 11
toolsets, 1,300 to 4,600 tokens instead of about 16,000, nine guarded tools)
come from `guide/mcp.mdx`; update both together. Its styles live in
`styles/home-agents.css`, whose selectors include `.home-agents` so the
transcript's inline code outranks the site-wide inline-code chip in
`custom.css`.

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

`HomeDashboard.astro`, below the agents section, introduces the separately
released [bunqueue dashboard](https://github.com/egeominotti/bunqueue-dashboard):
the 7:46 full-tour video in the click-to-load player (thumbnail
`public/dashboard/tour-thumbnail.jpg`), the `bunx bunqueue-dashboard` command
with its default ports, four capability rows, and links to `/guide/dashboard/`,
the live demo and the repository. Its styles live in
`styles/home-dashboard.css`, which includes the section's own tablet and phone
breakpoints.

The guide page `guide/dashboard.mdx` opens with the same full-tour video (anchor
`#tour`), then uses `components/DashboardArchitecture.astro`, a diagram of
the browser, the dashboard process (the only node in the brand color) and the
server in the same style as the MCP diagrams: a `.not-content` figure with its
own stylesheet `styles/dashboard-architecture.css` (every class name starts with
`dashd`), two separate wires to the server (`HTTP :6790` from the UI server's
`/api/*` proxy, `TCP :6789` from the control agent's SDK bridges, aligned with a
CSS subgrid), the UI server bridging `/agent/*` to the agent, and the optional
Copilot calling the AI provider from the browser. It is left to right once its
own width reaches 48rem (a container query) and stacked below, and the
`.bq-shot` figure style from `docs-reading.css` for captioned
screenshots; the Overview screenshot is the static WebP
`public/dashboard/overview.webp`, converted from the dashboard repository's own
screenshots. Facts on that page come from the
dashboard repository's README, user guide and known-issues page; recheck them
when the dashboard changes its defaults, ports or fail-closed operations.

`HomeUsedBy.astro`, below the dashboard section, lists public GitHub repositories
that import bunqueue in their own source. Each row names the repository, its
GitHub star count, its purpose and how it uses bunqueue, with no logos or
implied endorsement, and the section links to GitHub's dependents graph. Star
counts are a dated snapshot in the component (rounded down to one decimal in
thousands) and are refreshed by hand; the build makes no GitHub requests. Add a
project only after confirming that its default branch depends on bunqueue.

`HomeDetails.astro` owns capabilities, storage choices, BullMQ migration links
and FAQs. Capabilities follow a job's lifecycle (before it runs, while it runs,
when it fails, after it completes), and each stage reuses the matching state
color from the ledger. Storage is presented as a path from `:memory:` through
SQLite to PostgreSQL. The FAQ answers and JSON-LD share one data source.
`HomeDockerQuickstart.astro` provides the default server setup, with four Linux
base-image variants presented as pill tabs inside step 1, copyable Docker commands, loopback port mappings, a persistent
named volume and an HTTP readiness check. Starlight's Code component supplies
copy controls. The Bun CLI remains available in its own tab. Moving image tags
are identified explicitly; deployment guidance recommends a version or digest.

Homepage styles are scoped through `.bq-home`. `docs/src/styles/home.css`
defines the tokens, including one color per job state for dark and light themes,
the type scale, the two-column hero grid and the facts strip;
`docs/src/styles/home-hero-code.css` styles the quick-install bar and hero code
preview card; `docs/src/styles/home-setup-matrix.css` styles the four-mode
installation and storage matrix (`HomeSetupMatrix.astro`);
`docs/src/styles/home-how.css` styles the blueprint section and ledger wrapper; `docs/src/styles/home-capabilities.css`
styles the six-pillar interactive capability explorer;
`docs/src/styles/home-ledger.css` styles the
simulation; `docs/src/styles/home-benchmarks.css` styles the vs-BullMQ benchmark
section; `docs/src/styles/home-setup.css` covers section intros and shared setup
elements (connection facts, notes, callouts, tabs);
`docs/src/styles/home-quickstart.css` covers the quickstart steps, the segmented
mode switch (`min-height: 44px` tabs), the base-image pills (`min-height: 36px`,
`38px` below `1023px`), the step language tabs (`min-width: 44px`,
`min-height: 42px` below `1023px`), and the expected-output panel;
`docs/src/styles/home-sections.css` covers projects, lifecycle, storage,
migration, FAQ and closing; `docs/src/styles/home-academy.css` covers the
Academy section, `docs/src/styles/home-agents.css` the AI Agents section, and
`docs/src/styles/home-dashboard.css` the dashboard section;
`docs/src/styles/home-responsive.css` holds the tablet and phone layouts.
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
Native Starlight tabs and HTML disclosures provide keyboard interactions;
theme tokens, visible focus states and reduced-motion rules cover both themes.
The two setup choices fit without horizontal scrolling on narrow screens.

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
not repeated and the title stays within search-result width. Meta descriptions
are kept at 160 characters or fewer. The changelog limits its page outline to
release (`##`) headings, which keeps its desktop and mobile tables of contents
small. The `www.bunqueue.dev` to `bunqueue.dev` redirect is a Vercel domain
setting rather than repository configuration and should be permanent (308).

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

`docs/src/components/Header.astro` owns the header links (Academy, AI Agents,
Dashboard and Blog); `docs/src/components/MobileMenuFooter.astro` repeats them
in the mobile drawer, so a new header link belongs in both. Tablet header
navigation is coordinated in `docs/src/styles/docs-navigation.css`: `.header .nav-links`
is hidden in the `50rem`–`63.99rem` band and restored from `64rem` (`64rem`–`72rem`
uses compact header grid tracks and `0.7rem` gaps). "vs BullMQ" lives in the
sidebar's Start Here group and the footer, the simulator in Resources and the
footer, and `llms.txt`, which is for AI tools, in the footer's Docs column next
to the MCP server.

The sidebar (`docs/astro.config.mjs`) is organized for a first-time reader in 11
groups: Start Here (Quick Start first, with a "1 min" badge, then Introduction,
Installation, the video course, Simple Mode, use cases, BullMQ migration,
bunqueue vs BullMQ comparison, Benchmark vs BullMQ (`/guide/bullmq-benchmark/`),
and FAQ), Queue, Worker, Cron, Retries & Flows (Cron & Schedulers, Dead
Letter Queue and Flow Producer as subgroups), Workflow Engine, AI Agents (MCP
server and the agent integrations), SDKs & Integrations, Run in Production,
Examples (the PostgreSQL multi-broker pages as a subgroup), Reference (with
TCP Protocol, Performance and Internals subgroups) and Resources. Blog posts are listed on
`/blog/` only. Regrouping never changes a page's URL; every other new page needs
a sidebar entry. `Header.astro` also loads the
shared navigation, reading and table styles from
`docs-navigation.css`, `docs-reading.css` and `docs-tables.css`. They retain
Starlight's search, sidebar persistence, tab synchronization, mobile drawer,
and active table-of-contents tracking. Reading styles use `data-has-sidebar`
to keep guide typography independent of the homepage's introductory layout.
Language strips retain native scrolling without a permanent fade that masks
the final selected tab; overflowing strips show a thin scrollbar.

`DocsContext.astro` derives breadcrumbs from the current Starlight sidebar
tree and links to the existing Markdown/MDX source route. Blog posts are not in
the sidebar (the sidebar links only the `/blog/` index), so for them it adds a
"Blog" crumb that leads back to the post list. Below 50rem the source link and
the hero eyebrow (which repeats the breadcrumb) are hidden, so the title starts
higher on phones. `PageTitle.astro`
renders the context above standard headings; `MarkdownContent.astro` renders
it before pages with a custom hero. The homepage owns its single visible H1.
Custom hero pages receive a visible `#_top` focus target so the skip link and
overview anchor do not lead into Starlight's hidden title panel.

`docs/src/lib/rehypeTableLabels.ts`, registered as a rehype plugin on the Markdown
processor (MDX inherits it), copies each column header's text onto the cells
below it as `data-label` and gives the table explicit ARIA roles. Below 600px
`docs-tables.css` turns every such table into one card per row: the first cell
and the last one span the card, the cells in between sit two by two, each
printing its column name above its value, and long identifiers wrap, so no
reference table scrolls sideways on a phone; the visually hidden header row and
the roles keep the table announced as a table. Tables with more than 40 rows
(index tables such as the TCP command summary) get roles but no labels, so they
stay tables that scroll sideways rather than a hundred cards.

Paragraphs, lists, block quotes and definition lists in guides are capped at
`66ch` (`--docs-measure: 66ch` in `docs/src/styles/docs-theme.css`), holding
about 70–75 characters of Inter per line; code blocks, tables, asides and
diagrams keep the full column.

`DocsTables.astro` wraps authored tables in scroll regions without changing
their table semantics. Only overflowing regions become focusable landmarks,
with a label derived from their nearest preceding heading. A ResizeObserver
updates this state when the viewport or a tab changes and disconnects before
Astro page swaps. CSS retains scrolling when JavaScript is unavailable.

Introduction and installation copy explicitly separate the Bun engine from
client runtimes and link new readers to the server/embedded setup choices.
Verify shared changes on guide, SDK, API and blog pages in both themes, with
keyboard navigation, wide tables, search, and a narrow mobile viewport.

`docs/src/styles/custom.css` is the site-wide stylesheet registered as Starlight
`customCss`. Besides the theme tokens and Starlight overrides (including the
`--sl-menu-button-size` 40px menu toggle, 40px brand-logo touch target, and
opaque frosted `mobile-starlight-toc nav` bar so headings and prose do not bleed
through while scrolling), it holds the
`bq-*` primitives that authored pages and scripts use directly: the page hero
and wrapper, the `bq-diag-*` diagrams (stacking `.bq-diag-flow` vertically below
`30rem`), scrollable `.bq-figure` inline SVG figures (`overflow-x: auto`,
`min-width: 580px` on `> svg` below `42rem`, sticky `<figcaption>`), cards and
bar charts, blog cards (wrapping `.bq-post-meta` below `38rem`), the
`bq-cl-*` changelog feed (with `.not-content` stats/controls wrappers and
bordered `36px`-min-height, single-line `.bq-cl-types` filter pills) built by
`docs/public/bq-changelog.js`, the tooltip layer of
`docs/public/bq-inter.js`, the `bq-sim-*` workflow simulations and the
`hp-code-window` terminal frame of the workflow guides. The rules of earlier
homepage designs (the bento, stats, mode, feature and call-to-action sections
of the `hp-*` landing page with its `sc-*` syntax colors, the hero grid and
benchmark card, the first queue simulator's lanes, the step list, and the
terminal, language, trust and vs-BullMQ cards) were removed once no page,
component or script referenced their classes. Before deleting a rule as unused,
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
  full-text and sitemap URL sets with the content tree, detects duplicates and
  stale curated links, proves every raw executable source is inlined, checks
  multi-broker reading order, and verifies the robots discovery pointers.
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
- Interactive 3D isometric architecture diagrams built with `docs/src/lib/iso.ts`
  live under `docs/src/components/home/` (`HomeIsoBlueprint`, `HomeIsoServer`,
  `HomeIsoEmbedded`, `HomeIsoCluster`, `HomeIsoStorage`, and the top-of-homepage
  `HomeWorkflowBanner` with `docs/src/styles/home-workflow.css`) and under
  `docs/src/components/workflow/` (`WorkflowIsoFrame` + `WorkflowIsoArchitecture`,
  `WorkflowIsoPipeline`, `WorkflowIsoControlFlow`, `WorkflowIsoSaga`,
  `WorkflowIsoDurability`, `WorkflowIsoApproval`, and `WorkflowIsoLifecycle`,
  styled by `docs/src/styles/workflow-iso.css` for dark and light themes on all
  seven `/guide/workflow/*` MDX pages).
