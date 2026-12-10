# Releases, Publishing and Release Posts (agents)

Releases, publishing and release posts. Three sections are moved verbatim from the
root `CLAUDE.md`: [Release actions need explicit authorization](#release-actions-need-explicit-authorization)
(its paragraph, under a new heading), [Publishing](#publishing) and
[Release blog posts](#release-blog-posts) (which `AGENTS.md` carried word for word as
well). This introduction and the [Release checklist](#release-checklist) are new.
The rules themselves stay in [`CLAUDE.md`](../../CLAUDE.md) and
[`AGENTS.md`](../../AGENTS.md): a version bump and a package publication happen only
when the user explicitly requests them, permission to commit or push authorizes
neither, a work item or a handoff authorizes nothing, and nothing is ever published
from a local machine. Index: [docs/agents/README.md](./README.md).

## Release actions need explicit authorization

Version bumps and package publication are separate release actions. Perform
either one only when the user explicitly requests it; permission to commit or
push does not authorize a version change or package publication. Never publish
from a local machine: npm packages are published only by the CI release jobs
through npm trusted publishing (see Publishing below).

## Release checklist

New: derived from the release-preparation commit of 2.9.21 (`2d617fd3`), the
release-post rules below and `docs/generated-api-reference.md`. A release is one
work item in [`feature_list.json`](../../feature_list.json) (for example
`release-2.9.22`); listing it there does not authorize any step below.

1. Set the root `package.json` version (only on the user's explicit request), then
   run `bun run docs:api` so the generated API reference (`/reference/`) matches
   the new version ([Release integration](../generated-api-reference.md#release-integration)).

   **Run `docs:api` from a full clone, never from a git worktree.** TypeDoc
   (0.28.20) looks for a repository only where `.git` is a directory. In a
   worktree `.git` is a file, so TypeDoc finds no repository and silently drops
   every "Defined in" GitHub source link: for 2.9.22, 259 changed files instead
   of 64. A clone whose `origin` is a local path loses the links the same way,
   so the clone's `origin` must be the GitHub URL. The procedure used for
   2.9.22, with `WT` the release worktree, `MAIN` a checkout whose `.git` is a
   directory, and `CLONE` a new directory outside the worktree:

   ```bash
   git clone -q --shared --no-checkout "$MAIN/.git" "$CLONE"  # shares objects, writes nothing to MAIN
   cd "$CLONE"
   git checkout -q "$(git -C "$WT" rev-parse HEAD)"
   git remote set-url origin https://github.com/egeominotti/bunqueue.git
   # Bring over the worktree's uncommitted changes to what TypeDoc reads
   # (and copy any new untracked file under src/ by hand).
   for f in $(git -C "$WT" diff --name-only HEAD -- package.json src typedoc.json \
     tsconfig.json tsconfig.typedoc.json scripts/build-api-reference.ts docs/typedoc-theme.css); do
     cp "$WT/$f" "$f"
   done
   ln -s "$WT/node_modules" node_modules
   bun run docs:api
   git diff -U0 -- docs/public/reference | grep '^+' | grep -c 'Defined in [^<]'  # must print 0
   rsync -a --delete docs/public/reference/ "$WT/docs/public/reference/"
   cp docs/src/data/apiVersions.json "$WT/docs/src/data/apiVersions.json"
   diff -rq docs/public/reference "$WT/docs/public/reference"  # must print nothing
   cd "$WT" && bun run check:docs-data && rm -rf "$CLONE"
   ```

2. Date the release's changelog section in `docs/src/content/docs/changelog.md`
   (`## [X.Y.Z] - YYYY-MM-DD`).
3. Align the pinned Docker image references with the new version in `README.md`
   and the deployment, environment-variable, installation and server guides
   (`docs/src/content/docs/guide/{deployment.mdx,env-vars.md,installation.mdx,server.md}`);
   `test/docs-docker-tags-version.test.ts` fails while one still names the
   previous version.
4. Generate and hand-write the release post ([Release blog posts](#release-blog-posts)).
5. Run the gates on the final candidate: `bun run test:sandbox`,
   `bun run test:sandbox:sdk` when `sdk/` changed since the previous release, the
   fresh Ubuntu 24.04 and Debian 13 OrbStack Machines of
   [docs/testing.md](../testing.md#orbstack-machine-isolation), and a skeptic `PASS`.
6. Push to `main` only with the user's explicit authorization; CI's version gate
   tags, releases and publishes ([Publishing](#publishing)). Then verify, because
   the release is not done until every part is: watch the push run to its end
   (`ci-watch.sh` of the `bunqueue-running-gates` skill) and check that the quality
   gate and the version gate passed (a failed quality gate skips the version gate and
   releases nothing), that the tag names the release commit, that the GitHub release
   is published, and that the Docker images exist. npm is a second run: a
   `workflow_dispatch` of `ci.yml` on `main` with `npm_version` set to the version,
   started only on the user's request, whose publish job waits for the required
   reviewer of the `npm` environment. That approval is the user's. Verify npm with
   the registry (`https://registry.npmjs.org/bunqueue/X.Y.Z`), not with `npm view`,
   which can answer from its cache. The commands are in the
   [`bunqueue-releasing` skill](../../.agents/skills/bunqueue-releasing/SKILL.md#the-release-is-not-done-until-it-is-verified).
7. After publication, run `bun docs/scripts/generate-release-posts.ts --refresh` and
   update the post's install box and contributors.

## Publishing

npm packages (`bunqueue` from `ci.yml`, `bunqueue-client` from
`sdk-release.yml`) are published only by GitHub Actions through **npm trusted
publishing** (OIDC, GitHub environment `npm`), with a provenance attestation and
no long-lived npm token. Bun installs, builds and packs the tarball; the npm CLI
(>= 11.5.1) dry-runs and publishes exactly that tarball, because Bun's publisher
has no OIDC or provenance support. Never run `bun publish` or `npm publish`
locally, and never reintroduce an `NPM_TOKEN` secret.

What the root tarball contains is decided only by the `files` allow-list of
`package.json` (the compiled `dist/**/*.js` and `dist/**/*.d.ts`, excluding
`!dist/bunqueue` and `!dist/benchmark/**`, plus `README.md`, `LICENSE`,
`DISCLAIMER.md`, and `package.json` itself). There is no
`.npmignore`: with a `files` list neither `bun pm pack` nor `npm pack` applies
one at the package root, so the one that existed changed nothing and was removed.
A directory negation in `files` needs the `/**` form (`!dist/benchmark/**`):
`bun pm pack` 1.4.4, which CI packs with, ignores a bare `!dist/benchmark` that npm
honors; `test/package-files-pack.test.ts` packs the real `files` list with probe
files under `dist/benchmark/` to keep the two tools in agreement.

## Release blog posts

Every release gets a professional blog post at
`/blog/bunqueue-vX-Y-Z/`, in the style of Bun's release posts (bun.com/blog).
The release-preparation commit (the one that dates the changelog section) must
include it:

1. Run `bun docs/scripts/generate-release-posts.ts`. It writes a draft post for
   every dated changelog section (`docs/src/content/docs/blog/bunqueue-vX-Y-Z.md`)
   with the install/upgrade box, feature sections, bugfixes and contributors.
2. Rewrite the new release's draft by hand into a crisp engineering article matching
   the exact structure and voice of Bun's release posts (such as
   `https://bun.com/blog/bun-v1.4.3`), and apply the same clean structure to the
   dated section in `docs/src/content/docs/changelog.md`:
   - Short plain intro (1-2 sentences, zero marketing hype or AI-slop phrases, zero
     em-dashes or en-dashes);
   - `#### To install bunqueue vX.Y.Z` (`curl`, `powershell` via `$env:BUNQUEUE_VERSION`,
     `bun`, `npm`, `docker`) and `#### To upgrade bunqueue`;
   - One headline `##` section with `###` subsections, concrete before/after tables
     or runnable code snippets, and readable click-to-zoom `.bqd.not-content.k8s-iso`
     2.5D isometric diagrams (`docs/features/documentation-tooling.md`);
   - Subsystem `## New in ...` sections with short `###` entries (1-2 plain sentences
     plus runnable code where useful), followed by `## Other improvements`;
   - `## Bugfixes` grouped by subsystem (`### Core & memory`, `### PostgreSQL HA`,
     `### Workers & TCP client`, `### Workflows`, `### TypeScript SDK`, etc.) where
     every bullet starts with `- Fixed:` in 1-2 plain sentences (no 20-file path walls);
   - `## Before you upgrade` (mirroring every behavior change in changelog `Upgrade notes`),
     `## Thanks to N contributors!`, and the link to the previous release.
   Every fact and figure must come from the changelog or real measurements; never invent
   numbers, quotes or features.
3. Delete the `<!-- Generated from changelog.md ... -->` marker from the
   rewritten post. The generator never overwrites a post without the marker.
4. After the release is tagged and published, run
   `bun docs/scripts/generate-release-posts.ts --refresh` (contributors, npm,
   Docker and GitHub release data in `docs/src/data/releaseMeta.json`), then
   regenerate and update the hand-written post's install box and contributors.

CI runs `generate-release-posts.ts --check`: a stale or missing post fails the
docs job. The GitHub release body links to the post, the blog index and RSS
list it, and the home page announces the newest release post.
