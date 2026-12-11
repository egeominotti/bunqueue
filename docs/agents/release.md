# Releases, Publishing and Release Posts (agents)

Release procedure and guardrails for coding agents. Mandatory authorization rules stay in [`CLAUDE.md`](../../CLAUDE.md) and [`AGENTS.md`](../../AGENTS.md). Index: [docs/agents/README.md](./README.md).

## Release actions need explicit authorization

Version bumps and package publication are separate release actions. Perform either only when the user explicitly requests it; permission to commit or push, a work item, or a handoff never authorizes a version bump or publication. Never publish from a local machine: npm packages are published only by CI release jobs through npm trusted publishing (OIDC).

## Release checklist

Track each release as one item in [`feature_list.json`](../../feature_list.json) (listing it does not authorize any step):

1. **Bump version & regenerate API docs:** set root `package.json` version (only on explicit request), then run `bun run docs:api` ([Release integration](../generated-api-reference.md#release-integration)).

   **Run `docs:api` from a full clone, never a git worktree.** TypeDoc looks for a `.git` directory and GitHub `origin`; in a worktree (`.git` file) or local-path `origin`, it silently drops all "Defined in" GitHub source links. From a worktree `$WT` with full repo `$MAIN` and temp dir `$CLONE`:

   ```bash
   git clone -q --shared --no-checkout "$MAIN/.git" "$CLONE"
   cd "$CLONE"
   git checkout -q "$(git -C "$WT" rev-parse HEAD)"
   git remote set-url origin https://github.com/egeominotti/bunqueue.git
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

2. **Date changelog:** update `docs/src/content/docs/changelog.md` with `## [X.Y.Z] - YYYY-MM-DD`.
3. **Align pinned Docker tags:** update `README.md` and `docs/src/content/docs/guide/{deployment.mdx,env-vars.md,installation.mdx,server.md}` (`test/docs-docker-tags-version.test.ts` fails on drift).
4. **Write release post:** generate and hand-write the release post ([Release blog posts](#release-blog-posts)).
5. **Run all candidate gates:** `bun run test:sandbox`, `bun run test:sandbox:sdk` (if `sdk/` changed), fresh disposable Proxmox Debian 13 KVM VM ([docs/testing.md](../testing.md#proxmox-debian-13-vm-isolation)), and skeptic `PASS`.
6. **Push & verify end-to-end (explicit authorization required):** CI's version gate tags, publishes GitHub release, and pushes Docker images ([Publishing](#publishing)). Watch CI (`ci-watch.sh`), confirm quality + version gates passed, tag points to the release commit, GitHub release and Docker images exist. For npm, trigger `workflow_dispatch` on `ci.yml` (`main`) with `npm_version` (only on user request; user approves the `npm` environment gate) and verify against `https://registry.npmjs.org/bunqueue/X.Y.Z` (not cached `npm view`). Verification commands: [`bunqueue-releasing` skill](../../.agents/skills/bunqueue-releasing/SKILL.md#the-release-is-not-done-until-it-is-verified).
7. **Post-publish refresh:** run `bun docs/scripts/generate-release-posts.ts --refresh` and update install box and contributors.

## Publishing

npm packages (`bunqueue` via `ci.yml`, `bunqueue-client` via `sdk-release.yml`) publish exclusively from GitHub Actions via **npm trusted publishing** (OIDC, environment `npm`) with provenance attestation and zero long-lived `NPM_TOKEN`. Bun builds and packs the tarball; npm CLI (`>= 11.5.1`) dry-runs and publishes that exact tarball. Never run `bun publish` or `npm publish` locally.

The root tarball contents are controlled solely by `package.json`'s `files` allow-list (`dist/**/*.js`, `dist/**/*.d.ts`, `!dist/bunqueue`, `!dist/benchmark/**`, `README.md`, `LICENSE`, `DISCLAIMER.md`, `package.json`; no `.npmignore`). Always use the `/**` form for directory negations (`!dist/benchmark/**`) so `bun pm pack` and `npm pack` agree (locked by `test/package-files-pack.test.ts`).

## Release blog posts

Every release includes a hand-written blog post at `/blog/bunqueue-vX-Y-Z/` in the release-preparation commit:

1. Run `bun docs/scripts/generate-release-posts.ts` to scaffold `docs/src/content/docs/blog/bunqueue-vX-Y-Z.md` from dated changelog entries.
2. Rewrite the draft by hand matching the structure and plain engineering voice of `bun.com/blog/bun-v1.4.3` (and align the dated changelog section):
   - 1-2 sentence plain intro (zero marketing hype, AI-slop phrases, em-dashes, or en-dashes);
   - `#### To install bunqueue vX.Y.Z` (`curl`, `powershell` via `$env:BUNQUEUE_VERSION`, `bun`, `npm`, `docker`) and `#### To upgrade bunqueue`;
   - One headline `##` section with `###` subsections, concrete tables/code snippets, and click-to-zoom `.bqd.not-content.k8s-iso` diagrams ([documentation-tooling.md](../features/documentation-tooling.md));
   - Subsystem `## New in ...` sections + `## Other improvements`;
   - `## Bugfixes` grouped by subsystem with `- Fixed:` 1-2 sentence bullets;
   - `## Before you upgrade` (mirroring `Upgrade notes`), `## Thanks to N contributors!`, and link to previous release. Use only verified facts and measurements.
3. Remove the `<!-- Generated from changelog.md ... -->` marker so the generator will not overwrite the hand-written post.
4. After publication, run `bun docs/scripts/generate-release-posts.ts --refresh` (updates `docs/src/data/releaseMeta.json`) and refresh the install box and contributors.

CI runs `generate-release-posts.ts --check` and fails on stale or missing posts.
