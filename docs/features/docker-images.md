# Docker images

> **Source:** `Dockerfile`, `Dockerfile.dockerignore`, `.dockerignore`, `.github/workflows/ci.yml`, `scripts/test-docker-image.ts`

## Variants and build inputs

The production Dockerfile selects `VARIANT=alpine` by default. Supported values
are `alpine`, `debian`, `slim`, and `distroless`; an invalid value fails the build.
Alpine 3.22 uses musl. Debian 13, Debian 13 slim, and distroless
`cc-debian13:nonroot` use glibc. The cc base supplies the C++ runtime required by
the executable. All bases include CA certificates and required runtime libraries.

The builder uses Bun 1.4.5 on the build host's architecture, installs the frozen
lockfile with lifecycle scripts disabled, type-checks `src` (`bun check
--no-script`; the image holds no test tree), and cross-compiles for
Docker's target architecture using `--compile --minify`. Only amd64 and arm64
are accepted. The musl target is selected only for Alpine. The final stage copies
the compiled executable and an empty owned data directory. It never copies the
builder's Bun runtime, source, manifests, or node_modules. The Dockerfile-specific
ignore allowlist admits only the Dockerfile, package manifest, lockfile,
TypeScript config, and source tree.

BuildKit prefers `<Dockerfile>.dockerignore` over the `.dockerignore` at the root
of the build context, so `Dockerfile`, `Dockerfile.test` and `Dockerfile.sdk-test`
each build from their own allow-list and never read the root `.dockerignore`.
That generic deny-list applies only to a build from the repository root whose
Dockerfile has no ignore file of its own: today
`examples/postgres-multibroker/client.Dockerfile`, built by that example's
`compose.yaml` with `context: ../..`. It keeps `node_modules`, `dist`, local
data, `docs/` and `.github/` out of that context.

All images run as numeric UID/GID `1001:1001`, expose TCP 6789 and HTTP 6790,
and persist SQLite at `/app/data/bunqueue.db`. Named volumes inherit the data
directory ownership. Operators must set matching ownership on bind mounts.
The JSON-form probe invokes `/app/bunqueue healthcheck`; see [CLI](./cli.md).
Distroless contains neither a shell nor a package manager. Alpine has a `kill`
binary (busybox); Debian 13 and slim have only the shell builtin.

The images declare no stop signal. Docker therefore records any
`docker kill -s <signal>`, including `docker kill -s HUP` (the TLS certificate
reload, see [Security: TLS, Auth, CORS](./security-tls-auth.md)), as a manual stop:
the container keeps running, but the restart policy does not restart it after its
next exit. A reload that keeps the policy is sent from inside the container
(`docker exec <c> kill -HUP 1` on Alpine, `docker exec <c> sh -c 'kill -HUP 1'` on
Debian 13 and slim), or the container is run with `--stop-signal SIGTERM` (Compose
`stop_signal: SIGTERM`), a runtime setting that works on every variant and is the
only option on distroless. That setting also stops counting `docker kill -s <signal>`
with any signal other than `SIGTERM`/`SIGKILL` (for example `INT`) as a manual stop,
so `--restart always`/`unless-stopped` would start such a container again. Declaring
a stop signal in the image would change that for every user, so the images do not.

## Validation and publication

The CI Docker test matrix builds all four variants on native `ubuntu-latest`
amd64 and `ubuntu-24.04-arm` arm64 runners, after the quality and binary gates.
It deliberately omits GitHub Actions BuildKit `mode=max` cache exports
(`cache-to`/`cache-from: type=gha`) so each native candidate builds directly from
upstream base images without spending more time uploading BuildKit layers than
compiling or evicting other CI caches. The downstream `release` job compresses
all eight standalone binary archives in parallel (reaping every subshell before
checking exit status) prior to computing `SHA256SUMS`, attesting, and creating
the GitHub release.
Each candidate is loaded into Docker and exercised with `test-docker-image.ts`:
offline network, non-root user, custom HTTP port, authenticated TCP, rejected
unauthenticated access, PUSH/PULL/ACK, two container replacements sharing only a
fresh named volume, persisted completion result, failing health endpoint, and
absence of build dependencies. Logs and image/container metadata are written
under ignored `artifacts/docker-images/`. Cleanup removes the container and volume.

Successful candidates are exported as image archives. Only after all eight
native checks pass does the publication matrix load those exact archives,
push full-SHA/variant/architecture tags to GHCR, and assemble a two-platform
full-SHA/variant index there. Docker Hub receives a copy of that completed index.
No rebuild occurs between the smoke test and publication.
Both registries expose version/variant and moving variant tags. Unsuffixed version
and latest aliases select Alpine only. Build references stay on GHCR; Docker Hub
contains no commit, timestamp, or architecture-only staging tags. The workflow
does not generate timestamp tags in either registry.

### Release source commit

The version gate outputs `source_sha`, the one commit every image, binary, npm
tarball, and GitHub release of a run is built from. For a new version it is the
pushed commit (`GITHUB_SHA`). When the release tag `v<version>` already exists
(a manual rebuild or npm publication), it is the tag's commit: the gate lists
`refs/tags/v<version>` and its peeled `^{}` ref with `git ls-remote`, prefers
the peeled commit of an annotated tag, fetches that commit, and fails unless
its `package.json` version equals the requested version. An unresolvable or
non-40-hex result also fails. The build, image test, publication, `npm-pack`, and
release jobs all check out `source_sha` (the `npm` publish job deliberately checks out
no code and publishes the tarball produced by `npm-pack`); the binary build additionally asserts
`git rev-parse HEAD` and the package version, because an empty checkout ref
would silently fall back to the triggering commit. The quality gate still tests
the triggering commit; on a rebuild, the tagged commit was gated when released.

The image test build applies the OCI labels
`org.opencontainers.image.revision=<source_sha>`,
`org.opencontainers.image.version=<version>`, and
`org.opencontainers.image.source=<repository URL>`. A step inspects the loaded
candidate and fails unless the revision and version labels match before the
tested archive is exported. GHCR staging tags and the full-SHA index are named
after `source_sha`, not the dispatching commit. The GitHub release action sets
`target_commitish` to `source_sha`, so a commit landing on main during the
pipeline cannot move the new tag.

After publishing, two jobs sign each variant with keyless Sigstore attestations
(`actions/attest`, GitHub artifact attestations). Neither the release nor npm
depends on them, so a signing failure (for example a Sigstore outage) never
blocks a release; re-run them on their own within the 7-day artifact retention
and before any rebuild of the same version.
`docker-sbom` (`contents: read`, `packages: read`, no signing credential)
resolves the multi-platform index digest on GHCR (`<source_sha>-<variant>`) and
Docker Hub (`<version>-<variant>`), fails on anything that is not a `sha256:`
digest, and has Syft (`anchore/sbom-action`) generate a CycloneDX SBOM of the
GHCR digest for the runner's platform (linux/amd64). `docker-attest`
(`contents: read`, `packages: write`, `id-token: write`, `attestations: write`) checks out nothing and only signs:
SLSA build provenance for both digests, with the GHCR attestation also pushed
next to the image for admission controllers, and the SBOM attested to the same
GHCR digest. Artifact storage records are disabled because they exist only for
organization-owned repositories. Provenance records the triggering commit, so a
rebuild of an already released version (`source_sha` differs from `github.sha`)
is published unsigned rather than with a misleading attestation. Consumers
verify with
`gh attestation verify oci://ghcr.io/egeominotti/bunqueue:<version> --repo egeominotti/bunqueue`
(add `--predicate-type https://cyclonedx.org/bom` for the SBOM).
`test/release-attestations-workflow.test.ts` locks this.

Normal pushes publish only new package versions. A manual CI run on main with
`rebuild_docker=true` repeats all quality, binary, and image gates and republishes
Docker images for the current package version from its existing tag's commit,
without changing its GitHub release or tag.
Use digests when image immutability across base-image refreshes is required.
Docker publication does not publish npm packages.
An additional explicit `npm_version` manual input requests the separately gated
root npm package publication after every Docker variant succeeds. Supplying
`npm_version` also sets `REBUILD_DOCKER=true` (triggering the Docker rebuild and
publish jobs), requires `source_sha` to match `github.sha` (so npm provenance
attests the tagged release commit), and requires the version to match the
current package version and be absent from npm. Git tag lookup failures stop
the version gate; only Git's exit status 2 means the release tag does not exist.

A rebuild runs the current workflow definition against the tagged tree. A tag
that predates newer build inputs fails loudly instead of publishing something
else: the image test first requires `ARG VARIANT=`, the `FROM ${VARIANT}-base`
stage, and `scripts/test-docker-image.ts` in the checked-out tree. For example,
`v2.9.5` (single Alpine Dockerfile, no image test) cannot be rebuilt by this
workflow; without the preflight, BuildKit would ignore the unused `VARIANT`
argument and publish one image under four variant names.

All third-party actions are pinned to full commit SHAs with the resolved release
in a trailing comment; see [Testing](../testing.md#ci).
