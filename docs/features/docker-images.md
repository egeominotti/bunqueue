# Docker Images

> **Category:** Packaging & CI · **Source:** `Dockerfile`, `Dockerfile.dockerignore`, `.dockerignore`, `.github/workflows/ci.yml`, `scripts/test-docker-image.ts`

## Variants & Build Inputs

`Dockerfile` supports four `VARIANT` values (default `alpine`; unknown values fail the build):

| Variant | Base / Libc | Shell / `kill` binary |
| --- | --- | --- |
| `alpine` (default) | Alpine 3.22 (musl) | BusyBox shell + `kill` binary |
| `debian` | Debian 13 (glibc) | Shell + `kill` builtin only |
| `slim` | Debian 13 slim (glibc) | Shell + `kill` builtin only |
| `distroless` | `cc-debian13:nonroot` (glibc + C++ runtime) | No shell, no package manager |

- **Builder:** Bun 1.5.0 native per-variant builder (`oven/bun:1.5.0-alpine` for `alpine`/musl, `oven/bun:1.5.0` for `debian`/`slim`/`distroless`/glibc), `bun install --frozen-lockfile --ignore-scripts`, `bun check --no-script` on `src`, native AOT compilation via `bun compile --aot-allow-code-from-disk --compile-autoload-dotenv` (preserves dynamic `bunqueue.config.*` imports and `.env` autoloading; `--aot` does not cross-compile, matching CI's native `amd64`/`arm64` runners). Final image copies only `/app/bunqueue` and an empty owned `/app/data` directory (no Bun runtime, source, or `node_modules`).
- **Context ignores:** BuildKit uses `<Dockerfile>.dockerignore` allow-lists for `Dockerfile`, `Dockerfile.test`, and `Dockerfile.sdk-test`. Root `.dockerignore` applies only to builds without their own file (e.g., `examples/postgres-multibroker/client.Dockerfile`).
- **Runtime defaults:** numeric UID/GID `1001:1001`, ports `6789` (TCP) and `6790` (HTTP), SQLite at `/app/data/bunqueue.db`, JSON healthcheck `["/app/bunqueue", "healthcheck"]` (see [CLI](./cli.md)). Bind mounts require matching `1001:1001` ownership.
- **Signals & SIGHUP TLS reload:** images intentionally declare no `STOPSIGNAL`, so `docker kill -s HUP` marks the container as manually stopped and suppresses restart policies after its next exit. Preserve restart policies either by signaling inside the container (`docker exec <c> kill -HUP 1` on Alpine; `docker exec <c> sh -c 'kill -HUP 1'` on Debian/slim) or by running with `--stop-signal SIGTERM` (Compose `stop_signal: SIGTERM`, required on `distroless`). See [Security: TLS, Auth, CORS](./security-tls-auth.md).

## CI Validation & Publication

- **Native build & smoke matrix:** builds all 4 variants on native `ubuntu-latest` (amd64) and `ubuntu-24.04-arm` (arm64) runners in parallel with binary builds immediately after `version-gate`, intentionally without GHA `mode=max` cache export. `scripts/test-docker-image.ts` tests each loaded archive offline: non-root user, custom HTTP port, TCP auth & rejection, `PUSH`/`PULL`/`ACK`, volume persistence across two container replacements, failing health probe, and absence of build artifacts (logs under `artifacts/docker-images/`).
- **Exact-archive publication:** only after all 8 checks pass are the exported archives published without rebuild to GHCR (`<source_sha>-<variant>-<arch>` staging -> two-platform `<source_sha>-<variant>` index) and copied to Docker Hub. Both registries publish version/variant and moving variant tags (`latest` and unsuffixed version alias `alpine` only); Docker Hub receives no commit, arch-only, or timestamp tags.
- **Release binaries:** the `release` job compresses all 8 standalone archives in parallel before computing `SHA256SUMS`, attesting, and creating the GitHub release.

## Provenance (`source_sha`), Attestations & Rebuilds

- **Single source commit (`source_sha`):** the version gate resolves `GITHUB_SHA` for new releases, or the peeled `v<version>` tag commit (`git ls-remote`, preferring `^{}`) for manual rebuilds / `npm_version`, failing unless its `package.json` matches the requested version. All downstream build/publish/`npm-pack`/release jobs check out `source_sha` (the `npm` publish job checks out no code and publishes the packed tarball), verify OCI labels (`revision`, `version`, `source`) before exporting archives, and set release `target_commitish` to `source_sha`.
- **Keyless Sigstore attestations (non-blocking):** `docker-sbom` resolves GHCR and Docker Hub multi-arch `sha256:` digests and generates a CycloneDX SBOM via Syft (`linux/amd64`); `docker-attest` signs SLSA build provenance for both digests and attests the SBOM on GHCR (skipping signing when `source_sha != github.sha` so rebuilds never emit misleading provenance). Locked by `test/release-attestations-workflow.test.ts`. Verify with:
  ```bash
  gh attestation verify oci://ghcr.io/egeominotti/bunqueue:<version> --repo egeominotti/bunqueue
  ```
- **Manual dispatches:** `rebuild_docker=true` re-runs all gates and republishes images from the existing tag without altering GitHub releases or npm. `npm_version` requires `source_sha == github.sha`, matches `package.json`, and fails if already published on npm; when `rebuild_docker=false` and the tag already exists, it skips redundant binary and Docker rebuilds after fail-closed verification that all 4 multi-arch GHCR manifests exist for `source_sha`. Preflight asserts `ARG VARIANT=`, `FROM ${VARIANT}-base`, and `scripts/test-docker-image.ts` exist on the checked-out tag.
- All third-party GitHub Actions are pinned to full commit SHAs; see [Testing](../testing.md#ci).

## Related Docs

- [CLI](./cli.md) · [Security: TLS, Auth, CORS](./security-tls-auth.md) · [Releases](../agents/release.md) · [Testing](../testing.md)
