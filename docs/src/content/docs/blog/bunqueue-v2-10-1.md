---
title: "bunqueue v2.10.1"
description: "Security hardening across IP-pinned MCP and webhook SSRF, pre-auth MessagePack and TCP, HTTP/WS CSRF/CORS, Cloud, S3, CLI, and bunqueue-client 0.3.1."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/bunqueue-v2-10-1.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-12-18"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · release</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue <em>v2.10.1</em></h1>
  <p class="bq-hero-sub">Full-surface security hardening across shared IP-pinned SSRF protection for MCP HTTP handlers and webhooks, pre-auth MessagePack slot accounting, TCP connection caps and lockouts, HTTP/WS Origin CSRF/CSWSH and spec-compliant CORS, rightmost <code>X-Forwarded-For</code>, recursive Cloud redaction with <code>X-Signature-V2</code>, bounded 4 GiB S3 restore gunzip, CLI updater and CWD config guards, and <code>bunqueue-client@0.3.1</code>.</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

bunqueue v2.10.1 ships 6 commits since v2.10.0 (paired with `bunqueue-client@0.3.1`) with zero database schema migrations (SQLite stays on `v41`, PostgreSQL stays on `v31`, Workflow SQLite stays on `v3`, Workflow PostgreSQL stays on `v2`) and full TCP wire compatibility with `bunqueue-client@0.3.0`. Every tightened HTTP, TCP, MCP, Cloud, S3, CLI, and SDK validation rule is listed in [Before you upgrade](#before-you-upgrade).

#### To install bunqueue v2.10.1

```bash title="curl"
curl -fsSL https://bunqueue.dev/install.sh | sh -s -- --version 2.10.1
```

```powershell title="powershell"
$env:BUNQUEUE_VERSION="2.10.1"; irm https://bunqueue.dev/install.ps1 | iex
```

```bash title="bun"
bun add bunqueue@2.10.1
```

```bash title="npm"
npm install bunqueue@2.10.1
```

```bash title="docker"
TAG=2.10.1
docker run -p 6789:6789 -p 6790:6790 ghcr.io/egeominotti/bunqueue:$TAG
```

#### To upgrade bunqueue

```bash
bunqueue update
```

## Full-surface security hardening across MCP, transports, Cloud, and SDKs

### IP-pinned SSRF protection for MCP HTTP handlers and webhooks

Both `WebhookManager` and MCP `HttpHandlerRegistry` now share a single IP-pinned `node:http`/`node:https` request path (`agent: false`). Non-`http:`/`https:` schemes (including `file://`) are blocked unconditionally even when private-URL checks are disabled, all resolved DNS addresses are checked fail-closed (rejecting empty DNS answers and unparseable IP strings), sockets pin their connection directly to the validated IP while preserving `Host` and TLS SNI to eliminate DNS rebinding TOCTOU, and all 3xx redirects are rejected without retrying (`Redirect blocked for SSRF protection`).

MCP HTTP handlers enforce `<= 64` active queues, `<= 1 MiB` response bodies, `<= 32` custom headers (`<= 256`-char RFC 7230 names, `<= 4,096`-char values without `\r`/`\n`/`\0`, forbidden hop-by-hop headers), and `<= 1,000` spans in `bunqueue_get_jobs`. `bunqueue_list_handlers` now scrubs URL credentials, query strings, and fragments, replaces header values with `'[REDACTED]'`, and omits `body`. MCP Streamable HTTP defers `server.timeout(req, 0)` until after session lookup or `initialize` JSON parsing.

```bash
# Local dev/test opt-out for MCP HTTP handlers targeting loopback or private IPs
# (http:/https: scheme enforcement and 3xx redirect blocking stay active)
BUNQUEUE_MCP_ALLOW_PRIVATE_URLS=true bunqueue-mcp
```

### Pre-auth MessagePack and TCP DoS defenses

Native server decoders, TCP span decoders, validators, and `bunqueue-client@0.3.1` now track cumulative declared container elements (`pending + needed <= remainingBytes`) and cap upfront array pre-allocation at `1,024` entries so small pre-auth frames cannot trigger gigabyte allocation bombs while larger valid arrays grow dynamically.

| Defense Layer | Knob / Rule | Default / Ceiling | Behavior |
| --- | --- | ---: | --- |
| TCP concurrent connections | `TCP_MAX_CONNECTIONS` | `10,000` (`>= 1`) | Rejects excess sockets; invalid or `< 1` throws at startup |
| TCP pre-auth handshake | `TCP_AUTH_TIMEOUT_MS` | `15,000 ms` (`0` disables) | Non-resettable deadline from socket open until `Auth` |
| TCP auth lockout & close | Failed `Auth` attempts | `5` attempts / `500 ms` | Closes socket after 5 failures with `500 ms` terminate fallback |
| TCP pre-auth rate limit | Peer-IP key | `preauth:<ip>` | Reconnecting from the same IP no longer resets pre-auth quotas |
| TCP slowloris stall timer | `TCP_IDLE_TIMEOUT_MS` | `60,000 ms` | Resets only when a complete frame finishes; drips cannot extend it |
| Queue-name validation | Centralized `validateQueueName` | `64` TCP/WS commands | Enforces `1..256` chars matching `/^[a-zA-Z0-9_\-.:]+$/` |
| MessagePack pre-alloc | Cumulative `pending` + cap | `<= 1,024` upfront | Rejects container bombs where `pending + needed > remainingBytes` |
| HTTP/WS origin & proxy | `CORS_ALLOW_ORIGIN` / `TRUST_PROXY_HOPS` | `[]` / `1` hop | `403` cross-origin `/ws` & mutations, `415` form CSRF, rightmost XFF |

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">v2.10.1 Defense-in-Depth</span>
<p class="k8s-iso-title">Pre-Auth Transport Guards, IP-Pinned SSRF &amp; Bounded Cloud/Backup Paths</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 320" role="img" aria-labelledby="v2101-iso-sec-title">
<title id="v2101-iso-sec-title">2.5D isometric diagram of pre-auth TCP, MessagePack, and HTTP/WS defenses alongside IP-pinned SSRF, Cloud redaction, S3 restore bounds, and SDK caps in bunqueue v2.10.1</title>
<rect x="12" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="28" y="35" fill="var(--bqd-tone-emerald)" font-size="10.5" font-weight="740" class="k8s-iso-mono">A · EDGE &amp; PRE-AUTH TRANSPORT</text>
<g stroke-width="1.2">
<polygon points="88,76 134,92 88,108 42,92" class="iso-top-teal" />
<polygon points="42,92 88,108 88,126 42,110" class="iso-left-teal" />
<polygon points="88,108 134,92 134,110 88,126" class="iso-right-teal" />
<text x="88" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">TCP Gate</text>
<polygon points="193,76 239,92 193,108 147,92" class="iso-top-indigo" />
<polygon points="147,92 193,108 193,126 147,110" class="iso-left-indigo" />
<polygon points="193,108 239,92 239,110 193,126" class="iso-right-indigo" />
<text x="193" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">MsgPack</text>
<polygon points="298,76 344,92 298,108 252,92" class="iso-top-pink" />
<polygon points="252,92 298,108 298,126 252,110" class="iso-left-pink" />
<polygon points="298,108 344,92 344,110 298,126" class="iso-right-pink" />
<text x="298" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">HTTP/WS</text>
<path d="M 136 94 L 145 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 241 94 L 250 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="28" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. 10,000 cap, 15,000 ms auth, 5-try lock</text>
<text x="28" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. preauth:&lt;ip&gt; limit + frame stall cap</text>
<text x="28" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. MsgPack pending slots + 1,024 pre-alloc</text>
<text x="28" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. 403 Origin/WS, 415 CSRF, Vary: Origin</text>
<text x="28" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. Rightmost XFF via TRUST_PROXY_HOPS</text>
<text x="28" y="290" fill="var(--bqd-muted)" font-size="9.5" class="k8s-iso-mono">64 queue cmds validated · 500 ms close cap</text>
<rect x="386" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="402" y="35" fill="var(--bqd-tone-indigo)" font-size="10.5" font-weight="740" class="k8s-iso-mono">B · SSRF, CLOUD, BACKUP &amp; SDKS</text>
<g stroke-width="1.2">
<polygon points="462,76 508,92 462,108 416,92" class="iso-top-teal" />
<polygon points="416,92 462,108 462,126 416,110" class="iso-left-teal" />
<polygon points="462,108 508,92 508,110 462,126" class="iso-right-teal" />
<text x="462" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">IP Pin</text>
<polygon points="567,76 613,92 567,108 521,92" class="iso-top-indigo" />
<polygon points="521,92 567,108 567,126 521,110" class="iso-left-indigo" />
<polygon points="567,108 613,92 613,110 567,126" class="iso-right-indigo" />
<text x="567" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">Cloud V2</text>
<polygon points="672,76 718,92 672,108 626,92" class="iso-top-pink" />
<polygon points="626,92 672,108 672,126 626,110" class="iso-left-pink" />
<polygon points="672,108 718,92 718,110 672,126" class="iso-right-pink" />
<text x="672" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">S3 / CLI</text>
<path d="M 510 94 L 519 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 615 94 L 624 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="402" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. MCP &amp; Webhook IP-pinned fetch, no 3xx</text>
<text x="402" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. Depth-32 Cloud redact, no lock tokens</text>
<text x="402" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. X-Signature-V2 + 16 MiB WS zstd cap</text>
<text x="402" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. S3 key guard + 4 GiB streaming gunzip</text>
<text x="402" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. O_NOFOLLOW updater + 4,096 SDK cap</text>
<text x="402" y="290" fill="var(--bqd-muted)" font-size="9.5" class="k8s-iso-mono">0 schema migrations · bunqueue-client 0.3.1</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>bunqueue v2.10.1 security boundary architecture:</strong> pre-auth TCP, MessagePack, and HTTP/WS origin guards protect ingress while shared IP-pinned SSRF sockets, recursive Cloud redaction, streaming 4 GiB S3 restore bounds, and SDK stream caps harden egress and client runtimes.</figcaption>
</figure>

### HTTP/WS Origin CSRF/CSWSH defense, spec-compliant CORS, and rightmost `X-Forwarded-For`

`/ws` upgrades and mutating HTTP requests (`POST`, `PUT`, `PATCH`, `DELETE`) now reject cross-origin `Origin` headers (including `Origin: null` and non-`http(s):` origins) and `Sec-Fetch-Site: cross-site` requests with HTTP `403` (`Forbidden: origin not allowed`) unless same-origin or explicitly allowed by `CORS_ALLOW_ORIGIN`. Non-empty JSON endpoints reject `application/x-www-form-urlencoded` and `multipart/form-data` unconditionally and reject any browser-initiated non-JSON `Content-Type` (such as `text/plain`) with HTTP `415` when `Origin`, `Sec-Fetch-Site`, or `Referer` is present. Multi-origin `CORS_ALLOW_ORIGIN` reflects only the single exact matched request `Origin` with `Vary: Origin`, and `TRUST_PROXY=true` parses `X-Forwarded-For` from the right using `TRUST_PROXY_HOPS` (default `1`).

```bash
# Example production server configuration behind one trusted reverse proxy
CORS_ALLOW_ORIGIN="https://app.example.com,https://admin.example.com" \
TRUST_PROXY=true \
TRUST_PROXY_HOPS=1 \
TCP_MAX_CONNECTIONS=10000 \
TCP_AUTH_TIMEOUT_MS=15000 \
bunqueue start --data-path ./bunqueue.db
```

## New in Cloud Agent, S3 Backup, PostgreSQL HA, CLI, and SDKs

- **Cloud Agent recursive redaction, `X-Signature-V2`, and bounded commands:** `redactData` and `includeJobData: false` now recurse up to depth `32` (cycle-safe) across snapshots (`jobs`, `dlq`, `events`, `crons[].data`, `jobResults`) and remote commands (`job:get`, `job:list`, `job:listAll`, `job:result`, `queue:detail`). Cloud snapshots omit `activeLocks[].token`, HTTP ingest sends timestamp-bound `X-Signature-V2` alongside wire-compatible `X-Signature`, Cloud WS zstd decompression caps at `16 MiB`, command dispatch uses `Object.hasOwn`, `camelKeys` strips prototype keys and bounds depth at `32`, `queue:promoteAll` clamps `limit` to `[0, 10,000]`, `webhook:add` validates `events`/`queue`/`secret`, and `SetStallConfig`/`SetDlqConfig` allowlists apply across TCP, Cloud, and PostgreSQL HA.
- **S3 Backup restore bounds and CLI hardening:** `restoreBackup` rejects unsafe traversal keys (`validateBackupRestoreKey`) and bounds streaming gunzip decompression at `Math.min(metadata.size, 4 GiB)`. `bunqueue update` caps downloads at `256 MiB` (archives) and `1 MiB` (text/checksums), pins GitHub HTTPS redirects, streams SHA-256 in `1 MiB` chunks, stages temp binaries with `O_CREAT|O_EXCL|O_NOFOLLOW` random suffixes, and passes PowerShell extraction paths positionally. Auto-discovered POSIX CWD config files (`bunqueue.config.{ts,js,mjs}`) reject symlinks, world-writable permissions (`0o002`), and foreign UIDs, and `auth.tokens` validation errors report only JS value types.
- **Workflows, Core, `SandboxedWorker`, and official SDKs (`bunqueue-client@0.3.1`):** SQLite and PostgreSQL workflow signal coordinators reject empty and `'__proto__'` event names directly. `TtlChecker` isolates `perName` in `Object.create(null)`, `CRON_SHORTCUTS` checks `Object.hasOwn`, `RelayPublish` clamps `cmd.maxSize` at `512 KiB`, `shardCache` skips keys `> 256` chars, `SandboxedWorker` ignores non-object IPC payloads and cross-checks OS RSS every `intervalMs * 2` on macOS/Windows, `bunqueue-client@0.3.1` ships the MessagePack slot and pre-allocation defenses plus canonical client fixes, and Go/Python SDKs cap pre-ACK job-stream frame buffers at `4,096`.

## Other improvements

- **Explicit `30_000 ms` `beforeAll` build budget for docs-only CI in `test/docs-sdk-typescript-readme.test.ts`:** Raised the `beforeAll` hook timeout from Bun's `5,000 ms` default to `30,000 ms` when building portable `sdk/typescript/dist` declarations (`600` shared modules) on cold docs-only CI runners.
- **`v2.10.0` release metadata refresh (`docs/src/data/releaseMeta.json`):** Refreshed `docs/src/data/releaseMeta.json` (`270` versions, `201` tagged) after `bunqueue@2.10.0` and `bunqueue-client@0.3.0` publication across GitHub Releases, GHCR, Docker Hub, Homebrew Tap, and npm.

## Bugfixes

### MCP & Webhooks

- Fixed: Blocked `file://` local file reads and private/metadata SSRF in MCP `HttpHandlerRegistry`, eliminated DNS rebinding TOCTOU in both MCP HTTP handlers and `WebhookManager` via IP-pinned sockets, refused 3xx redirects without retrying, failed closed on empty DNS answers and malformed IP strings, scrubbed URL credentials/query/hash from logs/events/listings, and prevented empty JSON HTTP handler responses from throwing `SyntaxError`.
- Fixed: Deferred MCP Streamable HTTP `server.timeout(req, 0)` until after session lookup or `initialize` body parsing, capped `bunqueue_get_jobs` spans at `1,000`, enforced `64` handler / `1 MiB` response / `32` header limits, rejected CRLF and forbidden hop-by-hop headers, redacted header values and omitted `body` in `bunqueue_list_handlers`, validated `AddWebhook` queue/secret, and rejected non-boolean `SetWebhookEnabled` flags.

### TCP, HTTP & WebSocket server

- Fixed: Blocked pre-auth MessagePack nested array/map amplification bombs via cumulative `pending` slot checks and `<= 1,024` upfront array pre-allocation across server decoders and validators.
- Fixed: Prevented unauthenticated TCP socket exhaustion, brute-force retries, reconnect rate-limit resets, partial-frame slowloris stalls, and lingering half-open `FrameSizeError` connections via `TCP_MAX_CONNECTIONS`, `TCP_AUTH_TIMEOUT_MS`, `5`-attempt auth lockout, `preauth:<ip>` rate limiting, completed-frame-only stall timer resets, `500 ms` fallback terminate timers, and centralized `validateQueueName` on `64` queue-scoped commands.
- Fixed: Closed cross-origin `/ws` CSWSH and mutating HTTP CSRF vectors (`403` Origin/`Sec-Fetch-Site` check and `415` `Content-Type` guard), fixed invalid comma-joined/empty `Access-Control-Allow-Origin` headers with single-origin reflection and `Vary: Origin`, and fixed spoofable leftmost `X-Forwarded-For` parsing by reading from the right (`TRUST_PROXY_HOPS`).

### Cloud Agent, Backup & PostgreSQL HA

- Fixed: Stopped leaking nested sensitive fields, `crons[].data`, `jobResults`, and live `activeLocks[].token` values in Cloud snapshots and remote commands, added timestamp-bound `X-Signature-V2` alongside `X-Signature`, bounded Cloud WS zstd decompression at `16 MiB`, guarded `COMMANDS` and `camelKeys` against prototype pollution and deep/cyclic graphs, clamped `queue:promoteAll` to `10,000`, validated Cloud `webhook:add` inputs, and allowlisted/clamped stall and DLQ config patches across TCP, Cloud, and PostgreSQL HA.
- Fixed: Rejected path-traversal and oversized (`> 4 GiB`) S3 backup restores and replaced unbounded gunzip buffering with streaming size-capped decompression.

### CLI, Core, Workflows & SDKs

- Fixed: Hardened `bunqueue update` against symlink races (`O_CREAT|O_EXCL|O_NOFOLLOW` random temp files), unpinned GitHub redirects, oversized downloads (`256 MiB`/`1 MiB`), whole-file SHA-256 RAM spikes, and PowerShell path interpolation; rejected unsafe auto-discovered CWD config files on POSIX and stopped echoing raw secrets in `auth.tokens` validation errors.
- Fixed: Blocked empty and `'__proto__'` workflow signal event names directly in SQLite and PostgreSQL coordinators, isolated `TtlChecker` `perName` in a null-prototype map, guarded `CRON_SHORTCUTS` with `Object.hasOwn`, clamped `RelayPublish` `maxSize` at `512 KiB`, skipped `shardCache` caching for queue names `> 256` chars, ignored non-object `SandboxedWorker` IPC payloads and added periodic macOS/Windows OS RSS cross-checks, and capped Go/Python SDK pre-ACK job-stream buffers at `4,096` frames.

## Before you upgrade

- **Zero database schema migrations and drop-in patch upgrade (`6` commits since `v2.10.0`, ships with `bunqueue-client@0.3.1`):** Core SQLite stays on `v41`, PostgreSQL stays on `v31`, Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`. No TCP commands or wire-frame types were removed, and `bunqueue` `v2.10.1` brokers remain wire-compatible with `bunqueue-client@0.3.0` and `0.3.1`.
- **HTTP/WS cross-origin `403`, JSON `Content-Type` `415`, spec-compliant CORS, and rightmost `X-Forwarded-For`:** `/ws` upgrades and mutating HTTP routes (`POST`, `PUT`, `PATCH`, `DELETE`) now return HTTP `403` (`Forbidden: origin not allowed`) when a cross-origin `Origin`, `Origin: null`, non-`http(s):` origin, or `Sec-Fetch-Site: cross-site` header is not same-origin and not explicitly permitted by `CORS_ALLOW_ORIGIN` / `corsOrigins` (set `CORS_ALLOW_ORIGIN` explicitly for cross-origin browser clients). Non-empty JSON endpoints return HTTP `415` on `application/x-www-form-urlencoded` and `multipart/form-data` unconditionally (scripts using `curl -d '{"..."}'` must pass `-H 'Content-Type: application/json'`) and on any browser-initiated non-JSON `Content-Type` (such as `text/plain`) when `Origin`, `Sec-Fetch-Site`, or `Referer` is present. Multi-origin `CORS_ALLOW_ORIGIN` reflects only the single exact matched `Origin` with `Vary: Origin`, and `TRUST_PROXY=true` reads `X-Forwarded-For` from the right using `TRUST_PROXY_HOPS` (default `1`) without falling back to `X-Real-IP` on malformed XFF headers.
- **TCP pre-auth connection cap, handshake timeout, auth lockout, per-IP rate limits, partial-frame deadline, and centralized queue-name validation:** `TCP_MAX_CONNECTIONS` defaults to `10,000` (invalid or `< 1` throws at startup) and `TCP_AUTH_TIMEOUT_MS` defaults to `15,000 ms` (`0` disables; active when `authTokens` is configured). Sockets disconnect after `5` failed `Auth` attempts with a `500 ms` fallback terminate timer (shared with `FrameSizeError`), unauthenticated traffic is rate-limited per peer IP (`preauth:<ip>`), `TCP_IDLE_TIMEOUT_MS` (`60,000 ms`) resets only on completed frames, and all `64` queue-scoped TCP/WS commands enforce `validateQueueName` (`1..256` chars, `/^[a-zA-Z0-9_\-.:]+$/`).
- **MCP HTTP handlers and Webhook IP-pinned SSRF defaults, redaction, and caps:** Both `WebhookManager` and MCP `HttpHandlerRegistry` enforce `http:`/`https:` unconditionally, block private/loopback/link-local/CGNAT/metadata IPs and DNS answers by default, pin sockets to the validated IP, fail closed on empty DNS/invalid IPs, and reject all 3xx redirects (`Redirect blocked for SSRF protection`). Local MCP dev/test targets can opt out of private-IP checks with `BUNQUEUE_MCP_ALLOW_PRIVATE_URLS=true`. MCP enforces `<= 64` handlers, `<= 1 MiB` responses, `<= 32` custom headers (`<= 256`-char names, `<= 4,096`-char values, forbidden hop-by-hop headers), and `<= 1,000` `bunqueue_get_jobs` spans; `bunqueue_list_handlers` redacts header values to `'[REDACTED]'` and omits `body`; TCP `AddWebhook` validates `queue` and `secret` (`<= 1,024` chars); and `SetWebhookEnabled` / `WebhookManager.setEnabled` require a boolean `enabled`.
- **Cloud Agent recursive redaction, `X-Signature-V2`, omitted lock tokens, and bounded commands:** `redactData` and `includeJobData: false` recurse up to depth `32` across snapshots (`jobs`, `dlq`, `events`, `crons[].data`, `jobResults`) and remote commands (`job:get`, `job:list`, `job:listAll`, `job:result`, `queue:detail`). Cloud snapshots omit `activeLocks[].token`, HTTP ingest sends `X-Signature-V2` alongside `X-Signature`, Cloud WS zstd decompression caps at `16 MiB`, `COMMANDS` uses `Object.hasOwn`, `camelKeys` filters prototype keys (depth `32`), `queue:promoteAll` clamps `limit` to `[0, 10,000]` (default `1,000`), `webhook:add` validates `events`/`queue`/`secret`, and `SetStallConfig`/`SetDlqConfig` (TCP, Cloud, and PostgreSQL HA) drop unknown keys, enforce boolean flags, and clamp numbers to integers `>= 0`.
- **S3 backup restore bounds, CLI updater and CWD config checks, Workflow signals, MessagePack, Core, and SDKs:** S3 `restoreBackup` validates keys (`<= 1,024` chars, no traversal/control chars), rejects metadata `size > 4 GiB`, and bounds streaming gunzip at `Math.min(metadata.size, 4 GiB)`. `bunqueue update` caps downloads (`256 MiB` archives / `1 MiB` text), pins GitHub redirects, streams SHA-256 (`1 MiB` chunks), uses `O_CREAT|O_EXCL|O_NOFOLLOW` temp files, and passes PowerShell paths positionally. On POSIX, auto-discovered CWD `bunqueue.config.{ts,js,mjs}` files reject symlinks, non-regular files, world-writable modes (`0o002`), and foreign UIDs (override with `--config <path>` or `chmod o-w`), and `auth.tokens` validation errors omit raw secrets. SQLite and PostgreSQL workflow signal coordinators reject empty and `'__proto__'` event names; server and `bunqueue-client@0.3.1` MessagePack decoders enforce cumulative `pending` slot checks and `<= 1,024` array pre-allocation; `RelayPublish` clamps `cmd.maxSize` at `512 KiB`; `shardCache` skips keys `> 256` chars; `TtlChecker` uses a null-prototype `perName` map and `CRON_SHORTCUTS` checks `Object.hasOwn`; `SandboxedWorker` ignores non-object IPC messages and cross-checks OS RSS every `intervalMs * 2` on macOS/Windows; and Go/Python SDKs cap pre-ACK job-stream frame buffers at `4,096`.

## Thanks to 1 contributor!

- [@egeominotti](https://github.com/egeominotti)

---

[← bunqueue v2.10.0](/blog/bunqueue-v2-10-0/) · [Release on GitHub](https://github.com/egeominotti/bunqueue/releases/tag/v2.10.1) · [Commits since v2.10.0](https://github.com/egeominotti/bunqueue/compare/v2.10.0...v2.10.1) · [Full changelog](/changelog/) · [All posts](/blog/)
