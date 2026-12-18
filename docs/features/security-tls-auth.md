# Security: TLS, Auth, CORS

> **Category:** Infrastructure · **Source:** `src/infrastructure/server/{tls,tlsReload,httpListener,httpAuth,httpSecurity,http,tcp,handler}.ts`, `src/infrastructure/server/tcp/security.ts`, `src/config/{resolve,auth,cloud,loader,schemaFields}.ts`, `src/client/{resolveToken.ts,tcp/tls.ts,tcp/transport.ts,tcp/poolKey.ts}`, `src/shared/{hash,webhookValidation,ssrfFetch}.ts`, `src/application/webhookManager.ts`, `src/mcp/{httpHandler,httpTransport,server}.ts`, `src/infrastructure/cloud/{httpSender,wsSender,redact,commandHandler}.ts`

## Purpose & Scope

Transport- and application-layer security primitives built exclusively on Bun/Node built-ins (zero external security dependencies): native TLS termination and `SIGHUP` hot certificate reload for TCP and HTTP, constant-time bearer-token authentication, HTTP CORS headers, SSRF protection for webhook egress, and HMAC-SHA256 payload signing for webhooks and Cloud uploads.

Delegated: per-client rate limiting ([Rate Limiting](./rate-limiting-and-concurrency.md)), HTTP routing ([HTTP API](./http-api.md)), TCP framing ([TCP Protocol](./tcp-protocol.md)), and webhook/Cloud transport loops ([Webhooks](./webhooks-and-events.md), [Cloud Integration](./cloud-integration.md)).

## Server TLS & `SIGHUP` Certificate Reload (`tls.ts`, `tlsReload.ts`)

- **All-or-nothing startup:** `resolveTlsServerOptions` returns `null` when neither `TLS_CERT_FILE` nor `TLS_KEY_FILE` is set and throws (exiting `1` pre-bind) if only one is set. `readTlsMaterial` verifies both files exist and reads PEM `Buffer` bytes before `Bun.listen`/`Bun.serve` bind.
- **Replaceable listeners:** IP-port TLS listeners probe exclusively first (for non-zero ports so a busy port still fails) then bind with `reusePort: true`. Plaintext listeners bind exclusively with no probe and no reload. Under native TLS, `TcpConnectionRegistry.init` runs lazily in both `open` and `data` so data-before-open frames never crash the process.
- **Synchronous `SIGHUP` reload (`reloadServerTls` -> `handleTlsReloadSignal`):**
  - Installed **only when TLS is configured** (non-TLS processes inherit default/`nohup` `SIGHUP` disposition).
  - Step 1: re-reads PEM bytes and validates with `validateTlsMaterial` (`node:tls` `createSecureContext` + `X509Certificate` expiry check); any error returns `{ ok: false, outcome: 'kept-previous' }` untouched.
  - Step 2: calls `prepareTlsReload(material)` on TCP then HTTP. IP-port targets bind a replacement listener sharing `socketHandlers`/`fetch`/`websocket` on the bound port. HTTP Unix sockets stop the old listener (`unlink`), bind the new pair, and restore prior `statSync` mode/uid/gid (`chmodSync`/`chownSync`; `EPERM` warns and keeps created owner; strict on new bind, best-effort on rollback).
  - Step 3: if any prepare throws, earlier swaps `abort()` in reverse (`kept-previous`, `shutting-down` after `beginDrain()`/`stop()`, or `degraded` if rollback/unix rebind fails).
  - Step 4: commits all swaps and retires old listeners gracefully (`stop(false)` / `stop()`), keeping established connections open on their original cert while new handshakes get the renewed cert.
  - **Docker note:** `docker kill -s HUP` marks containers without a declared `STOPSIGNAL` as manually stopped; prefer `docker exec <c> kill -HUP 1` or `--stop-signal SIGTERM` (required for distroless).

## Client TLS & Verification (`client/tcp/tls.ts`, `client/tcp/transport.ts`)

`buildClientTls` maps `tls: true` (system CAs) or `{ rejectUnauthorized?, ca?, caFile?, cert?, certFile?, key?, keyFile?, passphrase?, servername? }` (reading `caFile` as `Buffer` bytes via `readFileSync`). Because `Bun.connect` does not auto-reject unauthorized peers, `createConnection` resolves TLS sockets on `handshake` (not `open`) and rejects with `TLS verification failed` on any non-null `authorizationError` unless `rejectUnauthorized: false` is explicitly set. Even with `rejectUnauthorized: false`, `isTlsTransportFailure` still fails closed (`TLS handshake failed`) when `handshake` reports `!success` for a transport/protocol error (`ECONNRESET`, `EPROTO`, `ETIMEDOUT`, `EPIPE`, `ECONNABORTED`, `ERR_SSL_*`, `ERR_SOCKET_*`) or when no TLS cipher was negotiated (`getCipher()?.name` empty), while allowing completed TLS sessions with untrusted/self-signed certificates. Pool keys hash inline PEM fields alongside file paths and options so distinct TLS configs never share sockets.

## Authentication, Blank-Token Defense & CORS

- **Token resolution (`resolveToken.ts`):** explicit `connection.token` > `BQ_TOKEN` > `BUNQUEUE_TOKEN` > `undefined`.
- **Blank tokens rejected everywhere (`src/config/auth.ts`, `schemaFields.ts`, `loader.ts`):** `auth.tokens` rejects blank/non-string entries at startup without echoing raw non-array or non-string secret values; `AUTH_TOKENS` and `--auth-tokens` split on commas, trim, drop empty segments, and reject non-empty tokenless values (e.g. `,`). Auto-discovered CWD config files reject symlinks, world-writable permissions (`0o002`), and foreign non-root owners (`assertSafeAutoDiscoveredConfig`). `auth.tokens: []` or unset `AUTH_TOKENS` explicitly disables auth (warning: `/gc` and `/heapstats` are open when auth is disabled).
- **Constant-time trimmed comparison (`src/shared/hash.ts`):** `constantTimeEqual` compares SHA-256 digests with `crypto.timingSafeEqual` (length-independent), scanning all configured tokens without short-circuiting. Both configured and presented tokens are trimmed (so trailing-newline secret files match), and blank presented tokens never authenticate. `shardIndex` skips caching queue names `> 256` chars.
- **HTTP gate, CSRF/CSWSH & proxy trust (`httpAuth.ts`, `httpSecurity.ts`):** strips anchored case-insensitive `^Bearer[ \t]+` prefix; `/health*`/`/live`/`/ready` never require auth; `/prometheus` requires auth only when `METRICS_AUTH=true` (returning `503` fail-closed if no tokens exist); all other routes, `/ws*`, `/events*`, `/gc`, `/heapstats` require auth when tokens are set and emit `auth:failed` on `401`. `checkBrowserOrigin` rejects cross-origin `/ws` upgrades and mutating requests (`POST`/`PUT`/`PATCH`/`DELETE`) with `403` unless same-origin or matched by `CORS_ALLOW_ORIGIN` (wildcards only when explicitly configured); `checkJsonContentType` returns `415` on form/multipart bodies and on any browser-initiated non-JSON `Content-Type` (such as `text/plain`) when `Origin`, `Sec-Fetch-Site`, or `Referer` is present. Rate limiting uses peer `server.requestIP(req)` unless `TRUST_PROXY=true`, reading `X-Forwarded-For` from the right by `TRUST_PROXY_HOPS` (default `1`) so client-prepended headers cannot spoof IPs.
- **TCP pre-auth gate (`handler.ts`, `tcp/security.ts`):** enforces `TCP_MAX_CONNECTIONS` (default `10,000`), a non-resettable pre-auth handshake timeout (`TCP_AUTH_TIMEOUT_MS`, default `15,000 ms`), disconnect after `5` failed `Auth` attempts, per-IP rate limiting (`preauth:<ip>`) before authentication, `PRE_AUTH_MAX_FRAME_SIZE = 16 KiB` (raised to `64 MiB` on `Auth`), a non-resettable partial-frame deadline (`TCP_IDLE_TIMEOUT_MS`), a `500 ms` fallback terminate timer after `FrameSizeError`, and centralized `validateQueueName` across all queue-scoped commands. Unauthenticated sockets are excluded from `broadcast()`.
- **CORS (`http.ts`, `httpSecurity.ts`, `jobStreamSse.ts`):** `OPTIONS` returns `204` (`GET, POST, PUT, DELETE, OPTIONS`, `Content-Type, Authorization, Last-Event-ID`, max-age `86400`). Configured multi-origin allowlists reflect only the exact matched request `Origin` with `Vary: Origin` and omit `Access-Control-Allow-Origin` on unmatched or empty lists. Standalone bootstrap defaults `CORS_ALLOW_ORIGIN` to `[]`, whereas direct `createHttpServer` defaults to `['*']`.

## Outbound SSRF Protection & HMAC Signing

- **Shared IP-pinned SSRF guard (`src/shared/ssrfFetch.ts`, `src/shared/webhookValidation.ts`):** used by both `WebhookManager` (`validateWebhookUrls: true` default) and MCP `HttpHandlerRegistry` (`validateUrls: true` default, opt-out via `BUNQUEUE_MCP_ALLOW_PRIVATE_URLS=true`). Always enforces `http:`/`https:` (blocking `file://` even when SSRF checks are disabled), rejects URLs > 2048 chars, localhost, private/loopback/link-local/CGNAT/reserved/multicast/RFC 6890 IPv4 & IPv6 ranges (including NAT64/6to4/Teredo/embedded-IPv4), cloud metadata hosts (`169.254.169.254`, `100.100.100.200`, `*.internal`), and unparseable/empty IP strings (fail-closed). At delivery time, resolves hostnames via `dns.promises.lookup(..., { all: true })`, fails closed on empty DNS results, pins the `node:http`/`node:https` socket `lookup` callback to the validated IP (preserving `Host` and TLS SNI while eliminating DNS rebinding TOCTOU), rejects all 3xx redirects, caps buffered response bytes, and scrubs URL credentials from logs/events/listings.
- **HMAC-SHA256:** webhooks sign the JSON body via `Bun.CryptoHasher('sha256', secret)` into `X-Webhook-Signature`; Cloud signs the **zstd-compressed** MessagePack body via WebCrypto `crypto.subtle` into `X-Signature` (wire-compatible) and signs `${timestamp}.` concatenated with the compressed body into `X-Signature-V2` (binding `X-Timestamp` against replay, keyed by `BUNQUEUE_CLOUD_SIGNING_SECRET`).

## Configuration

| Env var | Default | Effect |
| --- | --- | --- |
| `TLS_CERT_FILE` / `TLS_KEY_FILE` | unset | PEM cert/key paths (both or neither; reloaded on `SIGHUP`) |
| `AUTH_TOKENS` | `[]` | Comma-separated non-blank bearer tokens |
| `METRICS_AUTH` | `false` | Require bearer auth on `/prometheus` (`503` if no tokens) |
| `CORS_ALLOW_ORIGIN` | `[]` | Comma-separated allowed origins (reflected per-origin with `Vary: Origin`) |
| `TRUST_PROXY` / `TRUST_PROXY_HOPS` | `false` / `1` | Honor rightmost trusted `X-Forwarded-For` hop for HTTP rate limiting |
| `TCP_MAX_CONNECTIONS` / `TCP_AUTH_TIMEOUT_MS` | `10000` / `15000` | Concurrent TCP socket ceiling and non-resettable pre-auth timeout |
| `BUNQUEUE_MCP_ALLOW_PRIVATE_URLS` | `false` | Opt-out allowing localhost/private targets in MCP HTTP handlers |
| `BQ_TOKEN` / `BUNQUEUE_TOKEN` | unset | Client/CLI auth token fallbacks |
| `BUNQUEUE_CLOUD_SIGNING_SECRET` | unset | HMAC-SHA256 key for Cloud `X-Signature` (body) and `X-Signature-V2` (`${timestamp}.` + body) |

## Related Docs

- [HTTP API](./http-api.md) · [TCP Protocol](./tcp-protocol.md) · [TCP Server Handlers](./tcp-server-handlers.md)
- [Client Transport](./client-transport.md) · [Webhooks & Events](./webhooks-and-events.md) · [Configuration](./configuration.md) · [Docker Images](./docker-images.md)
