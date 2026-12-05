---
title: "bunqueue v2.9.26"
description: "bunqueue v2.9.26: Active-Active HA and Proxmox fresh-VM hardening (Porcupine LINEARIZABLE across 759 Jepsen ops; 0 lost across 345,990 K8s chaos jobs), PgBouncer fallback, degraded PG TCP shedding, Workflow crash durability, MessagePack/TCP/HTTP/SSRF security, multi-node bunqueue top, and bunqueue-client 0.2.5."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/bunqueue-v2-9-26.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-12-05"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · release</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue <em>v2.9.26</em></h1>
  <p class="bq-hero-sub">Active-Active Kubernetes and PostgreSQL 17-19 hardening proven across fresh-VM Proxmox power-cuts, TLA+/TLC, 10,000-seed DST, and linearizable Jepsen checks; protocol-wide MessagePack/TCP/HTTP/SSRF security; zero-downtime schema compatibility; multi-node <code>bunqueue top</code>; and <code>bunqueue-client</code> 0.2.5.</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

**bunqueue v2.9.26** is a focused production-stability, security, and multi-node operations release spanning **`205` runtime source files**, **`93` test suites**, and **`24` SDK files** since `v2.9.25`. Every change was driven by live destructive campaigns on fresh Proxmox VMs (SQLite, standalone PostgreSQL `19.0` + PgBouncer, and `3`-AZ Kubernetes), formal model checking with **TLA+ / TLC**, `10,000`-seed Deterministic Simulation Testing (**DST**), and `1,000,000`-iteration adversarial wire fuzzing.

Every observable behavior change is listed in [Before you upgrade](#before-you-upgrade).

#### To install bunqueue v2.9.26

```bash title="standalone binary (macOS & Linux)"
curl -fsSL https://bunqueue.dev/install.sh | sh -s -- --version 2.9.26
```

```powershell title="standalone binary (Windows)"
& ([scriptblock]::Create((irm https://bunqueue.dev/install.ps1))) -Version 2.9.26
```

```bash title="bun"
bun add bunqueue@2.9.26
```

```bash title="npm"
npm install bunqueue@2.9.26
```

```bash title="docker"
TAG=2.9.26
docker run -p 6789:6789 -p 6790:6790 ghcr.io/egeominotti/bunqueue:$TAG
```

#### To upgrade bunqueue

```bash
bun add bunqueue@latest
```

## Proven across fresh-VM power-cuts, TLA+, DST, and linearizable Jepsen

To hunt defects that survive synthetic unit suites, we tore down and recreated clean Proxmox VMs before every test phase across SQLite, PostgreSQL `19.0` + PgBouncer, and a `3`-AZ Kubernetes cluster, alongside formal verification (`193.69M` safety + `4.84M` liveness + `55,899` new client/workflow/TCP TLC states, `0` errors), `10,000`-seed DST (`1,586,311` ops, `0` violations), Jepsen linearizability (`porcupine v1.3.1`, `759` concurrent ops / `450` jobs, `151/151` stale ACKs fenced, `0` lost), and `10/10` 3-AZ Kubernetes enterprise chaos suites totaling `345,990` unique completed jobs (+ `90` DLQ) and `200` multi-pod workflows (`0` lost).

<figure class="bq-figure" style="margin:1.75rem 0;padding:1.25rem;border:1px solid var(--bq-line);border-radius:12px;background:var(--bq-surface)">
<svg viewBox="0 0 720 344" width="100%" role="img" aria-labelledby="v2926-chaos-title" style="display:block;margin:0 auto;max-width:720px;font-family:var(--bq-display)">
  <title id="v2926-chaos-title">Zero-collision fresh-VM Proxmox chaos and Tier-1 verification scorecard in bunqueue v2.9.26</title>
  <text x="360" y="24" text-anchor="middle" style="fill:var(--sl-color-text);font-weight:700;font-size:15px">Zero-Collision Fresh-VM Proxmox &amp; Tier-1 Verification Scorecard</text>
  <text x="360" y="42" text-anchor="middle" style="fill:var(--sl-color-gray-3);font-family:var(--bq-mono);font-size:10.5px">Clean VMs recreated before every phase · SQLite · PostgreSQL 17-19 + PgBouncer · 3-AZ Kubernetes</text>

  <rect x="16" y="58" width="218" height="178" rx="10" style="fill:var(--sl-color-bg);stroke:var(--bq-green);stroke-width:1.6"/>
  <rect x="16" y="58" width="218" height="30" rx="10" style="fill:var(--bq-green);fill-opacity:0.13"/>
  <text x="30" y="78" style="fill:var(--bq-green);font-weight:700;font-size:12px">SQLite Fresh VM (6/6)</text>
  <text x="30" y="106" style="fill:var(--sl-color-text);font-weight:700;font-size:17px">5,080 / 5,080</text>
  <text x="30" y="122" style="fill:var(--sl-color-gray-3);font-family:var(--bq-mono);font-size:10px">qm stop power-cut · 0 lost</text>
  <text x="30" y="146" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:10.5px">8 MiB tmpfs ENOSPC heal</text>
  <text x="30" y="166" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:10.5px">3x SIGKILL: 301/301 OK</text>
  <text x="30" y="186" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:10.5px">59,182 jobs/s (4.4 MiB WAL)</text>
  <text x="30" y="218" style="fill:var(--bq-green);font-family:var(--bq-mono);font-size:10px">OOMKilled 137: 40/40 · ok</text>

  <rect x="251" y="58" width="218" height="178" rx="10" style="fill:var(--sl-color-bg);stroke:var(--bq-blue);stroke-width:1.6"/>
  <rect x="251" y="58" width="218" height="30" rx="10" style="fill:var(--bq-blue);fill-opacity:0.13"/>
  <text x="265" y="78" style="fill:var(--bq-blue);font-weight:700;font-size:12px">PG 19 + PgBouncer</text>
  <text x="265" y="106" style="fill:var(--sl-color-text);font-weight:700;font-size:17px">16 / 16 Sagas</text>
  <text x="265" y="122" style="fill:var(--sl-color-gray-3);font-family:var(--bq-mono);font-size:10px">DB qm stop · 0 rollbacks</text>
  <text x="265" y="146" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:10.5px">PgBouncer sess/tx: 50/50</text>
  <text x="265" y="166" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:10.5px">90 s clock skew (+45/-45 s)</text>
  <text x="265" y="186" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:10.5px">PITR Timeline 2: 0 leaks</text>
  <text x="265" y="218" style="fill:var(--bq-blue);font-family:var(--bq-mono);font-size:10px">Failover heal: 4.83 s</text>

  <rect x="486" y="58" width="218" height="178" rx="10" style="fill:var(--sl-color-bg);stroke:var(--bq-brand);stroke-width:1.6"/>
  <rect x="486" y="58" width="218" height="30" rx="10" style="fill:var(--bq-brand);fill-opacity:0.13"/>
  <text x="500" y="78" style="fill:var(--bq-brand);font-weight:700;font-size:12px">3-AZ Kubernetes (10/10)</text>
  <text x="500" y="106" style="fill:var(--sl-color-text);font-weight:700;font-size:17px">0 Timeouts</text>
  <text x="500" y="122" style="fill:var(--sl-color-gray-3);font-family:var(--bq-mono);font-size:10px">iptables DROP · shed live</text>
  <text x="500" y="146" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:10.5px">Node qm stop: 400/400 FIFO</text>
  <text x="500" y="166" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:10.5px">Scale 4-&gt;6-&gt;2-&gt;4: 1,500/1,500</text>
  <text x="500" y="186" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:10.5px">250k sat.: 16,943 jobs/s</text>
  <text x="500" y="218" style="fill:var(--bq-brand);font-family:var(--bq-mono);font-size:10px">OOMKilled 137 · PDB 429</text>

  <rect x="16" y="250" width="688" height="78" rx="10" style="fill:var(--bq-green);fill-opacity:0.09;stroke:var(--bq-green);stroke-width:1.5"/>
  <text x="360" y="274" text-anchor="middle" style="fill:var(--sl-color-text);font-weight:700;font-size:13px">Formal &amp; Adversarial Verification Totals (0 Violations, 0 Crashes)</text>
  <text x="360" y="295" text-anchor="middle" style="fill:var(--bq-green);font-family:var(--bq-mono);font-weight:700;font-size:11.5px">TLA+/TLC: 193.69M safety + 4.84M liveness + 55,899 new states · DST: 1,586,311 ops (10,000 seeds)</text>
  <text x="360" y="314" text-anchor="middle" style="fill:var(--sl-color-gray-3);font-family:var(--bq-mono);font-size:10.5px">Porcupine v1.3.1: LINEARIZABLE (759 ops / 450 jobs) · K8s 10/10: 345,990 jobs + 200 workflows (0 lost) · 1,000,000 fuzz iters</text>
</svg>
<figcaption style="margin-top:0.85rem;font-size:0.88rem;color:var(--sl-color-gray-3)">All measurements verified on fresh Proxmox VMs, PostgreSQL <code>17-19</code>, and formal model checkers with <code>0</code> invariant violations.</figcaption>
</figure>

## Five production chaos defects eliminated

Live Proxmox chaos testing exposed five subtle failure modes across the Workflow Engine, `AddBatcher`, TCP servers, and PostgreSQL poolers, all fixed RED->GREEN in v2.9.26:

1. **Workflow Engine transient crash & `waitForCompletion()` durability:** Post-advance `enqueueWorkflowStep()` failures now schedule a `250 ms` retry via `scheduleTimeoutCheck()` instead of marking healthy executions `failed` and firing spurious Saga rollbacks. Internal store/lease writes and `subWorkflow` transient broker/PG enqueues are isolated via `WorkflowStoreTransientError`, `runWorkflowStoreOp()`, and `runWorkflowEnqueueOp()` (while user step errors and non-transient errors still fail and roll back cleanly, preserving synchronous SQLite `failAndRelease` atomicity). `waitForWorkflowCompletion()` rides out transient PostgreSQL disconnects during `ensureReady()` and polling while enforcing `timeoutMs` immediately even on hung DB polls (TLC `WorkflowTransientCrash`: `429` generated / `238` distinct states, `0` errors).
2. **Atomic `group.maxSize` across `Queue.add()` and `addBulk()`:** `Queue.add()` now bypasses `AddBatcher` whenever effective options (merged with `defaultJobOptions`) set `durable: true`, `group.maxSize`, or `parent`, eliminating phantom jobs and collateral rejections in the same `PUSHB` window. On SQLite, `validateBatchGroupCapacity()` (backed by `DependencyResultTracker.hasLiveConsumersExcept()`) validates full batches synchronously before mutating shard state, and both `pushJob()` and `pushJobBatch()` enforce `sameGroupQueuedReplacement` to close cross-group, non-queued, and over-cap `dedup.replace` bypasses.
3. **Degraded PostgreSQL TCP connection shedding:** On silent `iptables -j DROP` partitions, `PostgresStorageHealthTracker` now flips `GET /ready` to `503` after the internal derived stall bound `postgresHealthStallMs(config)` (`5 s` at defaults, `1 s` floor), and PostgreSQL TCP servers run an `.unref()`'d `storageHealthPollMs` watchdog (default `1_000 ms`) that sheds pre-existing TCP sockets with per-socket `abandonJobsOnClose = true` (leaving remote PG leases intact) and fast-fails storage commands (`'Storage unavailable'` + `socket.end()` with a `500 ms` force-terminate fallback, including pipelined `[Auth, PUSH]` batches and fail-closed `getStorageStatus()` throws). Under live `3`-AZ `iptables -j DROP`, `30 s` `Command timeout` stalls dropped to **`0`** (TLC `TcpDegradedShedding`: `184` generated / `98` distinct states, `0` errors).
4. **Automatic PgBouncer / RDS Proxy / Supabase Pooler fallback:** `connectPostgresWithPoolerFallback()` and `WorkflowPgPoolManager` detect `08P01` (`unsupported startup parameter`), serialize fallback swaps safely across concurrent `ping()`, `ensureReady()`, `57P03` failover backoffs, and `close()`, and retry once with pooler-safe startup parameters (`application_name` only + best-effort initial-connection `SET` timeouts). Verified live on PgBouncer session and transaction modes (`50/50` each).
5. **PostgreSQL 17-19 MVCC, prune storms, deadlocks, and rolling schema safety:** Switched `lockPostgresBrokerSession()` to `FOR KEY SHARE` (eliminating `bunqueue_brokers` heartbeat lock convoys), replaced full-queue completion/DLQ prune reloads and `pushFlow()` refreshes with targeted ID events/refreshes, eliminated cross-queue `40P01` metric deadlocks, preserved claimed lease spans on durationless PostgreSQL heartbeats, fixed 6-field sub-minute cron overlap intervals, raised `initializePostgresSchema()`'s transaction-local `lock_timeout` floor to `min(statementTimeoutMs, 5000)` ms, and added `min_compatible_version` expand-and-contract schema checks across PostgreSQL queue (`v22`), PostgreSQL workflow (`v2`), and SQLite workflow (`v2`) stores.

## Protocol-wide security hardening and `bunqueue-client` `0.2.5`

v2.9.26 hardens every network ingress boundary (MessagePack, TCP, HTTP, WebSocket, Auth, Rate Limiter, TLS, and Webhook SSRF) and pairs the broker with **`bunqueue-client` `0.2.5`**, verified by `4` TLA+/TLC specs (`55,286` states, `0` errors).

<figure class="bq-figure" style="margin:1.75rem 0;padding:1.25rem;border:1px solid var(--bq-line);border-radius:12px;background:var(--bq-surface)">
<svg viewBox="0 0 720 278" width="100%" role="img" aria-labelledby="v2926-sec-title" style="display:block;margin:0 auto;max-width:720px;font-family:var(--bq-display)">
  <title id="v2926-sec-title">Network security bounds, HA latency improvements, and bunqueue-client 0.2.5 reductions in bunqueue v2.9.26</title>
  <text x="360" y="24" text-anchor="middle" style="fill:var(--sl-color-text);font-weight:700;font-size:15px">Edge Security Hardening, HA Recovery &amp; SDK Footprint</text>

  <rect x="16" y="44" width="336" height="218" rx="10" style="fill:var(--sl-color-bg);stroke:var(--bq-amber);stroke-width:1.6"/>
  <rect x="16" y="44" width="336" height="30" rx="10" style="fill:var(--bq-amber);fill-opacity:0.13"/>
  <text x="32" y="64" style="fill:var(--bq-amber);font-weight:700;font-size:12px">Protocol &amp; Network Defense Bounds</text>
  <text x="32" y="96" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:11px">Pre-auth OOM bomb</text>
  <text x="336" y="96" text-anchor="end" style="fill:var(--bq-green);font-family:var(--bq-mono);font-size:11px">761 MB -&gt; blocked</text>
  <text x="32" y="122" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:11px">Pre-auth TCP / HTTP body</text>
  <text x="336" y="122" text-anchor="end" style="fill:var(--sl-color-gray-3);font-family:var(--bq-mono);font-size:11px">16 KiB / 16 MiB</text>
  <text x="32" y="148" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:11px">MsgPack depth / batch cap</text>
  <text x="336" y="148" text-anchor="end" style="fill:var(--sl-color-gray-3);font-family:var(--bq-mono);font-size:11px">128 / 10,000 items</text>
  <text x="32" y="174" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:11px">Rate limiter key cap</text>
  <text x="336" y="174" text-anchor="end" style="fill:var(--sl-color-gray-3);font-family:var(--bq-mono);font-size:11px">50,000 clients</text>
  <text x="32" y="200" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:11px">Webhook SSRF + TLS</text>
  <text x="336" y="200" text-anchor="end" style="fill:var(--bq-green);font-family:var(--bq-mono);font-size:11px">RFC 6890 + no 3xx + cert</text>
  <text x="32" y="226" style="fill:var(--sl-color-text);font-family:var(--bq-mono);font-size:11px">Auth compare / proxy IP</text>
  <text x="336" y="226" text-anchor="end" style="fill:var(--bq-green);font-family:var(--bq-mono);font-size:11px">SHA-256 / TRUST_PROXY</text>
  <text x="32" y="249" style="fill:var(--sl-color-gray-3);font-size:10px">Verified by 1,000,000-iter fuzzer + live wire fuzzer (0 crashes)</text>

  <rect x="368" y="44" width="336" height="218" rx="10" style="fill:var(--sl-color-bg);stroke:var(--bq-blue);stroke-width:1.6"/>
  <rect x="368" y="44" width="336" height="30" rx="10" style="fill:var(--bq-blue);fill-opacity:0.13"/>
  <text x="384" y="64" style="fill:var(--bq-blue);font-weight:700;font-size:12px">HA Recovery &amp; bunqueue-client 0.2.5</text>

  <text x="384" y="96" style="fill:var(--sl-color-text);font-size:11px;font-weight:600">Silent Partition TCP Stall</text>
  <text x="688" y="96" text-anchor="end" style="fill:var(--bq-green);font-family:var(--bq-mono);font-size:11px">30 s -&gt; 0 timeouts</text>
  <rect x="384" y="103" width="304" height="8" rx="4" style="fill:var(--bq-line)"/>
  <rect x="384" y="103" width="52" height="8" rx="4" style="fill:var(--bq-green)"/>

  <text x="384" y="134" style="fill:var(--sl-color-text);font-size:11px;font-weight:600">bunqueue-client 0.2.5 JS Bundle</text>
  <text x="688" y="134" text-anchor="end" style="fill:var(--bq-blue);font-family:var(--bq-mono);font-size:11px">-21.9% dist bytes</text>
  <rect x="384" y="141" width="304" height="8" rx="4" style="fill:var(--bq-line)"/>
  <rect x="384" y="141" width="237" height="8" rx="4" style="fill:var(--bq-blue)"/>

  <text x="384" y="172" style="fill:var(--sl-color-text);font-size:11px;font-weight:600">Unpacked npm Tarball (1.95 MB / 0.49 MB)</text>
  <text x="688" y="172" text-anchor="end" style="fill:var(--bq-blue);font-family:var(--bq-mono);font-size:11px">-21.4% unpacked</text>
  <rect x="384" y="179" width="304" height="8" rx="4" style="fill:var(--bq-line)"/>
  <rect x="384" y="179" width="239" height="8" rx="4" style="fill:var(--bq-blue)"/>

  <text x="384" y="210" style="fill:var(--sl-color-text);font-size:11px;font-weight:600">Idle Node v26 Throughput Gain</text>
  <text x="688" y="210" text-anchor="end" style="fill:var(--bq-brand);font-family:var(--bq-mono);font-size:11px">+7-22% faster</text>
  <rect x="384" y="217" width="304" height="8" rx="4" style="fill:var(--bq-line)"/>
  <rect x="384" y="217" width="268" height="8" rx="4" style="fill:var(--bq-brand)"/>

  <text x="384" y="249" style="fill:var(--sl-color-gray-3);font-size:10px">4 client TLC models (55,286 states, 0 errors) · 557 packed files</text>
</svg>
<figcaption style="margin-top:0.85rem;font-size:0.88rem;color:var(--sl-color-gray-3)">Edge security ceilings enforced before deserialization/auth alongside measured <code>bunqueue-client</code> <code>0.2.5</code> reductions.</figcaption>
</figure>

- **Zero-allocation MessagePack pre-validator:** Checks every container length header in `O(N)` before `msgpackr` allocates, blocking `5`-byte pre-auth `array32`/`map32` OOM bombs (`761 MB` RSS eliminated), disallowed extensions (`0x62`, `0x69`, `0x70`, `0x72`), `structuredClone`, an `11`-byte UTF-8 cursor-desync gadget on musl/compiled runtimes, trailing bytes, and non-primitive `Map` keys.
- **Hardened TCP, HTTP, WebSocket, TLS, and Webhook SSRF:** Enforces `16 KiB` pre-auth TCP frames (`64 MiB` post-auth), `1 MiB` `LineBuffer`, `Semaphore(50, 2048)`, `10,000`-item batch caps, SHA-256 `constantTimeEqual`, `16 MiB` HTTP bodies, `TRUST_PROXY=true`-gated proxy headers, `50,000`-client rate-limiter cap, clamped SQLite pagination (`10_000_000` / `100_000`), expired leaf certificate rejection on `SIGHUP`, full 8-hextet RFC 6890 IPv4/IPv6 Webhook SSRF filtering with delivery-time DNS checks, and disabled HTTP `3xx` redirects.
- **`bunqueue-client` `0.2.5`:** Adds canonical `{ connection }` + `BQ_TOKEN`/`BUNQUEUE_TOKEN` `BrokerAdmin` (`7` new inspection/limit/readiness methods), `getHealth(): PoolHealth | null`, `QueueEventsOptions.eventTypes`, `TcpConnectionPool.hello()`, `waitUntilReady()` on `Bunqueue`/`SandboxedWorker`/`Forwarder`, and cross-entry `UnrecoverableError`, while cutting dist JS bytes by **`-21.9%`** and unpacked tarball size by **`-21.4%`** (`1.95 MB` unpacked / `0.49 MB` packed).

## Multi-node `bunqueue top` and Kubernetes documentation

`bunqueue top` now discovers PostgreSQL peer brokers automatically through a single Kubernetes Service VIP via the additive `DashboardOverview.cluster` payload (zero schema migrations) or polls up to **`64`** endpoints directly in parallel, complete with the interactive **`[8] Nodes`** view, duplicate-VIP `brokerId` deduplication, worst-case `p95`/`p99` fleet latency, parallel `M` compaction, and a `3`-node `--demo` mode:

```bash
# Automatic PostgreSQL peer discovery through one Kubernetes Service VIP
bunqueue top --host bunqueue.prod.svc --port 6789 --view nodes

# Direct multi-node parallel polling (up to 64 endpoints)
bunqueue top --nodes "az1@b1.internal:6789,az2@b2.internal:6789,az3@b3.internal:6789"
```

On the docs site, v2.9.26 adds the dedicated [Kubernetes Deployment Guide](/guide/kubernetes/), the interactive [Kubernetes Cluster Simulator](/k8s-simulator/), the [Active-Active HA Verification Report](/blog/kubernetes-active-active-ha-verification/), a 2.5D isometric diagram kit across all `6` docs sections, and a concise `251`-line `README.md` (trimmed from `715` lines).

## Before you upgrade

- **PostgreSQL 16 dropped; supported range is now PostgreSQL 17-19:** CI (`test-postgres`) and `bench:postgres:versions` target PostgreSQL `17`, `18`, and `19` (`19.0` recommended); `bunqueue doctor --pg` warns below `17`.
- **Automatic `min_compatible_version` schema backfill & fail-closed guard:** Startup idempotently backfills `min_compatible_version` on PostgreSQL `bunqueue_schema_migrations` (`22`) and `bunqueue_workflow_schema_migrations` (`2`) without locking live PostgreSQL data tables, and initializes SQLite `workflow_schema_migrations` (`2`) in an immediate transaction, enabling mixed-version rolling upgrades while failing closed on breaking bumps or drifted objects. SQLite `addColumnIfMissing()` propagates non-duplicate `ALTER TABLE` errors (`SQLITE_READONLY`, `SQLITE_BUSY`, `SQLITE_FULL`), and `WorkflowStore` closes its handle on init failure.
- **PostgreSQL `/ready` partition detection & degraded TCP shedding:** `GET /ready` flips to `503` after the internal derived stall bound `postgresHealthStallMs(config)` (`min(5000, max(1000, leaseDurationMs), max(1000, statementTimeoutMs))`, `5 s` at defaults, `1 s` floor) on silent partitions and returns `503 draining: true` on keep-alive during drain. PostgreSQL TCP servers run `storageHealthPollMs` (default `1_000 ms`) to shed open sockets on healthy -> degraded transitions and fast-fail storage commands (`'Storage unavailable'`). SQLite `diskFull` connections are unaffected.
- **PostgreSQL timeouts, PgBouncer fallback, and Workflow Engine lifecycle:** `PostgresWorkflowStore` lowers `connectionTimeout` from `10 s` to `5 s` with 4-attempt rollback-certain failover retry; `Engine.getHealth()` fails readiness on read-only standbys; `initializePostgresSchema()` applies a transaction-local `lock_timeout` floor of `min(statementTimeoutMs, 5000)` ms. Both queue and workflow PG pools fall back automatically on PgBouncer `08P01`; under `pool_mode = transaction`, configure timeouts at the role, database, or pooler level. PostgreSQL Workflow Engine anchors leases, waits, sleeps, deadlines, recovery, and retention to PostgreSQL `clock_timestamp()` instead of host `Date.now()`; `Engine.close(false)` drains in-flight wait/recovery/retention sweepers before closing the store; cross-pod `cancel()` on PostgreSQL preserves active remote leases until the remote step unwinds before Saga compensation. Transient broker/PG errors during post-advance enqueue, `subWorkflow` enqueue, or internal store writes schedule a `250 ms` retry instead of failing workflows; `waitForWorkflowCompletion()` rides out transient PG errors while enforcing `timeoutMs` immediately on hung polls, appending `(last transient store error: <detail>)` with `{ cause }` on timeout.
- **Strict TCP, MessagePack, HTTP, WebSocket, rate-limit, TLS, and Webhook SSRF bounds:** Enforces `16 KiB` pre-auth TCP frames (`64 MiB` post-auth), `1 MiB` `LineBuffer`, `Semaphore(50, 2048)`, `256`-char `reqId`, `10,000`-item batch caps, MessagePack depth `128`, BigInt `ext 0x42` (`1-32` bytes), central TCP command/argument validation (`queue` string, `Cron` `<= 256` chars, `RegisterWorker` `<= 256` / `queues <= 1,000`, `Heartbeat` stats, batch/query/webhook arg types), `16 MiB` HTTP bodies, anchored `^Bearer[ \t]+` auth parsing, `400` on malformed URI/non-object JSON, `POST /workers/:id/heartbeat` `400` on invalid JSON or `ok: false`, `POST /queues/:queue/jobs/bulk` `400` on invalid/`> 10,000` batches, `TRUST_PROXY=true` for forwarded headers, `50,000`-client rate limiter (rate-limiting non-settlement WebSocket commands and unauthenticated/invalid-JSON WS frames while exempting authenticated HTTP/WS lease settlement), WS `Subscribe`/`Unsubscribe` `'Not authenticated'` & auth-gated WS/TCP broadcasts, clamped SQLite pagination (`10_000_000` / `100_000`), `DlqShard.setStallConfig` key whitelisting, expired leaf cert rejection on `SIGHUP`, RFC 6890 Webhook SSRF filtering, and disabled `3xx` webhook redirects.
- **Group capacity (`group.maxSize`), `AddBatcher`, read-only queries, pulls, heartbeats, and crons:** `Queue.add()` bypasses `AddBatcher` for effective `durable: true`, `group.maxSize`, or `parent`; SQLite `addBulk()` rejects overflowing groups atomically; `pushJob()` and `pushJobBatch()` block cross-group, non-queued, and over-cap `dedup.replace` bypasses. `getQueueCount()` and `getJobs()` no longer auto-create phantom empty queues; disconnected TCP/HTTP/WS long-poll `PULL`/`PULLB` requests immediately return un-delivered jobs to `waiting`. Durationless PG heartbeats preserve claimed lease spans; `getQueueLimitStatus()` clamps expired/skewed `rateLimitTtl`; 6-field cron overlap intervals derive from `getNextCronRun(..., lastFire) - lastFire`.
- **Client runtime, multi-node `bunqueue top`, and `bunqueue-client` `0.2.5`:** `createJobProxy()` returns prototype-backed `TcpJobProxy` instances; `AckBatcher.stop()` rejects remaining buffered acks with `Error('AckBatcher stopped')`; `TcpClient`/`TcpConnectionPool` enforce `maxInFlight = 1` on `pipelining: false`, fail fast on `autoReconnect: false`, emit `'disconnected'` on `forceReconnect()`, throw `'Connection pool is closed'` when closed, and return an unsubscribe function from `onReconnect()`; `WorkerCircuitBreaker` admits one half-open probe at a time (`'Circuit breaker is half-open (probe in flight)'`); `BatchAccumulator` rejects with `'BatchAccumulator destroyed'` after `destroy()`; throwing event/hook listeners are isolated; `Bunqueue.close()` awaits `queue.disconnect()`; embedded `Worker.close()` skips the `100 ms` settle delay; `FlowProducer` and `SandboxedWorker` fall back to `BQ_TOKEN`/`BUNQUEUE_TOKEN`; `Worker.getNextJob(token?, { block: true })` blocks up to `pollTimeout`; TCP long-polls apply `minTimeout: pollTimeout + 10_000`; `Worker` bounds `groupBlockedBuffer`. `DashboardOverview` adds additive `cluster` metadata on PG brokers (`bunqueue top` adds `[8] Nodes` and `--nodes`, `--node`, `BUNQUEUE_NODES`, `BQ_NODES` up to `64` nodes). `bunqueue-client` `0.2.5` publishes separately via `sdk-release.yml`.

## Thanks to 1 contributor!

- [@egeominotti](https://github.com/egeominotti)

---

[← bunqueue v2.9.25](/blog/bunqueue-v2-9-25/) · [Full changelog](/changelog/) · [All posts](/blog/)
