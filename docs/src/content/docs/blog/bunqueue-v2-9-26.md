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

**bunqueue v2.9.26** is a focused production-stability, edge-security, and multi-node operations release spanning **`205` runtime source files**, **`93` test files**, and **`24` SDK files** since `v2.9.25`. Every change was driven by zero-collision destructive campaigns on freshly recreated Proxmox VMs (SQLite, standalone PostgreSQL `19.0` + PgBouncer, and `3`-AZ Kubernetes), formal model checking with **TLA+ / TLC**, `10,000`-seed Deterministic Simulation Testing (**DST**), `1,000,000`-iteration offline parser mutation fuzzing, and live adversarial wire fuzzing.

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

To hunt defects that survive synthetic unit suites, we destroyed and recreated clean Proxmox VMs before every test phase across SQLite, PostgreSQL `19.0` + PgBouncer, and a `3`-AZ Kubernetes cluster, alongside four verification layers: **TLA+ / TLC** (`193.69M` safety + `4.84M` liveness + `55,899` new client/workflow/TCP states, `0` errors), **`10,000`-seed DST** (`1,586,311` ops, `0` violations), **Jepsen linearizability** (`porcupine v1.3.1`, `759` concurrent ops / `450` jobs, `151/151` stale ACKs fenced, `0` lost), and **`10/10` 3-AZ Kubernetes enterprise chaos suites** totaling **`345,990` unique completed jobs** (+ `90` DLQ) and **`200` multi-pod workflows** (`0` lost).

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Proxmox Fresh-VM &amp; Active-Active HA</span>
<p class="k8s-iso-title">Zero-Collision Fresh-VM Chaos Topology &amp; Four-Layer Formal Verification</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 404" role="img" aria-labelledby="v2926-iso-chaos-title">
<title id="v2926-iso-chaos-title">2.5D isometric topology of bunqueue v2.9.26 fresh-VM Proxmox chaos verification across SQLite, PostgreSQL 17-19 with PgBouncer, 3-AZ Kubernetes, TLA+, DST, and Porcupine</title>
<polygon points="380,36 724,126 380,218 36,126" class="iso-platform" stroke-width="1.2" />
<text x="48" y="34" fill="var(--bqd-muted)" font-size="9.2" font-weight="700" class="k8s-iso-mono">
CLEAN PROXMOX VMs RECREATED BEFORE EVERY PHASE · SQLITE · PG 17-19 + PGBOUNCER · 3-AZ KUBERNETES
</text>
<g stroke-width="1.3">
<polygon points="128,88 184,108 128,128 72,108" class="iso-top-teal" />
<polygon points="72,108 128,128 128,156 72,136" class="iso-left-teal" />
<polygon points="128,128 184,108 184,136 128,156" class="iso-right-teal" />
<text x="128" y="106" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.8" font-weight="740">SQLite VM</text>
<text x="128" y="120" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="9" font-weight="720" class="k8s-iso-mono">6/6 PASS</text>
<rect x="20" y="176" width="216" height="98" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-emerald)" stroke-opacity="0.55" />
<text x="32" y="196" fill="var(--bqd-ink)" font-size="11" font-weight="740" class="k8s-iso-mono">5,080/5,080 qm stop · 0 lost</text>
<text x="32" y="214" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">8 MiB tmpfs ENOSPC heal</text>
<text x="32" y="232" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">3x SIGKILL: 301/301 (ok)</text>
<text x="32" y="250" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">59,182 jobs/s · 4.4 MiB WAL</text>
<text x="32" y="266" fill="var(--bqd-tone-emerald)" font-size="9.2" font-weight="700" class="k8s-iso-mono">OOMKilled 137: 40/40</text>
</g>
<g stroke-width="1.25">
<path d="M 294 114 C 314 130, 338 134, 354 140" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 380 96 L 380 132" class="iso-flow" stroke="var(--bqd-tone-pink)" />
<path d="M 466 114 C 446 130, 422 134, 406 140" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="3" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.6s" repeatCount="indefinite" path="M 294 114 C 314 130, 338 134, 354 140" />
</circle>
<circle r="3" fill="var(--bqd-tone-pink)">
<animateMotion dur="1.4s" begin="0.2s" repeatCount="indefinite" path="M 380 96 L 380 132" />
</circle>
<circle r="3" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.7s" begin="0.4s" repeatCount="indefinite" path="M 466 114 C 446 130, 422 134, 406 140" />
</circle>
<polygon points="294,68 332,82 294,96 256,82" class="iso-top-teal" />
<polygon points="256,82 294,96 294,114 256,100" class="iso-left-teal" />
<polygon points="294,96 332,82 332,100 294,114" class="iso-right-teal" />
<text x="294" y="85" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.6" font-weight="740" class="k8s-iso-mono">az-a</text>
<polygon points="380,48 418,62 380,76 342,62" class="iso-top-pink" />
<polygon points="342,62 380,76 380,94 342,80" class="iso-left-pink" />
<polygon points="380,76 418,62 418,80 380,94" class="iso-right-pink" />
<text x="380" y="65" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.6" font-weight="740" class="k8s-iso-mono">az-b</text>
<polygon points="466,68 504,82 466,96 428,82" class="iso-top-teal" />
<polygon points="428,82 466,96 466,114 428,100" class="iso-left-teal" />
<polygon points="466,96 504,82 504,100 466,114" class="iso-right-teal" />
<text x="466" y="85" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.6" font-weight="740" class="k8s-iso-mono">az-c</text>
<polygon points="380,132 436,147 380,162 324,147" class="iso-top-amber" />
<polygon points="324,147 380,162 380,178 324,163" class="iso-left-amber" />
<polygon points="380,162 436,147 436,163 380,178" class="iso-right-amber" />
<text x="380" y="150" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.4" font-weight="740" class="k8s-iso-mono">PgBouncer 08P01</text>
<path d="M 372 178 L 372 206" class="iso-flow" stroke="var(--bqd-tone-amber)" />
<path d="M 388 206 L 388 178" class="iso-flow-up" stroke="var(--bqd-tone-indigo)" />
<path d="M 294 218 L 294 256 A 86 18 0 0 0 466 256 L 466 218 Z" class="iso-left-indigo" />
<ellipse cx="380" cy="218" rx="86" ry="18" class="iso-top-indigo" />
<path d="M 294 237 A 86 18 0 0 0 466 237" fill="none" stroke="var(--bqd-tone-indigo)" stroke-width="1" opacity="0.55" />
<text x="380" y="222" text-anchor="middle" fill="var(--bqd-ink)" font-size="11.2" font-weight="740">PostgreSQL 17-19</text>
<text x="380" y="254" text-anchor="middle" fill="var(--bqd-tone-indigo)" font-size="9" font-weight="700" class="k8s-iso-mono">FOR KEY SHARE · v22</text>
</g>
<g stroke-width="1.3">
<polygon points="632,88 688,108 632,128 576,108" class="iso-top-indigo" />
<polygon points="576,108 632,128 632,156 576,136" class="iso-left-indigo" />
<polygon points="632,128 688,108 688,136 632,156" class="iso-right-indigo" />
<text x="632" y="106" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.4" font-weight="740">PG 19 &amp; K8s</text>
<text x="632" y="120" text-anchor="middle" fill="var(--bqd-tone-indigo)" font-size="9" font-weight="720" class="k8s-iso-mono">0 lost · 10/10</text>
<rect x="524" y="176" width="216" height="98" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-indigo)" stroke-opacity="0.55" />
<text x="536" y="196" fill="var(--bqd-ink)" font-size="11" font-weight="740" class="k8s-iso-mono">16/16 Sagas · 0 rollbacks</text>
<text x="536" y="214" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">PgBouncer 50/50 · 90 s skew</text>
<text x="536" y="232" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">Node stop 400/400 · 4.83 s heal</text>
<text x="536" y="250" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">16,943 jobs/s · PITR 0 leaks</text>
<text x="536" y="266" fill="var(--bqd-tone-indigo)" font-size="9.2" font-weight="700" class="k8s-iso-mono">Scale 4-&gt;6-&gt;2-&gt;4: 1,500/1,500</text>
</g>
<g stroke-width="1.2">
<rect x="20" y="292" width="174" height="98" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-emerald)" stroke-opacity="0.55" />
<text x="32" y="313" fill="var(--bqd-tone-emerald)" font-size="9.2" font-weight="740" class="k8s-iso-mono">LAYER 1 · TLA+ / TLC</text>
<text x="32" y="338" fill="var(--bqd-ink)" font-size="18" font-weight="780">193.69M</text>
<text x="32" y="357" fill="var(--bqd-muted)" font-size="9.2" class="k8s-iso-mono">+4.84M live · +55,899 new</text>
<text x="32" y="376" fill="var(--bqd-tone-emerald)" font-size="9.4" font-weight="700" class="k8s-iso-mono">0 invariant errors</text>
<rect x="202" y="292" width="174" height="98" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-indigo)" stroke-opacity="0.55" />
<text x="214" y="313" fill="var(--bqd-tone-indigo)" font-size="9.2" font-weight="740" class="k8s-iso-mono">LAYER 2 · DST SIM</text>
<text x="214" y="338" fill="var(--bqd-ink)" font-size="18" font-weight="780">1,586,311</text>
<text x="214" y="357" fill="var(--bqd-muted)" font-size="9.2" class="k8s-iso-mono">10,000 seeded runs</text>
<text x="214" y="376" fill="var(--bqd-tone-indigo)" font-size="9.4" font-weight="700" class="k8s-iso-mono">0 violations</text>
<rect x="384" y="292" width="174" height="98" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-pink)" stroke-opacity="0.55" />
<text x="396" y="313" fill="var(--bqd-tone-pink)" font-size="9.2" font-weight="740" class="k8s-iso-mono">LAYER 3 · PORCUPINE</text>
<text x="396" y="338" fill="var(--bqd-ink)" font-size="16.5" font-weight="780">LINEARIZABLE</text>
<text x="396" y="357" fill="var(--bqd-muted)" font-size="9.2" class="k8s-iso-mono">759 ops / 450 Jepsen jobs</text>
<text x="396" y="376" fill="var(--bqd-tone-pink)" font-size="9.4" font-weight="700" class="k8s-iso-mono">151/151 stale ACKs fenced</text>
<rect x="566" y="292" width="174" height="98" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-amber)" stroke-opacity="0.55" />
<text x="578" y="313" fill="var(--bqd-tone-amber)" font-size="9.2" font-weight="740" class="k8s-iso-mono">LAYER 4 · 3-AZ K8S</text>
<text x="578" y="338" fill="var(--bqd-ink)" font-size="18" font-weight="780">345,990</text>
<text x="578" y="357" fill="var(--bqd-muted)" font-size="9.2" class="k8s-iso-mono">+ 90 DLQ · 200 workflows</text>
<text x="578" y="376" fill="var(--bqd-tone-amber)" font-size="9.4" font-weight="700" class="k8s-iso-mono">0 lost · PDB 429: 200/200</text>
</g>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Verified end-to-end on clean Proxmox VMs:</strong> every figure traces to recorded TLA+/TLC runs, <code>10,000</code>-seed DST, Porcupine <code>v1.3.1</code> linearizability checks, and live SQLite / PostgreSQL <code>17-19</code> / <code>3</code>-AZ Kubernetes campaigns with <strong>0 invariant violations</strong>.</figcaption>
</figure>

## Five production chaos defects eliminated

Live fresh-VM Proxmox chaos testing exposed five subtle failure modes across the Workflow Engine, `AddBatcher`, PostgreSQL-backed TCP servers, and managed poolers, all reproduced `RED` and proved `GREEN` in v2.9.26.

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Chaos Self-Healing Architecture</span>
<p class="k8s-iso-title">Degraded PostgreSQL TCP Socket Shedding &amp; Workflow Transient Crash Isolation</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 290" role="img" aria-labelledby="v2926-iso-heal-title">
<title id="v2926-iso-heal-title">2.5D isometric comparison of degraded PostgreSQL TCP shedding and Workflow transient crash retry with PgBouncer 08P01 fallback in bunqueue v2.9.26</title>
<rect x="12" y="10" width="360" height="270" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="28" y="32" fill="var(--bqd-tone-rose)" font-size="9.8" font-weight="740" class="k8s-iso-mono">A · SILENT PARTITION TCP SHEDDING</text>
<g stroke-width="1.25">
<polygon points="74,104 114,118 74,132 34,118" class="iso-top-neutral" />
<polygon points="34,118 74,132 74,152 34,138" class="iso-left-neutral" />
<polygon points="74,132 114,118 114,138 74,152" class="iso-right-neutral" />
<text x="74" y="121" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.6" font-weight="740">TCP Client</text>
<polygon points="200,64 242,78 200,92 158,78" class="iso-top-rose" opacity="0.88" />
<polygon points="158,78 200,92 200,110 158,96" class="iso-left-rose" opacity="0.88" />
<polygon points="200,92 242,78 242,96 200,110" class="iso-right-rose" opacity="0.88" />
<text x="200" y="81" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="9" font-weight="740" class="k8s-iso-mono">503 SHED</text>
<path d="M 158 84 C 132 76, 114 82, 96 100" class="iso-flow" stroke="var(--bqd-tone-rose)" />
<text x="116" y="70" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="8.4" font-weight="700" class="k8s-iso-mono">1_000 ms shed</text>
<line x1="244" y1="80" x2="292" y2="86" stroke="var(--bqd-tone-rose)" stroke-width="1.6" stroke-dasharray="4 4" />
<circle cx="268" cy="83" r="9.5" fill="var(--bqd-panel)" stroke="var(--bqd-tone-rose)" stroke-width="1.5" />
<text x="268" y="86.5" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="11" font-weight="800">×</text>
<text x="278" y="61" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="8.2" font-weight="700" class="k8s-iso-mono">iptables DROP</text>
<path d="M 296 86 L 296 118 A 30 8 0 0 0 356 118 L 356 86 Z" class="iso-left-indigo" />
<ellipse cx="326" cy="86" rx="30" ry="8" class="iso-top-indigo" />
<text x="326" y="90" text-anchor="middle" fill="var(--bqd-ink)" font-size="9" font-weight="740">PG 19</text>
<polygon points="212,146 256,161 212,176 168,161" class="iso-top-teal" />
<polygon points="168,161 212,176 212,194 168,179" class="iso-left-teal" />
<polygon points="212,176 256,161 256,179 212,194" class="iso-right-teal" />
<text x="212" y="164" text-anchor="middle" fill="var(--bqd-ink)" font-size="9" font-weight="740" class="k8s-iso-mono">200 READY</text>
<path d="M 114 134 C 134 152, 148 158, 166 161" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="3" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.4s" repeatCount="indefinite" path="M 114 134 C 134 152, 148 158, 166 161" />
</circle>
<path d="M 256 160 C 286 154, 308 144, 322 126" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="2.8" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.5s" begin="0.3s" repeatCount="indefinite" path="M 256 160 C 286 154, 308 144, 322 126" />
</circle>
</g>
<text x="28" y="224" fill="var(--bqd-ink)" font-size="10.8" font-weight="700">30 s Command timeout -&gt; 0 timeouts</text>
<text x="28" y="242" fill="var(--bqd-muted)" font-size="9.4" class="k8s-iso-mono">abandonJobsOnClose = true · 500 ms force-close</text>
<text x="28" y="262" fill="var(--bqd-tone-emerald)" font-size="9.4" font-weight="700" class="k8s-iso-mono">TLC TcpDegradedShedding: 184 states · 0 errors</text>
<rect x="388" y="10" width="360" height="270" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="404" y="32" fill="var(--bqd-tone-indigo)" font-size="9.8" font-weight="740" class="k8s-iso-mono">B · WORKFLOW CRASH &amp; PGBOUNCER 08P01</text>
<g stroke-width="1.25">
<path d="M 432 92 C 432 54, 496 54, 496 92" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="3" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.5s" repeatCount="indefinite" path="M 432 92 C 432 54, 496 54, 496 92" />
</circle>
<text x="464" y="54" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="8.6" font-weight="700" class="k8s-iso-mono">250 ms retry</text>
<polygon points="464,94 510,109 464,124 418,109" class="iso-top-indigo" />
<polygon points="418,109 464,124 464,144 418,129" class="iso-left-indigo" />
<polygon points="464,124 510,109 510,129 464,144" class="iso-right-indigo" />
<text x="464" y="112" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.8" font-weight="740">Workflow</text>
<line x1="464" y1="146" x2="464" y2="180" stroke="var(--bqd-tone-rose)" stroke-width="1.5" stroke-dasharray="4 4" />
<circle cx="464" cy="164" r="9" fill="var(--bqd-panel)" stroke="var(--bqd-tone-rose)" stroke-width="1.5" />
<text x="464" y="167.5" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="11" font-weight="800">×</text>
<text x="464" y="195" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="8.6" font-weight="700" class="k8s-iso-mono">No spurious Saga rollback</text>
<path d="M 512 110 L 552 110" class="iso-flow" stroke="var(--bqd-tone-amber)" />
<circle r="2.8" fill="var(--bqd-tone-amber)">
<animateMotion dur="1.3s" repeatCount="indefinite" path="M 512 110 L 552 110" />
</circle>
<polygon points="594,94 636,109 594,124 552,109" class="iso-top-amber" />
<polygon points="552,109 594,124 594,142 552,127" class="iso-left-amber" />
<polygon points="594,124 636,109 636,127 594,142" class="iso-right-amber" />
<text x="594" y="112" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.2" font-weight="740" class="k8s-iso-mono">08P01</text>
<text x="594" y="158" text-anchor="middle" fill="var(--bqd-tone-amber)" font-size="8.4" font-weight="700" class="k8s-iso-mono">auto fallback</text>
<path d="M 638 110 L 668 110" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="2.8" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.3s" begin="0.3s" repeatCount="indefinite" path="M 638 110 L 668 110" />
</circle>
<path d="M 670 98 L 670 132 A 32 9 0 0 0 734 132 L 734 98 Z" class="iso-left-indigo" />
<ellipse cx="702" cy="98" rx="32" ry="9" class="iso-top-indigo" />
<text x="702" y="102" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.2" font-weight="740">PG 19</text>
</g>
<text x="404" y="224" fill="var(--bqd-ink)" font-size="10.8" font-weight="700">16/16 Sagas survive DB qm stop (0 rollbacks)</text>
<text x="404" y="242" fill="var(--bqd-muted)" font-size="9.4" class="k8s-iso-mono">PgBouncer sess/tx: 50/50 · 4-attempt failover</text>
<text x="404" y="262" fill="var(--bqd-tone-emerald)" font-size="9.4" font-weight="700" class="k8s-iso-mono">TLC WorkflowTransientCrash: 429 states · 0 errors</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Left:</strong> PostgreSQL TCP brokers shed stale sockets on silent <code>iptables -j DROP</code> partitions so clients fail over immediately instead of stalling <code>30 s</code>. <strong>Right:</strong> Transient DB/broker disconnects retry on <code>250 ms</code> backoff and fall back cleanly behind PgBouncer <code>08P01</code> without triggering spurious Saga rollbacks.</figcaption>
</figure>

1. **Workflow Engine transient crash & `waitForCompletion()` durability:** Post-advance `enqueueWorkflowStep()` failures schedule a `250 ms` retry via `scheduleTimeoutCheck()` instead of marking healthy executions `failed` and firing spurious Saga rollbacks. Internal store/lease writes and `subWorkflow` transient broker/PG enqueues are isolated via `WorkflowStoreTransientError`, `runWorkflowStoreOp()`, and `runWorkflowEnqueueOp()` (user step errors and non-transient errors still fail and roll back cleanly, preserving synchronous SQLite `failAndRelease` atomicity). `waitForWorkflowCompletion()` rides out transient PostgreSQL disconnects during `ensureReady()` and polling while enforcing `timeoutMs` immediately even on hung DB polls (TLC `WorkflowTransientCrash`: `429` generated / `238` distinct states, `0` errors).
2. **Atomic `group.maxSize` across `Queue.add()` and `addBulk()`:** `Queue.add()` bypasses `AddBatcher` whenever effective options (merged with `defaultJobOptions`) set `durable: true`, `group.maxSize`, or `parent`, eliminating phantom jobs and collateral rejections in the same `PUSHB` window. On SQLite, `validateBatchGroupCapacity()` (backed by `DependencyResultTracker.hasLiveConsumersExcept()`) validates full batches synchronously before mutating shard state, and both `pushJob()` and `pushJobBatch()` enforce `sameGroupQueuedReplacement` to close cross-group, non-queued, and over-cap `dedup.replace` bypasses.
3. **Degraded PostgreSQL TCP connection shedding:** On silent `iptables -j DROP` partitions, `PostgresStorageHealthTracker` flips `GET /ready` to `503` after the internal derived stall bound `postgresHealthStallMs(config)` (`5 s` at defaults, `1 s` floor), and PostgreSQL TCP servers run an `.unref()`'d `storageHealthPollMs` watchdog (default `1_000 ms`) that sheds pre-existing TCP sockets with per-socket `abandonJobsOnClose = true` (leaving remote PG leases intact) and fast-fails storage commands (`'Storage unavailable'` + `socket.end()` with a `500 ms` force-terminate fallback, including pipelined `[Auth, PUSH]` batches and fail-closed `getStorageStatus()` throws). Under live `3`-AZ `iptables -j DROP`, `30 s` `Command timeout` stalls dropped to **`0`** (TLC `TcpDegradedShedding`: `184` generated / `98` distinct states, `0` errors).
4. **Automatic PgBouncer / RDS Proxy / Supabase Pooler fallback:** `connectPostgresWithPoolerFallback()` and `WorkflowPgPoolManager` detect `08P01` (`unsupported startup parameter`), serialize fallback swaps safely across concurrent `ping()`, `ensureReady()`, `57P03` failover backoffs, and `close()`, and retry once with pooler-safe startup parameters (`application_name` only + best-effort initial-connection `SET` timeouts). Verified live on PgBouncer session and transaction modes (`50/50` each).
5. **PostgreSQL 17-19 MVCC, prune storms, deadlocks, and rolling schema safety:** Switched `lockPostgresBrokerSession()` to `FOR KEY SHARE` (eliminating `bunqueue_brokers` heartbeat lock convoys), replaced full-queue completion/DLQ prune reloads and `pushFlow()` refreshes with targeted ID events/refreshes, eliminated cross-queue `40P01` metric deadlocks, preserved claimed lease spans on durationless PostgreSQL heartbeats, fixed 6-field sub-minute cron overlap intervals, raised `initializePostgresSchema()`'s transaction-local `lock_timeout` floor to `min(statementTimeoutMs, 5000)` ms, and added `min_compatible_version` expand-and-contract schema checks across PostgreSQL queue (`v22`), PostgreSQL workflow (`v2`), and SQLite workflow (`v2`) stores.

| Production scenario | Before (`v2.9.25`) | After (`v2.9.26`) |
| --- | --- | --- |
| Silent `iptables -j DROP` on PG pod | `30 s` `Command timeout` stalls on open sockets | **`0`** `Command timeout`s (`503` + `1_000 ms` TCP shed) |
| DB VM `qm stop` mid-Workflow Saga | Transient disconnect could fail & roll back Saga | **`16/16` Sagas completed** (`0` rollbacks, `250 ms` retry) |
| Default PgBouncer / managed PG pooler | Startup rejected with `08P01` startup param error | **Auto-fallback** (`50/50` session & `50/50` transaction) |
| `5`-byte pre-auth MessagePack OOM bomb | Up to `761 MB` RSS allocated before auth | **Blocked pre-alloc** (`O(N)` pre-validator, `16 KiB` pre-auth) |
| `bunqueue-client` bundle & idle Node v26 | `0.2.4` baseline footprint | **`-21.9%`** dist JS, **`-21.4%`** unpacked, **`+7-22%`** idle throughput |
| Multi-node `bunqueue top` monitoring | Single broker endpoint only | **Auto PG discovery** + up to **`64`** parallel nodes (`[8] Nodes`) |

## Protocol-wide security hardening and `bunqueue-client` `0.2.5`

v2.9.26 hardens every network ingress boundary (MessagePack, TCP, HTTP, WebSocket, Auth, Rate Limiter, TLS, and Webhook SSRF) and pairs the broker with **`bunqueue-client` `0.2.5`**, verified by `4` TLA+/TLC specs (`55,286` states, `0` errors).

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Edge Security &amp; Client Footprint</span>
<p class="k8s-iso-title">Zero-Allocation Wire Defense Pipeline &amp; bunqueue-client 0.2.5 Reductions</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 352" role="img" aria-labelledby="v2926-iso-sec-title">
<title id="v2926-iso-sec-title">2.5D isometric edge security defense pipeline and measured bunqueue-client 0.2.5 bundle and throughput improvements in bunqueue v2.9.26</title>
<polygon points="380,26 734,98 380,172 26,98" class="iso-platform" stroke-width="1.2" />
<g stroke-width="1.25">
<polygon points="94,76 142,92 94,108 46,92" class="iso-top-rose" />
<polygon points="46,92 94,108 94,128 46,112" class="iso-left-rose" />
<polygon points="94,108 142,92 142,112 94,128" class="iso-right-rose" />
<text x="94" y="95" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="9.6" font-weight="740">Untrusted</text>
<text x="94" y="148" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="8.6" font-weight="700" class="k8s-iso-mono">5-byte OOM (761 MB)</text>
<text x="94" y="162" text-anchor="middle" fill="var(--bqd-muted)" font-size="8.4" class="k8s-iso-mono">11-byte UTF-8 gadget</text>
<line x1="146" y1="94" x2="210" y2="94" stroke="var(--bqd-tone-rose)" stroke-width="1.6" stroke-dasharray="4 4" />
<circle cx="178" cy="94" r="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-rose)" stroke-width="1.6" />
<text x="178" y="97.5" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="11.5" font-weight="800">×</text>
<polygon points="274,74 332,92 274,110 216,92" class="iso-top-amber" />
<polygon points="216,92 274,110 274,132 216,114" class="iso-left-amber" />
<polygon points="274,110 332,92 332,114 274,132" class="iso-right-amber" />
<text x="274" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.6" font-weight="740">O(N) Frame Gate</text>
<text x="274" y="150" text-anchor="middle" fill="var(--bqd-tone-amber)" font-size="8.6" font-weight="700" class="k8s-iso-mono">16 KiB pre / 64 MiB post</text>
<text x="274" y="164" text-anchor="middle" fill="var(--bqd-muted)" font-size="8.4" class="k8s-iso-mono">depth 128 · 10,000 batch</text>
<path d="M 336 94 L 414 94" class="iso-flow" stroke="var(--bqd-tone-amber)" />
<circle r="3" fill="var(--bqd-tone-amber)">
<animateMotion dur="1.4s" repeatCount="indefinite" path="M 336 94 L 414 94" />
</circle>
<polygon points="478,74 538,92 478,110 418,92" class="iso-top-indigo" />
<polygon points="418,92 478,110 478,132 418,114" class="iso-left-indigo" />
<polygon points="478,110 538,92 538,114 478,132" class="iso-right-indigo" />
<text x="478" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.6" font-weight="740">Auth · SSRF · TLS</text>
<text x="478" y="150" text-anchor="middle" fill="var(--bqd-tone-indigo)" font-size="8.6" font-weight="700" class="k8s-iso-mono">SHA-256 · 50,000 cap</text>
<text x="478" y="164" text-anchor="middle" fill="var(--bqd-muted)" font-size="8.4" class="k8s-iso-mono">RFC 6890 · no 3xx · cert</text>
<path d="M 542 94 L 606 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="3.2" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.4s" begin="0.3s" repeatCount="indefinite" path="M 542 94 L 606 94" />
</circle>
<polygon points="664,74 718,92 664,110 610,92" class="iso-top-teal" />
<polygon points="610,92 664,110 664,132 610,114" class="iso-left-teal" />
<polygon points="664,110 718,92 718,114 664,132" class="iso-right-teal" />
<text x="664" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.2" font-weight="740">bunqueue</text>
<text x="664" y="150" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="8.6" font-weight="700" class="k8s-iso-mono">1,000,000-iter fuzzer</text>
<text x="664" y="164" text-anchor="middle" fill="var(--bqd-muted)" font-size="8.4" class="k8s-iso-mono">0 crashes · 0 bypasses</text>
</g>
<rect x="16" y="188" width="356" height="150" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="32" y="210" fill="var(--bqd-tone-amber)" font-size="9.6" font-weight="740" class="k8s-iso-mono">ENFORCED PROTOCOL &amp; NETWORK CEILINGS</text>
<text x="32" y="236" fill="var(--bqd-body)" font-size="10.2" class="k8s-iso-mono">Pre-auth OOM bomb</text>
<text x="356" y="236" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10.2" font-weight="700" class="k8s-iso-mono">761 MB -&gt; blocked</text>
<text x="32" y="260" fill="var(--bqd-body)" font-size="10.2" class="k8s-iso-mono">HTTP body / LineBuffer</text>
<text x="356" y="260" text-anchor="end" fill="var(--bqd-ink)" font-size="10.2" class="k8s-iso-mono">16 MiB / 1 MiB</text>
<text x="32" y="284" fill="var(--bqd-body)" font-size="10.2" class="k8s-iso-mono">Per-connection concurrency</text>
<text x="356" y="284" text-anchor="end" fill="var(--bqd-ink)" font-size="10.2" class="k8s-iso-mono">Semaphore(50, 2048)</text>
<text x="32" y="308" fill="var(--bqd-body)" font-size="10.2" class="k8s-iso-mono">Proxy IP / SQLite clamp</text>
<text x="356" y="308" text-anchor="end" fill="var(--bqd-tone-indigo)" font-size="10.2" class="k8s-iso-mono">TRUST_PROXY / 10_000_000</text>
<text x="32" y="328" fill="var(--bqd-muted)" font-size="9" class="k8s-iso-mono">reqId &lt;= 256 chars · 100_000 max page limit</text>
<rect x="388" y="188" width="356" height="150" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="404" y="210" fill="var(--bqd-tone-indigo)" font-size="9.6" font-weight="740" class="k8s-iso-mono">BUNQUEUE-CLIENT 0.2.5 (557 PACKED FILES)</text>
<text x="404" y="236" fill="var(--bqd-ink)" font-size="10.2" font-weight="640">Dist JS Bundle</text>
<text x="728" y="236" text-anchor="end" fill="var(--bqd-tone-indigo)" font-size="10.2" font-weight="700" class="k8s-iso-mono">-21.9% bytes</text>
<rect x="404" y="243" width="324" height="7" rx="3.5" fill="var(--bqd-line)" />
<rect x="404" y="243" width="253" height="7" rx="3.5" fill="var(--bqd-tone-indigo)" />
<text x="404" y="271" fill="var(--bqd-ink)" font-size="10.2" font-weight="640">Unpacked Tarball (1.95 MB / 0.49 MB)</text>
<text x="728" y="271" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10.2" font-weight="700" class="k8s-iso-mono">-21.4% unpacked</text>
<rect x="404" y="278" width="324" height="7" rx="3.5" fill="var(--bqd-line)" />
<rect x="404" y="278" width="255" height="7" rx="3.5" fill="var(--bqd-tone-emerald)" />
<text x="404" y="306" fill="var(--bqd-ink)" font-size="10.2" font-weight="640">Idle Node v26 Throughput</text>
<text x="728" y="306" text-anchor="end" fill="var(--bqd-tone-pink)" font-size="10.2" font-weight="700" class="k8s-iso-mono">+7-22% faster</text>
<rect x="404" y="313" width="324" height="7" rx="3.5" fill="var(--bqd-line)" />
<rect x="404" y="313" width="286" height="7" rx="3.5" fill="var(--bqd-tone-pink)" />
<text x="404" y="332" fill="var(--bqd-muted)" font-size="8.4" class="k8s-iso-mono">4 client TLC models: 55,286 states (14,467 distinct), 0 errors</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Defense in depth before allocation:</strong> hostile frames are rejected in <code>O(N)</code> before <code>msgpackr</code> deserialization or auth, paired with a leaner, formally verified <code>bunqueue-client</code> <code>0.2.5</code> transport.</figcaption>
</figure>

- **Zero-allocation MessagePack pre-validator:** Checks every container length header in `O(N)` before `msgpackr` allocates, blocking `5`-byte pre-auth `array32`/`map32` OOM bombs (`761 MB` RSS eliminated), disallowed extensions (`0x62`, `0x69`, `0x70`, `0x72`), `structuredClone`, an `11`-byte UTF-8 cursor-desync gadget on musl/compiled runtimes, trailing bytes, and non-primitive `Map` keys.
- **Hardened TCP, HTTP, WebSocket, TLS, and Webhook SSRF:** Enforces `16 KiB` pre-auth TCP frames (`64 MiB` post-auth), `1 MiB` `LineBuffer`, `Semaphore(50, 2048)`, `10,000`-item batch caps, SHA-256 `constantTimeEqual`, `16 MiB` HTTP bodies, `TRUST_PROXY=true`-gated proxy headers, `50,000`-client rate-limiter cap, clamped SQLite pagination (`10_000_000` / `100_000`), expired leaf certificate rejection on `SIGHUP`, full 8-hextet RFC 6890 IPv4/IPv6 Webhook SSRF filtering with delivery-time DNS checks, and disabled HTTP `3xx` redirects.
- **`bunqueue-client` `0.2.5`:** Adds canonical `{ connection }` + `BQ_TOKEN`/`BUNQUEUE_TOKEN` `BrokerAdmin` (`7` new inspection/limit/readiness methods), `getHealth(): PoolHealth | null`, `QueueEventsOptions.eventTypes`, `TcpConnectionPool.hello()`, `waitUntilReady()` on `Bunqueue`/`SandboxedWorker`/`Forwarder`, and cross-entry `UnrecoverableError`, while cutting dist JS bytes by **`-21.9%`** and unpacked tarball size by **`-21.4%`** (`1.95 MB` unpacked / `0.49 MB` packed).

## Multi-node `bunqueue top`, rolling schemas, and Kubernetes docs

`bunqueue top` now discovers PostgreSQL peer brokers automatically through a single Kubernetes Service VIP via the additive `DashboardOverview.cluster` payload (zero schema migrations) or polls up to **`64`** endpoints directly in parallel, complete with the interactive **`[8] Nodes`** view, duplicate-VIP `brokerId` deduplication, worst-case `p95`/`p99` fleet latency, parallel `M` compaction, and a `3`-node `--demo` mode.

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Multi-Node Observability &amp; Rolling Upgrades</span>
<p class="k8s-iso-title">Single-VIP Peer Discovery, 64-Node Parallel Polling &amp; Expand-and-Contract Schema</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 278" role="img" aria-labelledby="v2926-iso-top-title">
<title id="v2926-iso-top-title">2.5D isometric architecture of multi-node bunqueue top peer discovery and zero-downtime min_compatible_version rolling upgrades in bunqueue v2.9.26</title>
<polygon points="184,38 350,124 184,212 18,124" class="iso-platform" stroke-width="1.2" />
<g stroke-width="1.25">
<polygon points="104,64 146,78 104,92 62,78" class="iso-top-teal" />
<polygon points="62,78 104,92 104,110 62,96" class="iso-left-teal" />
<polygon points="104,92 146,78 146,96 104,110" class="iso-right-teal" />
<text x="104" y="81" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.2" font-weight="740" class="k8s-iso-mono">pod-1 vN</text>
<polygon points="214,64 256,78 214,92 172,78" class="iso-top-teal" />
<polygon points="172,78 214,92 214,110 172,96" class="iso-left-teal" />
<polygon points="214,92 256,78 256,96 214,110" class="iso-right-teal" />
<text x="214" y="81" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.2" font-weight="740" class="k8s-iso-mono">pod-2 vN</text>
<polygon points="104,142 148,157 104,172 60,157" class="iso-top-pink" />
<polygon points="60,157 104,172 104,190 60,175" class="iso-left-pink" />
<polygon points="104,172 148,157 148,175 104,190" class="iso-right-pink" />
<text x="104" y="160" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.2" font-weight="740" class="k8s-iso-mono">pod-3 vN+1</text>
<path d="M 192 152 L 192 186 A 64 14 0 0 0 320 186 L 320 152 Z" class="iso-left-indigo" />
<ellipse cx="256" cy="152" rx="64" ry="14" class="iso-top-indigo" />
<text x="256" y="156" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.8" font-weight="740">PostgreSQL 17-19</text>
<text x="256" y="185" text-anchor="middle" fill="var(--bqd-tone-indigo)" font-size="8.4" font-weight="700" class="k8s-iso-mono">min_compatible v22/v2</text>
<path d="M 214 110 L 242 138" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
<path d="M 150 164 L 190 166" class="iso-flow" stroke="var(--bqd-tone-pink)" />
<path d="M 258 84 C 310 84, 332 102, 366 112" class="iso-flow" stroke="var(--bqd-tone-pink)" />
<circle r="3" fill="var(--bqd-tone-pink)">
<animateMotion dur="1.5s" repeatCount="indefinite" path="M 258 84 C 310 84, 332 102, 366 112" />
</circle>
<polygon points="424,96 478,114 424,132 370,114" class="iso-top-pink" />
<polygon points="370,114 424,132 424,154 370,136" class="iso-left-pink" />
<polygon points="424,132 478,114 478,136 424,154" class="iso-right-pink" />
<text x="424" y="117" text-anchor="middle" fill="var(--bqd-ink)" font-size="10" font-weight="740">Service VIP</text>
<text x="424" y="172" text-anchor="middle" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">DashboardOverview</text>
<text x="424" y="185" text-anchor="middle" fill="var(--bqd-tone-pink)" font-size="8.6" font-weight="700" class="k8s-iso-mono">.cluster (0 migrations)</text>
<path d="M 482 106 L 566 106" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="3.2" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.4s" repeatCount="indefinite" path="M 482 106 L 566 106" />
</circle>
<text x="524" y="95" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="8.6" font-weight="700" class="k8s-iso-mono">p95/p99 + peers</text>
<path d="M 566 126 L 482 126" class="iso-flow-up" stroke="var(--bqd-tone-amber)" />
<text x="524" y="142" text-anchor="middle" fill="var(--bqd-tone-amber)" font-size="8.4" font-weight="700" class="k8s-iso-mono">M compact</text>
<polygon points="650,90 726,114 650,138 574,114" class="iso-top-teal" />
<polygon points="574,114 650,138 650,166 574,142" class="iso-left-teal" />
<polygon points="650,138 726,114 726,142 650,166" class="iso-right-teal" />
<text x="650" y="112" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.8" font-weight="740" class="k8s-iso-mono">bunqueue top</text>
<text x="650" y="126" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="9.2" font-weight="740" class="k8s-iso-mono">[8] Nodes</text>
<text x="650" y="186" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="8.8" font-weight="700" class="k8s-iso-mono">Up to 64 endpoints</text>
<text x="650" y="200" text-anchor="middle" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">3-node --demo · --json</text>
</g>
<rect x="18" y="226" width="724" height="38" rx="8" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.1" />
<text x="380" y="249" text-anchor="middle" fill="var(--bqd-body)" font-size="8.2" font-weight="650" class="k8s-iso-mono">Mixed-version RollingUpdate safe (1 &lt;= min_compatible_version &lt;= vN) · brokerId VIP dedup · --nodes / --node / BUNQUEUE_NODES / BQ_NODES</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Zero-config fleet visibility:</strong> point <code>bunqueue top</code> at one Kubernetes Service VIP for automatic PostgreSQL peer discovery, or poll up to <code>64</code> brokers directly in parallel while mixed-version rolling upgrades stay safe under <code>min_compatible_version</code>.</figcaption>
</figure>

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

[← bunqueue v2.9.25](/blog/bunqueue-v2-9-25/) · [Release on GitHub](https://github.com/egeominotti/bunqueue/releases/tag/v2.9.26) · [Commits since v2.9.25](https://github.com/egeominotti/bunqueue/compare/v2.9.25...v2.9.26) · [Full changelog](/changelog/) · [All posts](/blog/)
