---
title: 'Server Mode: SQLite or PostgreSQL over TCP & HTTP'
description: 'Run bunqueue as a standalone SQLite broker or a PostgreSQL 16-19 multi-broker fleet with TCP and HTTP APIs, token auth, Docker, and graceful shutdown.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/server.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">server · standalone</span>
  <h1 class="bq-hero-h1 bq-bench-h1">One server API. <em>One or many brokers.</em></h1>
  <p class="bq-hero-sub">Run bunqueue as a standalone service so multiple apps, workers, and polyglot SDKs share queues over TCP and HTTP.</p>
</div>

Embedded mode ties a queue to one Bun process. Server mode runs bunqueue as a dedicated broker so your API adds jobs from one service, workers scale independently in another, and clients in any supported language connect over the network.

Every broker exposes two listeners: **6789** (binary MessagePack TCP for SDK clients) and **6790** (HTTP REST API, health probes, and Prometheus metrics).

## Quick start

```bash
# In-memory development server (TCP 6789, HTTP 6790)
bunqueue start

# Single durable SQLite broker
bunqueue start \
  --tcp-port 6789 \
  --http-port 6790 \
  --data-path ./data/queue.db

# PostgreSQL 16-19 multi-broker (unique BUNQUEUE_BROKER_ID per process)
BUNQUEUE_POSTGRES_URL='postgres://bunqueue:secret@postgres:5432/bunqueue' \
BUNQUEUE_POSTGRES_NAMESPACE=production \
BUNQUEUE_BROKER_ID=broker-a \
bunqueue start
```

Always configure durable storage in production: pass `--data-path` for one-file SQLite WAL persistence, or set `BUNQUEUE_POSTGRES_URL` for multi-broker PostgreSQL 16-19 (PostgreSQL 19.0 is recommended). Without either, jobs live only in memory and are lost on restart. See [Storage Backends](/guide/databases/).

## Common CLI flags

| Flag | Default | Description |
| --- | --- | --- |
| `--tcp-port <port>` | `6789` | TCP protocol port for SDK clients |
| `--http-port <port>` | `6790` | HTTP port for REST, `/health`, and `/prometheus` |
| `--host <addr>` | `0.0.0.0` | Network bind address |
| `--data-path <path>` | (memory) | SQLite database file path (creates `-wal` and `-shm` sidecars) |
| `--auth-tokens <list>` | (none) | Comma-separated bearer/TCP tokens |
| `--tls-cert <path>` | (none) | PEM certificate for native TLS (requires `--tls-key`) |
| `--tls-key <path>` | (none) | PEM private key for native TLS (requires `--tls-cert`) |
| `--completed-retention-ms <ms>` | disabled | Automatic SQLite cleanup age for completed jobs |
| `--max-completed-jobs <n>` | `50000` | In-memory hot cache size (does not prune disk rows) |

Precedence when the same option appears in multiple places: **CLI flags > `bunqueue.config.ts` > environment variables > defaults**. Invalid settings fail fast before any port opens. Full references: [Configuration File](/guide/configuration/) and [Environment Variables](/guide/env-vars/).

## Run with Docker

Pin the version tag so server and client rollouts stay aligned:

```bash
docker run -d --name bunqueue \
  -p 6789:6789 -p 6790:6790 \
  -v bunqueue-data:/app/data \
  ghcr.io/egeominotti/bunqueue:2.9.24
```

The multi-arch image (`linux/amd64` and `linux/arm64`) is published to both GHCR (`ghcr.io/egeominotti/bunqueue:2.9.24`) and Docker Hub (`egeominotti/bunqueue:2.9.24`). For Kubernetes, Compose, systemd, PM2, and distroless variants, see the [Deployment Guide](/guide/deployment/).

## Connect from your app

Omit `embedded: true` to connect to `localhost:6789` over TCP:

```typescript
import { Queue, Worker } from 'bunqueue/client';

const connection = {
  host: process.env.BUNQUEUE_HOST ?? '127.0.0.1',
  port: 6789,
  token: process.env.BUNQUEUE_TOKEN, // Required when AUTH_TOKENS is set
};

const queue = new Queue('tasks', { connection });
const worker = new Worker(
  'tasks',
  async (job) => {
    console.log('Processing:', job.data);
    return { ok: true };
  },
  { connection, concurrency: 10 }
);

await queue.add('sync', { accountId: 'acc_42' });
```

Using Node.js, Deno, Cloudflare Workers, Python, PHP, Go, Rust, or Elixir? See the [Client SDKs](/guide/sdks/).

## Authentication and config file

Without `AUTH_TOKENS`, any caller that can reach port 6789 or 6790 can control your queues. Set tokens via environment variables or a `bunqueue.config.ts` file auto-discovered by `bunqueue start`:

```typescript
import { defineConfig } from 'bunqueue';

export default defineConfig({
  server: { tcpPort: 6789, httpPort: 6790 },
  auth: { tokens: [process.env.AUTH_TOKEN!] },
  storage: { dataPath: './data/queue.db' },
});
```

Pair token authentication with [Native TLS](/guide/tls/) or private networking. See [Security](/security/).

## Graceful shutdown

On `SIGINT` or `SIGTERM`, the server:

1. Stops accepting new connections and stops leasing new jobs while keeping active worker connections open for `ACK`, `FAIL`, and heartbeats.
2. Waits up to `SHUTDOWN_TIMEOUT_MS` (default `30000` ms) for active jobs to finish; jobs still running past the deadline are recovered on the next start or lease scan.
3. Closes TCP and HTTP listeners.
4. Flushes SQLite write buffers (or drains admitted PostgreSQL operations and releases broker leases) and exits cleanly.

When TLS is enabled, `SIGHUP` reloads the certificate and private key from disk without dropping connections. See [Renewing certificates](/guide/tls/#renewing-certificates).

## Connect AI agents (MCP)

AI coding assistants can manage a live broker through the bundled MCP server over TCP:

```bash
bun add bunqueue @modelcontextprotocol/sdk
claude mcp add bunqueue -- bunx --package=bunqueue bunqueue-mcp
```

Set `BUNQUEUE_MODE=tcp`, `BUNQUEUE_HOST`, `BUNQUEUE_PORT`, and `BUNQUEUE_TOKEN` to point agents at your broker. Agents receive 79 tools covering jobs, queues, DLQ triage, crons, workflows, and broker telemetry. See the [MCP Server Guide](/guide/mcp/).

:::tip[Next Steps]
- [Deployment Guide](/guide/deployment/): Docker, Kubernetes, systemd, and PM2 recipes
- [Storage Backends](/guide/databases/): SQLite WAL vs PostgreSQL 16-19 multi-broker
- [Production Readiness](/guide/production/): crash guarantees and go-live checklist
- [Monitoring](/guide/monitoring/): health probes, Prometheus metrics, and `bunqueue top`
:::
