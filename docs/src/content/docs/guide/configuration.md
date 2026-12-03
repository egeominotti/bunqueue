---
title: 'bunqueue.config.ts: Typed Server Configuration File'
description: 'Centralize every bunqueue standalone server setting in one typed bunqueue.config.ts: ports, auth, SQLite or PostgreSQL 17-19 storage, CORS, S3 backups, and timeouts.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/configuration.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">server · configuration</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Server configuration in one typed <em>file.</em></h1>
  <p class="bq-hero-sub">Configure the standalone bunqueue server from a single typed <code>bunqueue.config.ts</code> with full IntelliSense. Every section is optional.</p>
</div>

This file configures the **standalone server** ([Server Mode](/guide/server/)). Embedded mode passes options directly to `new Queue(...)` and `new Worker(...)`.

## Quick start

Create `bunqueue.config.ts` in your project root:

```typescript
import { defineConfig } from 'bunqueue';

export default defineConfig({
  server: {
    tcpPort: 6789,
    httpPort: 6790,
    host: '0.0.0.0',
  },
  auth: {
    tokens: [process.env.BUNQUEUE_AUTH_TOKEN!],
    requireAuthForMetrics: true,
  },
  storage: {
    dataPath: './data/queue.db',
  },
  logging: {
    level: 'info',
    format: 'json',
  },
});
```

Run `bunqueue start` and the file is auto-discovered (`bunqueue.config.ts`, then `.js`, then `.mjs`). To load a specific file:

```bash
bunqueue start --config ./config/production.config.ts
# Short form: bunqueue start -c ./config/staging.config.ts
```

`defineConfig` is exported from both `bunqueue` and `bunqueue/client`.

## Precedence

When the same setting appears in more than one place, the first wins:

1. **CLI flags** (`bunqueue start --tcp-port 8000`)
2. **Config file** (`bunqueue.config.ts`)
3. **Environment variables** (`TCP_PORT=8000`)
4. **Built-in defaults**

Keep static defaults in `bunqueue.config.ts` and inject secrets or per-environment overrides through `process.env.*` or CLI flags.

## Reference by section

### `server`

```typescript
defineConfig({
  server: {
    tcpPort: 6789, // TCP protocol port (0 lets the OS choose)
    httpPort: 6790, // HTTP REST, health, and metrics port
    host: '0.0.0.0', // Bind address ('127.0.0.1' for local-only)
    httpSocketPath: undefined, // Unix socket for HTTP (overrides host/httpPort)
    tlsCertFile: undefined, // PEM certificate for native TLS (TCP + HTTP)
    tlsKeyFile: undefined, // PEM private key (must be set together with tlsCertFile)
  },
});
```

### `auth`

```typescript
defineConfig({
  auth: {
    tokens: [process.env.BUNQUEUE_AUTH_TOKEN!], // Non-empty tokens; [] disables auth
    requireAuthForMetrics: false, // Require auth on /prometheus (env: METRICS_AUTH)
  },
});
```

:::caution[Avoid empty token fallbacks]
Every entry in `auth.tokens` must contain non-whitespace characters. Writing `tokens: [process.env.API_TOKEN ?? '']` yields `['']` when unset and stops startup so an empty token can never authenticate requests.
:::

### `storage`

Without `driver`, `storage.url` selects PostgreSQL, `storage.dataPath` selects SQLite, and neither runs in memory. Never combine `url` and `dataPath`.

#### SQLite

```typescript
defineConfig({
  storage: {
    driver: 'sqlite', // 'memory' | 'sqlite' | 'postgres'
    dataPath: './data/queue.db', // SQLite WAL file path
    maxCompletedJobs: 50_000, // In-memory completed-job hot cache (does not prune disk)
    completedRetentionMs: 7 * 24 * 60 * 60 * 1000, // Optional automatic SQLite cleanup age (default: null)
    removedResultRetentionMs: 60_000, // In-memory result cache for removeOnComplete jobs (0 = off)
    maxRemovedResults: 1_000, // Cap on cached removeOnComplete results (0 = off)
  },
});
```

Lower `maxRemovedResults` (or set `0`) if `removeOnComplete` jobs return large payloads.

#### PostgreSQL 17-19 (server only)

```typescript
defineConfig({
  storage: {
    driver: 'postgres',
    url: process.env.BUNQUEUE_POSTGRES_URL!,
    namespace: 'production', // Isolates installations sharing one database
    brokerId: process.env.HOSTNAME, // Unique per active broker
    poolSize: 4, // Connections per broker (min 2)
    leaseDurationMs: 30_000, // Database-clock lease cadence (min 1000)
    pollIntervalMs: 250, // Durable event/cron fallback poll (min 25)
    statementTimeoutMs: 30_000, // 1 to 2147483647 ms
    lockTimeoutMs: 5_000, // 1 to 2147483647 ms
    idleTransactionTimeoutMs: 30_000, // 1 to 2147483647 ms
    maxConcurrentOperations: 16, // Active PG ops per broker
    maxQueuedOperations: 128, // Queued PG ops before fail-fast saturation
    maxSnapshotJobs: 100_000, // Compatibility snapshot job limit
    maxSnapshotPayloadBytes: 256 * 1024 * 1024, // Compatibility snapshot byte limit
  },
});
```

See [Storage Backends](/guide/databases/) for failover timing and schema upgrade rules.

### `telemetry` & `cors`

```typescript
defineConfig({
  telemetry: {
    maxPrometheusQueues: 100, // Per-queue Prometheus label cap (0 disables per-queue series)
  },
  cors: {
    origins: ['https://app.example.com'], // Array or comma-separated string (e.g. '*')
  },
});
```

### `backup` (SQLite only)

```typescript
defineConfig({
  backup: {
    enabled: true,
    bucket: process.env.S3_BUCKET!,
    accessKeyId: process.env.S3_ACCESS_KEY_ID,
    secretAccessKey: process.env.S3_SECRET_ACCESS_KEY,
    sessionToken: process.env.S3_SESSION_TOKEN, // Optional temporary STS token
    region: 'eu-west-1', // Default: 'us-east-1'
    endpoint: undefined, // Custom endpoint for Cloudflare R2, MinIO, etc.
    virtualHostedStyle: undefined, // Override bucket addressing style
    interval: 6 * 60 * 60 * 1000, // Snapshot interval in ms (default: 6h, min: 60000)
    retention: 7, // Snapshots retained (default: 7, min: 1)
    prefix: 'backups/', // Object key prefix
  },
});
```

Automatic backup requires `storage.dataPath` and is disabled in memory and PostgreSQL modes. See [S3 Backup](/guide/backup/).

### `timeouts` & `logging`

```typescript
defineConfig({
  timeouts: {
    shutdown: 30_000, // Graceful SIGTERM drain window in ms (0 = immediate)
    stats: 300_000, // Periodic stats log interval in ms (min: 1)
  },
  logging: {
    level: 'info', // 'debug' | 'info' | 'warn' | 'error'
    format: 'json', // 'text' | 'json'
  },
});
```

For webhook retry tuning (`WEBHOOK_MAX_RETRIES`, `WEBHOOK_RETRY_DELAY_MS`) or internal worker/lock timeouts (`WORKER_TIMEOUT_MS`, `LOCK_TIMEOUT_MS`), use [Environment Variables](/guide/env-vars/).

## Production example (Docker + overrides)

Bake static defaults into `bunqueue.config.ts` and leave environment-specific values unset so container environment variables fill them in:

```typescript
import { defineConfig } from 'bunqueue';

export default defineConfig({
  server: { host: '0.0.0.0' },
  telemetry: { maxPrometheusQueues: 100 },
  logging: { level: 'info', format: 'json' },
  timeouts: { shutdown: 60_000 },
  backup: { enabled: true, region: 'eu-west-1', interval: 3_600_000, retention: 30 },
});
```

```bash
docker run -v bunqueue-data:/app/data \
  -e BUNQUEUE_DATA_PATH=/app/data/queue.db \
  -e AUTH_TOKENS="$AUTH_TOKENS" \
  -e S3_BUCKET="$S3_BUCKET" \
  -e S3_ACCESS_KEY_ID="$S3_ACCESS_KEY_ID" \
  -e S3_SECRET_ACCESS_KEY="$S3_SECRET_ACCESS_KEY" \
  my-bunqueue-image
```

## Validation rules

The server validates the entire configuration before opening any port and reports all fatal errors at once.

<details>
<summary>Validation details and edge cases</summary>

- `defineConfig()` is a zero-cost TypeScript pass-through; validation executes when `bunqueue start` loads the file.
- `null` means unset for any key or section (for example `bucket: process.env.S3_BUCKET ?? null`).
- Numeric values must be finite; fractional numbers are floored to integers. Numeric strings are accepted for ports, `timeouts.shutdown`, `timeouts.stats`, and backup `interval`/`retention`.
- Boolean keys expect `true` or `false`; non-boolean strings trigger a warning and fall back to JavaScript truthiness, so convert env vars explicitly (`process.env.S3_BACKUP_ENABLED === 'true'`).
- Unknown keys log a warning and are ignored; `defineConfig()` flags typos at edit time.
- Invalid `backup` config (such as missing credentials or interval below 60 s) logs an error and starts the server without scheduled backups rather than crashing.

</details>

:::tip[Related Guides]
- [Environment Variables](/guide/env-vars/): full env var reference and advanced tuning knobs
- [Running the Server](/guide/server/): quick start, CLI flags, and graceful shutdown
- [Storage Backends](/guide/databases/): SQLite WAL and PostgreSQL 17-19 configuration
:::
