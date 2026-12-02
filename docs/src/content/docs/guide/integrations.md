---
title: 'Framework Integrations: Shared Queue & Worker Patterns'
description: 'Shared bunqueue patterns for any web framework: singleton queues.ts module, separate worker processes over TCP, graceful shutdownManager(), plus Hono, Elysia, and MCP links.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/integrations.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">guide · integrations</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue in <em>your stack.</em></h1>
  <p class="bq-hero-sub">Every web framework shares three rules: create queues once in a shared module, scale workers cleanly, and drain active jobs on shutdown.</p>
</div>

## Pick your framework

| Framework | What the guide covers | Link |
| --- | --- | --- |
| **Hono** | Typed `MiddlewareHandler<Env>`, route enqueue, job status & stats | [Hono Integration](/guide/hono/) |
| **Elysia** | `t.Object()` edge validation, `decorate`/`derive` queue plugin | [Elysia Integration](/guide/elysia/) |
| **Other JS / Polyglot** | Express, Fastify, Next.js, FastAPI, Laravel, Gin, Axum, Phoenix | [Client SDKs](/guide/sdks/) |

## 1. Define queues once (`queues.ts`)

Create one `Queue` instance per queue name at startup and import it into your routes. Never instantiate `new Queue(...)` inside a request handler.

```typescript
// queues.ts
import { Queue } from 'bunqueue/client';

const storage = { embedded: true, dataPath: './data/bunq.db' } as const;

export const queues = {
  emails: new Queue('emails', {
    ...storage,
    defaultJobOptions: { attempts: 3, backoff: 5_000 },
  }),
  reports: new Queue('reports', {
    ...storage,
    defaultJobOptions: { timeout: 300_000 }, // bound slow jobs explicitly
  }),
} as const;
```

:::caution[Embedded mode is single-process and Bun-only]
Pass `embedded: true` only when one Bun process runs both your HTTP server and workers. Never point two embedded processes at the same SQLite file. On Node.js or Deno, or when splitting web and worker processes, run the standalone server below.
:::

## 2. Split workers into a separate process

To deploy, scale, or restart workers independently from your HTTP API, start one bunqueue server as the single SQLite owner (or a [PostgreSQL 16-19 fleet](/guide/databases/)) and connect both processes over TCP:

```bash
bunqueue start --data-path ./data/bunq.db
```

```typescript
// queues.ts (API process)
import { Queue } from 'bunqueue/client';

const connection = { host: process.env.BUNQUEUE_HOST ?? '127.0.0.1', port: 6789 };
export const emails = new Queue('emails', { connection });
```

```typescript
// worker.ts (separate worker process: bun run worker.ts)
import { Worker } from 'bunqueue/client';

const connection = { host: process.env.BUNQUEUE_HOST ?? '127.0.0.1', port: 6789 };
const worker = new Worker(
  'emails',
  async (job) => {
    await sendEmail(job.data);
    return { sent: true };
  },
  { connection, concurrency: 10 }
);

process.on('SIGTERM', async () => {
  await worker.close(); // drains active jobs before exiting
  process.exit(0);
});
```

## 3. Graceful shutdown (embedded mode)

When workers run inside the same Bun process as your web framework, close all workers first so in-flight jobs finish, then release the embedded manager with `shutdownManager()`:

```typescript
import { shutdownManager } from 'bunqueue/client';

async function shutdown() {
  await Promise.all(workers.map((w) => w.close()));
  shutdownManager();
  process.exit(0);
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
```

## AI agents & storage

- **AI Agents (MCP):** Connect Claude, Cursor, or Windsurf to live queues with `claude mcp add bunqueue -- bunx --package=bunqueue bunqueue-mcp` (requires optional peer `@modelcontextprotocol/sdk`). See [MCP Server](/guide/mcp/).
- **Storage & CPU safety:** See [Storage Backends](/guide/databases/) for SQLite WAL vs PostgreSQL 16-19 and [CPU-Intensive Workers](/guide/cpu-intensive-workers/) to avoid blocking your HTTP event loop.
