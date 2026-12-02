---
title: 'bunqueue + Hono: Background Jobs in a Bun Web App'
description: 'Wire bunqueue into Hono with typed queue middleware, async enqueue routes, job progress/status endpoints, and queue stats.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/hono.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">guide · hono</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Background jobs for <em>Hono.</em></h1>
  <p class="bq-hero-sub">Return HTTP responses immediately from <a href="https://hono.dev">Hono</a> routes while bunqueue processes emails, reports, and webhooks asynchronously.</p>
</div>

This page focuses on Hono-specific wiring. For the shared `queues.ts` singleton, separate TCP worker processes, and `shutdownManager()`, see [Framework Integrations](/guide/integrations/).

:::note[Running Hono on Node.js, Deno, or Cloudflare Workers?]
Embedded mode requires Bun. On Node.js, Deno, or Cloudflare Workers, run a standalone bunqueue server and import `Queue`/`Worker` from `bunqueue-client` with `{ embedded: false, connection }` (see the [TypeScript SDK](/guide/sdks/typescript/)).
:::

## Minimal Hono app

```typescript
import { Hono } from 'hono';
import { Queue, Worker, shutdownManager } from 'bunqueue/client';

interface EmailJob {
  to: string;
  subject: string;
  body: string;
}

const storage = { embedded: true, dataPath: './data/bunq.db' } as const;
const emails = new Queue<EmailJob>('emails', storage);

const worker = new Worker<EmailJob>(
  'emails',
  async (job) => {
    await job.updateProgress(50, 'Sending email');
    // await sendEmail(job.data);
    return { sent: true };
  },
  { ...storage, concurrency: 3 }
);

const app = new Hono();

app.post('/api/send-email', async (c) => {
  const body = await c.req.json<EmailJob>();
  const job = await emails.add('send', body, { attempts: 3, backoff: 5_000 });
  return c.json({ queued: true, jobId: job.id }, 202);
});

process.on('SIGTERM', async () => {
  await worker.close();
  shutdownManager();
  process.exit(0);
});

export default app;
```

## Typed queue middleware (`c.get('queues')`)

Inject your singleton queues onto Hono's typed context so every route handler accesses them cleanly without circular imports:

```typescript
import { Hono } from 'hono';
import type { MiddlewareHandler } from 'hono';
import { queues } from './queues';

type Env = { Variables: { queues: typeof queues } };

const queueMiddleware: MiddlewareHandler<Env> = async (c, next) => {
  c.set('queues', queues);
  await next();
};

const app = new Hono<Env>();
app.use('*', queueMiddleware);

app.post('/api/reports', async (c) => {
  const job = await c.get('queues').reports.add('generate', await c.req.json());
  return c.json({ jobId: job.id }, 202);
});
```

## Job status and queue stats routes

Expose polling endpoints for frontends and health monitors (`job.progress` holds the numeric percentage passed to `job.updateProgress(percent, message)`):

```typescript
app.get('/api/jobs/:id', async (c) => {
  const job = await c.get('queues').emails.getJob(c.req.param('id'));
  if (!job) return c.json({ error: 'Job not found' }, 404);

  return c.json({
    id: job.id,
    name: job.name,
    progress: job.progress,
    result: job.returnvalue ?? null,
    error: job.failedReason ?? null,
  });
});

// In TCP mode, await c.get('queues').emails.getJobCountsAsync()
app.get('/api/queues/emails/stats', (c) => {
  return c.json(c.get('queues').emails.getJobCounts());
});
```

## Hono-specific tips

- **Keep CPU-heavy processors off the HTTP loop:** Move heavy image/PDF transforms to a [separate worker process](/guide/integrations/#2-split-workers-into-a-separate-process) or [CPU-Intensive Workers](/guide/cpu-intensive-workers/) so Hono route latency stays flat.
- **Set explicit job timeouts:** Pass `timeout` in `defaultJobOptions` (for example `300_000` ms for slow exports) so stuck jobs do not tie up worker slots indefinitely.

:::tip[Related Guides]
- [Framework Integrations](/guide/integrations/): shared `queues.ts`, separate workers, and `shutdownManager()`
- [Elysia Integration](/guide/elysia/): schema-validated routes and plugins
- [Worker API](/guide/worker/): concurrency, events, and retries
:::
