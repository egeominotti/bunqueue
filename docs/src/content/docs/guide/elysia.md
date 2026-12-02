---
title: 'bunqueue + Elysia: Validated Background Jobs for Bun'
description: 'Wire bunqueue into Elysia with t.Object() request validation, a reusable decorate/derive queue plugin, and typed job status and health endpoints.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/elysia.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">guide · elysia</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Background jobs for <em>Elysia.</em></h1>
  <p class="bq-hero-sub">Combine <a href="https://elysiajs.com">Elysia</a>'s compile-time schema validation with bunqueue so malformed payloads are rejected at the HTTP edge before entering a queue.</p>
</div>

This page covers Elysia-specific idioms (`t.Object()` validation and plugins). For the shared `queues.ts` singleton, separate TCP worker processes, and `shutdownManager()`, see [Framework Integrations](/guide/integrations/).

## Minimal validated app

```typescript
import { Elysia, t } from 'elysia';
import { Queue, Worker } from 'bunqueue/client';

interface EmailJob {
  to: string;
  subject: string;
  body: string;
}

const storage = { embedded: true, dataPath: './data/bunq.db' } as const;
const emails = new Queue<EmailJob>('emails', storage);

new Worker<EmailJob>(
  'emails',
  async (job) => {
    // await sendEmail(job.data);
    return { sent: true };
  },
  { ...storage, concurrency: 3 }
);

new Elysia()
  .post(
    '/emails',
    async ({ body }) => {
      const job = await emails.add('send', body);
      return { jobId: job.id, status: 'queued' };
    },
    {
      // Validated before the handler runs: invalid payloads never enter the queue
      body: t.Object({
        to: t.String({ format: 'email' }),
        subject: t.String({ minLength: 1 }),
        body: t.String(),
      }),
    }
  )
  .listen(3000);
```

## Reusable queue plugin (`decorate` + `derive`)

Wrap your singleton queues from [`queues.ts`](/guide/integrations/#1-define-queues-once-queuests) in a named Elysia plugin so any route group can enqueue with full inference:

```typescript
import { Elysia, t } from 'elysia';
import { queues } from './queues';

export const queuePlugin = new Elysia({ name: 'bunqueue' })
  .decorate('queues', queues)
  .derive(({ queues }) => ({
    enqueue: <K extends keyof typeof queues>(
      queue: K,
      name: string,
      data: Parameters<(typeof queues)[K]['add']>[1]
    ) => queues[queue].add(name, data),
  }));

const app = new Elysia()
  .use(queuePlugin)
  .post(
    '/api/notify',
    async ({ body, enqueue }) => {
      const job = await enqueue('emails', 'send', body);
      return { jobId: job.id };
    },
    {
      body: t.Object({
        to: t.String({ format: 'email' }),
        subject: t.String(),
        body: t.String(),
      }),
    }
  );
```

## Typed status and health routes

```typescript
app
  .get(
    '/jobs/:id',
    async ({ params, queues, status }) => {
      const job = await queues.emails.getJob(params.id);
      if (!job) return status(404, { error: 'Job not found' });

      return {
        id: job.id,
        progress: job.progress,
        result: job.returnvalue ?? null,
        error: job.failedReason ?? null,
      };
    },
    { params: t.Object({ id: t.String() }) }
  )
  .get('/health', ({ queues }) => ({
    status: 'ok',
    queues: { emails: queues.emails.getJobCounts() },
  }));
```

## Elysia-specific tips

- **Validate at the route edge:** Rejecting bad payloads via `t.Object()` prevents poison jobs from burning worker retries and polluting the [Dead Letter Queue](/guide/dlq/).
- **Avoid blocking Elysia's event loop:** Offload CPU-bound jobs to a [separate worker process](/guide/integrations/#2-split-workers-into-a-separate-process) or [CPU-Intensive Workers](/guide/cpu-intensive-workers/).

:::tip[Related Guides]
- [Framework Integrations](/guide/integrations/): shared `queues.ts`, separate workers, and `shutdownManager()`
- [Hono Integration](/guide/hono/): typed middleware pattern for Hono
- [Dead Letter Queue](/guide/dlq/): inspecting and replaying failed jobs
:::
