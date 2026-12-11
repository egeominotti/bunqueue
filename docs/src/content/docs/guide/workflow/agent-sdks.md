---
title: "Agent SDKs: Claude, OpenAI, Mastra & LangGraph"
description: "Wrap Claude Agent SDK, OpenAI Agents SDK, Mastra, or LangGraph in a durable saga: journal sessions and side effects, roll back tools, and gate risky turns."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/workflow/agent-sdks.png
  - tag: meta
    attrs:
      name: keywords
      content: "claude agent sdk workflow, openai agents sdk durable, mastra workflow rollback, langgraph compensation, agent sdk rollback, agent session resume, agent tool compensation, durable agent sdk bun, langgraph saga typescript"
---

Wrap any agent harness inside a `bunqueue/workflow` `.step()` so bunqueue owns session checkpoints (`AgentJournal`), idempotent side effects (`runAgentEffect`), reverse-order saga compensation, and zero-slot `.waitFor()` approval gates while the SDK owns the inner model loop. Model selection always stays in your own CLI or app config.

| Framework | Conversation state | Durable rollback seam |
|---|---|---|
| [Vercel AI SDK](/guide/workflow/ai-agents/) | `ctx.steps['turn:N']` | Intent-only tools + `.forEach()` `compensate` |
| [Claude Agent SDK](#claude-agent-sdk) | Session ID via `AgentJournal` | `consumeAgentTurn()` + step `compensate` |
| [OpenAI Agents SDK](#openai-agents-sdk) | `history` returned by step | `runAgentEffect()` + returned `effects` list |
| [Mastra](#mastra) | Threads or explicit messages | `runAgentEffect()` + returned `effects` list |
| [LangGraph](#langgraph) | Graph state + checkpointer | Accumulate resources in state + step `compensate` |

## Durable agent journal (`bunqueue/agents`)

`bunqueue/agents` stores session checkpoints, redacted events, and effect records in a dedicated SQLite file separate from your queue and workflow databases:

```typescript
import { AgentJournal } from 'bunqueue/agents';

const agentJournal = new AgentJournal('./agent-turns.sqlite', {
  maxEventsPerRun: 1000,
  maxEventBytes: 16384,
});
// Close after workflow handlers stop: agentJournal.close().
```

- `checkpointSession(execId, stepId, sessionId)` / `getSession(...)`: persist and load provider session IDs.
- `runAgentEffect({ journal, executionId, stepId, callId, invoke, reconcile? })`: claims `pending`, invokes `invoke(key)` with deterministic `agentEffectKey()`, and throws `AgentEffectUncertainError` (`.idempotencyKey`, `.cause`) if a remote write's outcome is uncertain.
- `append(execId, stepId, event)` / `replay(execId, { after?, limit? })`: stream redacted progress events (`gap.droppedThrough` reports evictions).
- `consumeAgentTurn`, `mapClaudeMessages`, `AgentTurnError`: turn consumer and typed cancellation/interruption errors.

## Claude Agent SDK

```bash
bun add @anthropic-ai/claude-agent-sdk
```

`consumeAgentTurn()` checkpoints the session ID immediately, forwards cancellation, and accepts only validated terminal results:

```typescript
import { query } from '@anthropic-ai/claude-agent-sdk';
import { consumeAgentTurn, mapClaudeMessages, type AgentTurnOptions } from 'bunqueue/agents';

async function agentTurn(
  prompt: string, cwd: string,
  options: AgentTurnOptions<string> & { resume?: string } = {},
) {
  const abortController = new AbortController();
  if (options.signal?.aborted) abortController.abort();
  const q = query({
    prompt,
    options: {
      cwd,
      maxTurns: 6,
      allowedTools: ['Read', 'Write', 'Edit'],
      permissionMode: 'bypassPermissions',
      abortController,
      ...(options.resume ? { resume: options.resume } : {}),
    },
  });

  try {
    const result = await consumeAgentTurn(mapClaudeMessages(q), {
      ...options,
      schema: options.schema ?? { parse(value: unknown) {
        if (typeof value !== 'string') throw new Error('Expected text output');
        return value;
      } },
      cancel: () => { abortController.abort(); q.close(); },
    });
    return { sessionId: result.sessionId, text: result.output };
  } finally {
    q.close();
  }
}
```

### Run Claude inside a saga and resume sessions

Create external resources in compensatable steps, run `agentTurn()` with the journaled `sessionId` for resume across restarts, and park on `.waitFor()` before merging:

```typescript
const flow = new Workflow<{ repo: string }>('dependency-upgrade')
  .step('create-branch', async (ctx) => {
    forge.branches.add(`${ctx.input.repo}#bot/upgrade`);
    return { branch: 'bot/upgrade' };
  }, { compensate: async (ctx) => { forge.branches.delete(`${ctx.input.repo}#bot/upgrade`); } })
  .step('open-draft-pr', async () => {
    forge.prs.set('PR-7', 'open');
    return { pr: 'PR-7' };
  }, { compensate: async () => { forge.prs.set('PR-7', 'closed'); } })
  .step('agent-edit', async (ctx) => {
    const r = await agentTurn(
      'Edit VERSION.txt so it reads exactly "lodash 4.17.21". Then reply with the single word DONE.',
      cwd,
      { journal: agentJournal, executionId: ctx.executionId, stepId: 'agent-edit', signal: ctx.signal,
        resume: agentJournal.getSession(ctx.executionId, 'agent-edit') ?? undefined },
    );
    return { sessionId: r.sessionId, reply: r.text };
  })
  .waitFor('code-review', { timeout: 600_000 })
  .step('merge', async (ctx) => {
    const decision = ctx.signals['code-review'] as { approved: boolean };
    if (!decision.approved) throw new Error('review rejected the upgrade');
    return { merged: true };
  }, { retry: 1 });
```

Pass the returned `sessionId` into `resume` on later steps to continue the same Claude conversation across process restarts (keep `cwd` and Claude's local transcript directory on persistent storage).

## OpenAI Agents SDK

```bash
bun add @openai/agents zod
```

Wrap tool mutations in `runAgentEffect()`, disable the SDK's default error swallowing (`errorFunction: null`), and return `effects` from the step so `compensate` reads them from durable storage:

```typescript
import { Agent, run, tool } from '@openai/agents';
import { z } from 'zod';
import { AgentTurnError, runAgentEffect } from 'bunqueue/agents';

declare const configuredModel: string; // Supplied by the user's CLI, with no default.

type Effect = { refundId: string };

const flow = new Workflow<{ orderId: string }>('refund-flow')
  .step('agent-turn', async (ctx) => {
    const effects: Effect[] = []; // Owned by this handler attempt, never shared across runs.
    let effectError: unknown;
    const issueRefund = tool({
      name: 'issue_refund',
      description: 'Issue a refund to the customer',
      parameters: z.object({ orderId: z.string(), amount: z.number() }),
      errorFunction: null, // Propagate tool failures rather than convert them into model-visible text.
      execute: async ({ orderId, amount }) => {
        if (orderId !== ctx.input.orderId || amount !== 49) throw new Error('Unexpected refund');
        const effect = await runAgentEffect({
          journal: agentJournal, executionId: ctx.executionId, stepId: 'agent-turn',
          callId: `refund:${orderId}:49`, // Stable business identity across retries/provider calls.
          invoke: async (key) => ({ refundId: await ledger.issue(`rf_${orderId}`, amount, key) }),
        }).catch((error) => { effectError ??= error; throw error; });
        if (!effects.some((entry) => entry.refundId === effect.refundId)) effects.push(effect);
        return `refund ${effect.refundId} issued`;
      },
    });
    const agent = new Agent({ name: 'refund-agent', model: configuredModel, instructions: 'Refund the customer when the claim is valid.', tools: [issueRefund] });
    const result = await run(agent, `Refund order ${ctx.input.orderId}, 49 euro.`, { signal: ctx.signal })
      .catch((error) => { throw effectError ?? error; });
    if (effectError) throw effectError; // Preserve the stable key/cause even if a harness wraps errors.
    if (ctx.signal?.aborted) throw new AgentTurnError('cancelled');
    if (result.interruptions.length) throw new AgentTurnError('needs_input');
    return { text: z.string().parse(result.finalOutput), effects };
  }, {
    compensate: async (ctx) => {
      const record = ctx.steps['agent-turn'] as { effects: Effect[] } | undefined;
      for (const e of record?.effects ?? []) ledger.reverse(e.refundId);   // undo it
    },
  })
  .step('notify-customer', async () => {
    throw new Error('mailer unreachable');
  });
```

:::caution[Return effects from the step; reconcile uncertain rows]
`compensate` reads `ctx.steps['agent-turn']` from disk, never a closed-over variable. If a remote call times out before committing, `runAgentEffect` leaves the row `pending` and throws `AgentEffectUncertainError` until your `reconcile(key)` callback resolves `{ status: 'completed', result }` or `{ status: 'not_applied' }`.
:::

### The transcript survives the step boundary

```typescript
import { type AgentInputItem, run } from '@openai/agents';
import { z } from 'zod';
import { AgentTurnError } from 'bunqueue/agents';

const flow = new Workflow('two-turn-agent')
  .step('turn-1', async (ctx) => {
    const r = await run(agent, 'What is the capital of France?', { signal: ctx.signal });
    if (ctx.signal?.aborted) throw new AgentTurnError('cancelled');
    if (r.interruptions.length) throw new AgentTurnError('needs_input');
    return { text: z.string().parse(r.finalOutput), history: r.history };
  })
  .step('turn-2', async (ctx) => {
    const prev = ctx.steps['turn-1'] as { history: AgentInputItem[] };
    const r = await run(agent, [...prev.history, { role: 'user', content: 'And its population?' }], { signal: ctx.signal });
    if (ctx.signal?.aborted) throw new AgentTurnError('cancelled');
    if (r.interruptions.length) throw new AgentTurnError('needs_input');
    return { text: z.string().parse(r.finalOutput), turns: r.history.length };
  });
```

### Approval gates work the same way

```typescript
import { z } from 'zod';
import { AgentTurnError } from 'bunqueue/agents';

const flow = new Workflow('purge-with-approval')
  .step('agent-purge', async (ctx) => {
    const r = await run(agent, 'Purge the stale records.', { signal: ctx.signal });
    if (ctx.signal?.aborted) throw new AgentTurnError('cancelled');
    if (r.interruptions.length) throw new AgentTurnError('needs_input');
    return { text: z.string().parse(r.finalOutput), deleted: [...store.deleted] };
  }, {
    compensate: async (ctx) => {
      const rec = ctx.steps['agent-purge'] as { deleted: string[] } | undefined;
      store.restored.push(...(rec?.deleted ?? []));
    },
  })
  .waitFor('operator-approval', { timeout: 86_400_000 })
  .step('commit', async (ctx) => {
    const decision = ctx.signals['operator-approval'] as { approved: boolean };
    if (!decision.approved) throw new Error('operator rejected the purge');
    return { committed: true };
  }, { retry: 1 });
```

## Mastra

```bash
bun add @mastra/core @ai-sdk/anthropic zod
```

Capture `effectError` and rethrow it before returning, because Mastra can catch tool exceptions inside its loop and still return text (note that Mastra advertises the `tools` object key `refundTool`, not the tool `id`):

```typescript
import { anthropic } from '@ai-sdk/anthropic';
import { Agent } from '@mastra/core/agent';
import { createTool } from '@mastra/core/tools';
import { z } from 'zod';
import { AgentTurnError, runAgentEffect } from 'bunqueue/agents';

declare const configuredModel: string; // Supplied by the user's CLI, with no default.

const flow = new Workflow('mastra-refund')
  .step('agent-turn', async (ctx) => {
    const effects: string[] = [];
    let effectError: unknown;
    const refundTool = createTool({
      id: 'issue_refund', description: 'Issue a refund',
      inputSchema: z.object({ orderId: z.string(), amount: z.number() }),
      execute: async ({ orderId, amount }) => {
        if (orderId !== 'ORD-9' || amount !== 49) throw new Error('Unexpected refund');
        const result = await runAgentEffect({
          journal: agentJournal, executionId: ctx.executionId, stepId: 'agent-turn',
          callId: `refund:${orderId}:49`,
          invoke: async (key) => ({ refundId: await ledger.issue(`rf_${orderId}`, amount, key) }),
        }).catch((error) => { effectError ??= error; throw error; });
        if (!effects.includes(result.refundId)) effects.push(result.refundId);
        return result;
      },
    });
    const agent = new Agent({
      id: 'refunder', name: 'refunder', instructions: 'Refund the customer.',
      model: anthropic(configuredModel), tools: { refundTool },
    });
    const r = await agent.generate('Refund order ORD-9, 49 euro.', { abortSignal: ctx.signal })
      .catch((error) => { throw effectError ?? error; });
    if (effectError) throw effectError; // A harness-handled tool error still fails this workflow step.
    if (ctx.signal?.aborted) throw new AgentTurnError('cancelled');
    const finish: unknown = r.finishReason;
    const reason = typeof finish === 'string' ? finish
      : finish && typeof finish === 'object' && 'type' in finish ? finish.type : undefined;
    if (reason !== 'stop') throw new AgentTurnError('failure');
    return { text: z.string().parse(r.text), effects };
  }, {
    compensate: async (ctx) => {
      const rec = ctx.steps['agent-turn'] as { effects: string[] } | undefined;
      for (const id of rec?.effects ?? []) ledger.reverse(id);
    },
  })
  .step('notify', async () => { throw new Error('mailer unreachable'); });
```

## LangGraph

```bash
bun add @langchain/langgraph @langchain/core
```

Accumulate created resource IDs in graph state, return them from the step, and destroy them in reverse inside `compensate`:

```typescript
import { StateGraph, Annotation, START, END } from '@langchain/langgraph';

const State = Annotation.Root({ tenant: Annotation<string>, resources: Annotation<string[]> });

const graph = new StateGraph(State)
  .addNode('create-db', async (s) => {
    provisioner.create(`db:${s.tenant}`);
    return { resources: [...(s.resources ?? []), `db:${s.tenant}`] };
  })
  .addNode('create-bucket', async (s) => {
    provisioner.create(`bucket:${s.tenant}`);
    return { resources: [...(s.resources ?? []), `bucket:${s.tenant}`] };
  })
  .addEdge(START, 'create-db').addEdge('create-db', 'create-bucket').addEdge('create-bucket', END)
  .compile();

const flow = new Workflow<{ tenant: string }>('langgraph-provision')
  .step('run-graph', async (ctx) => {
    const out = await graph.invoke({ tenant: ctx.input.tenant, resources: [] });
    return { resources: out.resources };
  }, {
    compensate: async (ctx) => {
      const rec = ctx.steps['run-graph'] as { resources: string[] } | undefined;
      for (const r of [...(rec?.resources ?? [])].reverse()) provisioner.destroy(r);
    },
  })
  .step('bill', async () => { throw new Error('billing provider rejected the tenant'); });
```

For per-node durability inside LangGraph, attach a LangGraph checkpointer inside the step or split nodes into separate `.step()` calls.

| Avoid (breaks on restart) | Prefer (survives restarts) |
|---|---|
| Closing over a local `effects` array | Returning `effects` in `ctx.steps[...]` or `AgentJournal` |
| Undo keyed on an in-memory counter | Undo keyed on [`ctx.forwardIdempotencyKey`](/guide/workflow/durability/#idempotency-keys) or `agentEffectKey()` |

Next: [Durability & Engine Reference](/guide/workflow/durability/) · [Rollback (Saga)](/guide/workflow/rollback/) · [MCP Server](/guide/mcp/)
