---
title: "Agent SDKs: Claude, OpenAI, Mastra & LangGraph"
description: "Wrap the Claude Agent SDK, OpenAI Agents SDK, Mastra, or LangGraph in a durable saga: journal sessions and business effects, roll back tool calls, and gate risky turns."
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

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">guide · workflow engine</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Your agent SDK, <em>inside a durable workflow.</em></h1>
  <p class="bq-hero-sub">Keep session checkpoints and business effects durable, validate terminal outcomes, and declare compensation for completed workflow steps and any step that failed.</p>
</div>

## Framework comparison

Agent SDKs own the inner model loop, tool dispatch, and context window; bunqueue sits one layer outside so each agent turn is a durable `.step()` that checkpoints sessions, rolls back side effects, and pauses for days on `.waitFor()`.

| Framework | Built-in tools | Conversation state | Runtime model | Durable rollback seam |
|---|---|---|---|---|
| [Vercel AI SDK](/guide/workflow/ai-agents/) | None (intent-only tools) | `ctx.steps['turn:N']` | In-process | `.forEach()` step + `compensate` per tool call |
| [Claude Agent SDK](#claude-agent-sdk) | Read, Write, Edit, Bash, Grep, WebSearch | Session ID via `AgentJournal` | Subprocess harness | `consumeAgentTurn()` + step `compensate` |
| [OpenAI Agents SDK](#openai-agents-sdk) | None (user-supplied `tool()`) | `history` array returned by step | In-process | `runAgentEffect()` + returned `effects` list |
| [Mastra](#mastra) | None (`createTool`) | Threads/memory or explicit messages | In-process | `runAgentEffect()` + returned `effects` list |
| [LangGraph](#langgraph) | None (graph node functions) | Graph state + optional checkpointer | In-process | Accumulate resources in state + step `compensate` |

Model selection always stays in your own CLI or app config (bunqueue never imposes a default model). See [Quick Start](/guide/workflow/quickstart/), [Human Approval Gates](/guide/workflow/approval/), or [MCP Server](/guide/mcp/) if you want an AI assistant to operate queues directly.

### Ownership boundary

- **Agent framework owns:** model calls, tool dispatch, context window, and provider-local transcripts.
- **bunqueue owns:** explicit session ID checkpoints (`AgentJournal`), deterministic effect keys and reconciliation (`runAgentEffect`), reverse-order saga compensation (completed steps + failed step), and zero-slot `.waitFor()` approval gates.

## Optional durable agent journal (`bunqueue/agents`)

`bunqueue/agents` is a zero-dependency Bun entry point backed by a dedicated SQLite file separate from your queue and workflow databases. It refuses foreign files before opening SQLite, redacts prompts/tool args/raw outputs by default, and requires persistent storage alongside any provider-local transcript or workspace directories.

```typescript
import { AgentJournal } from 'bunqueue/agents';

const agentJournal = new AgentJournal('./agent-turns.sqlite', {
  maxEventsPerRun: 1000,
  maxEventBytes: 16384,
});
// Close after workflow handlers stop: agentJournal.close().
```

| Export / method | Contract and bounds |
|---|---|
| `new AgentJournal(path, opts?)` | Dedicated file required (rejects `':memory:'` and empty paths). `maxEventsPerRun`: `1..100000` (default `1000`); `maxEventBytes`: `1..1048576` (default `16384`); identity strings max 4096 UTF-8 bytes. |
| `checkpointSession(execId, stepId, sessionId)` / `getSession(...)` | Persists and loads the provider session ID for a run step. |
| `append(execId, stepId, event)` | Appends `AgentEvent` (`session`, `progress`, `tool`, `usage`, `success`, `failure`, `cancelled`, `needs_input`), returning a cursor; `success` strips `output` before storage. |
| `replay(execId, { after?, limit? })` | Polls redacted events (`limit` 1..1000, default 100); reports evictions via `gap.droppedThrough`. |
| `agentEffectKey(run, callId)` / `getEffect(run, callId)` | Deterministic `bq-agent-<sha256>` key and `{ token, status: 'pending' \| 'completed', result: string \| null } \| null` lookup (retain `callId` keys for recovery). |
| `runAgentEffect(opts)` | Claims `pending`, invokes `invoke(key)`, and commits plain-JSON results; throws `AgentEffectUncertainError` (`.idempotencyKey`, `.cause`) leaving `pending` on any invoke/serialization/commit failure. |
| `consumeAgentTurn`, `mapClaudeMessages`, `AgentTurnError`, `AgentEffectUncertainError` | Stream adapter, turn consumer, and typed errors. |

## Claude Agent SDK

```bash
bun add @anthropic-ai/claude-agent-sdk
```

`query()` returns an async iterable of messages. `consumeAgentTurn()` checkpoints the session ID immediately, forwards cancellation, and accepts only validated successful terminal results:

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

### The agent turn is one step of a saga

Create a branch, open a draft PR, let Claude edit the repo, and park for review; a rejection closes the PR and deletes the branch in reverse start order:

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

`agent-edit` needs no `compensate` because `create-branch`'s compensator deletes the branch and working copy; only steps mutating state outside the branch need an inverse.

<details>
<summary>Live run transcript (<code>bun scripts/agent-sdks/claude-agent-live.ts</code>, opt-in with credentials)</summary>

```text title="bun scripts/agent-sdks/claude-agent-live.ts"
[S1] branch created (1 open) -> draft PR opened -> agent session 229a3785 replied: DONE
[S1] parked at review gate -> rejected -> compensate: PR closed -> branch deleted
[S1] rollbackStatus=completed prs=closed branches=0
[S2] turn 1 session 3c6cd752 -> OK | turn 2 session 3c6cd752 -> FLAMINGO (same session=true)
PASS 2/2
```

</details>

### Resume continues the conversation across steps

Pass the journaled `sessionId` into `resume` on the next step so conversations survive restarts (keep Claude's local transcript directory and `cwd` on persistent storage):

```typescript
const flow = new Workflow('agent-two-phase')
  .step('turn-1', async (ctx) => {
    const r = await agentTurn('Remember this codeword: FLAMINGO. Reply with just: OK', cwd, {
      journal: agentJournal, executionId: ctx.executionId, stepId: 'turn-1', signal: ctx.signal,
      resume: agentJournal.getSession(ctx.executionId, 'turn-1') ?? undefined,
    });
    return { sessionId: r.sessionId, text: r.text };
  })
  .step('turn-2', async (ctx) => {
    const prev = ctx.steps['turn-1'] as { sessionId: string };
    const r = await agentTurn('What was the codeword? Reply with just the word.', cwd, {
      journal: agentJournal, executionId: ctx.executionId, stepId: 'turn-2', signal: ctx.signal,
      resume: agentJournal.getSession(ctx.executionId, 'turn-2') ?? prev.sessionId,
    });
    return { sessionId: r.sessionId, text: r.text };
  });
```

## OpenAI Agents SDK

```bash
bun add @openai/agents zod
```

With the OpenAI Agents SDK, side effects execute inside your `tool()` handlers. Wrap each mutation in `runAgentEffect()`, disable the SDK's default error-to-text swallowing (`errorFunction: null`), and return the collected `effects` from the step so `compensate` reads them from durable storage:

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

:::caution[Return the effects, never close over them]
`compensate` reads `ctx.steps['agent-turn']` from disk. Closing over a local `effects` array passes local tests and silently does nothing after a pod restart. If the agent step itself fails before returning `effects`, inspect pending operations via `agentJournal.getEffect()`.
:::

### Reconciling uncertain remote effects

If a remote call times out or the process dies before committing the journal row, `runAgentEffect` leaves it `pending` and throws `AgentEffectUncertainError` on retry until `reconcile` returns `{ status: 'completed', result }` or `{ status: 'not_applied' }`:

```typescript
import { AgentEffectUncertainError, runAgentEffect } from 'bunqueue/agents';

try {
  await runAgentEffect({
    journal: agentJournal, executionId: runId, stepId: 'agent-turn', callId: 'refund:ORDER-9:49',
    invoke: (key) => ledger.refund('ORDER-9', 49, key),
    reconcile: async (key) => {
      const result = await ledger.lookup(key);
      return result ? { status: 'completed', result } : { status: 'unknown' }; // absence != not_applied
    },
  });
} catch (error) {
  if (error instanceof AgentEffectUncertainError) await requestOperatorReconciliation(error.idempotencyKey);
  else throw error;
}
```

For [OpenAI streaming runs](https://developers.openai.com/api/docs/guides/agents/running-agents), await `stream.completed` before trusting final output and pass `ctx.signal` to `run()`. To stream redacted progress to a UI, poll `agentJournal.replay(runId, { after: cursor, limit: 100 })` (up to 1,000 events/call; inspect `page.gap?.droppedThrough` for evictions).

### The transcript survives the step boundary

Return `r.history` from `turn-1` and feed it into `turn-2` so multi-turn state survives restarts:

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

Set `retry: 1` (or throw `NonRetryableError`) on rejection so compensation starts immediately without retry backoff.

## Mastra

```bash
bun add @mastra/core @ai-sdk/anthropic zod
```

Mastra accepts any Vercel AI SDK model and declares tools with `createTool`. Because Mastra can catch tool exceptions inside its own loop and still produce text, capture `effectError` and rethrow it before the workflow step returns:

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

Note that Mastra advertises the key in `tools` (`refundTool`) rather than the tool's `id` (`issue_refund`) in model tool schemas.

## LangGraph

```bash
bun add @langchain/langgraph @langchain/core
```

LangGraph checkpointers track where a graph paused, not how to undo resources created along the way. Accumulate created IDs in graph state, return them from the step, and destroy them in reverse inside `compensate`:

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

:::note[Per-node durability in LangGraph]
Running a compiled graph inside one `.step()` creates one journal entry (mid-graph crashes replay from graph start). For per-node durability, attach a LangGraph checkpointer inside the step or split nodes into separate `.step()` calls.
:::

## The trap that catches everyone

Never store compensation state only in process memory:

| Wrong (breaks on restart) | Right (survives restarts) |
|---|---|
| Handler closes over a local array | Handler reads `ctx.steps[...]` from storage |
| Effects tracked in a module variable | Effects returned by the step or stored in `AgentJournal` |
| Undo keyed on an in-memory counter | Undo keyed on [`ctx.forwardIdempotencyKey`](/guide/workflow/durability/#idempotency-keys) or `agentEffectKey()` |

Every sample on this page is verified in CI against the real SDK packages (offline models). Next: [Durability & Idempotency](/guide/workflow/durability/) or [Rollback (Saga)](/guide/workflow/rollback/).
