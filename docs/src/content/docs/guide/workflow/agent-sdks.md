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

Agent SDKs run the model loop, tool dispatch, and context window. bunqueue sits one layer outside so each agent turn becomes one durable `.step()` inside a business process that can roll back side effects and wait days for human approval.

| Framework | Built-in tools | Conversation state | Runtime model | Durable rollback seam |
|---|---|---|---|---|
| [Vercel AI SDK](/guide/workflow/ai-agents/) | None (intent-only tools) | `ctx.steps['turn:N']` | In-process | `.forEach()` step + `compensate` per tool call |
| [Claude Agent SDK](#claude-agent-sdk) | Read, Write, Edit, Bash, Grep, WebSearch | Session ID via `AgentJournal` | Subprocess harness | `consumeAgentTurn()` + step `compensate` |
| [OpenAI Agents SDK](#openai-agents-sdk) | None (user-supplied `tool()`) | `history` array returned by step | In-process | `runAgentEffect()` + returned `effects` list |
| [Mastra](#mastra) | None (`createTool`) | Threads/memory or explicit messages | In-process | `runAgentEffect()` + returned `effects` list |
| [LangGraph](#langgraph) | None (graph node functions) | Graph state + optional checkpointer | In-process | Accumulate resources in state + step `compensate` |

All bunqueue helpers leave model selection to your own CLI or app configuration (never imposing a default model). New to the engine? Start with [Quick Start](/guide/workflow/quickstart/) and [Human Approval Gates](/guide/workflow/approval/). Want an AI assistant like Claude Code to operate queues directly? See the [MCP Server guide](/guide/mcp/).

### Ownership boundary

| Concern | Agent framework owns | bunqueue owns |
|---|---|---|
| Turn loop | Model calls, tool dispatch, context | Stays out of the way |
| Conversation | Session, transcript, provider-local files | Explicit session ID checkpoints in `AgentJournal` |
| Side effects | Invokes your tool functions | Caller-defined effect keys, reconciliation, and saga rollback |
| Failure | Surfaces exceptions | Reverse-order compensation for completed steps and the failed step |
| Human-in-the-loop | None | Zero-slot `.waitFor()` approval gates |

## Optional durable agent journal (`bunqueue/agents`)

`bunqueue/agents` is a Bun-only entry point with zero provider dependencies. Point it at a dedicated SQLite file separate from both your queue and workflow databases:

```typescript
import { AgentJournal } from 'bunqueue/agents';

const agentJournal = new AgentJournal('./agent-turns.sqlite', {
  maxEventsPerRun: 1000,
  maxEventBytes: 16384,
});
// Close after all workflow handlers have stopped: agentJournal.close().
```

The journal refuses foreign files before opening SQLite and stores session IDs, bounded redacted progress events (prompts, tool arguments, and raw outputs are excluded by default), and effect outcomes. Keep both this file and any provider-local transcript or workspace directories on persistent storage available to resuming processes.

| Export / method | Contract and bounds |
|---|---|
| `new AgentJournal(path, opts?)` | Dedicated file required (rejects `':memory:'` and empty paths). `maxEventsPerRun`: `1..100000` (default `1000`). `maxEventBytes`: `1..1048576` (default `16384`). Identity strings max 4096 UTF-8 bytes. |
| `checkpointSession(execId, stepId, sessionId)` / `getSession(...)` | Persists and loads the provider session ID for a run step. |
| `append(execId, stepId, event)` | Appends an `AgentEvent` (`session`, `progress`, `tool`, `usage`, `success`, `failure`, `cancelled`, `needs_input`) and returns its cursor. `success` strips `output` before persistence. |
| `replay(execId, { after?, limit? })` | Polls redacted events (`limit` 1..1000, default 100) and reports per-run retention gaps via `gap.droppedThrough`. |
| `agentEffectKey(run, callId)` | Deterministic `bq-agent-<sha256>` idempotency key for `{ executionId, stepId }` and `callId`. |
| `getEffect(run, callId)` | Point lookup returning `{ token, status: 'pending' \| 'completed', result: string \| null } \| null`. Retain your `callId` keys for explicit recovery. |
| `runAgentEffect(opts)` | Claims `pending` before calling `invoke(key)` and commits strict plain-JSON results afterward. Any throw, serialization failure, or commit failure throws `AgentEffectUncertainError` (`.idempotencyKey`, `.cause`) and leaves the row `pending`. |
| `consumeAgentTurn`, `mapClaudeMessages`, `AgentTurnError`, `AgentEffectUncertainError` | Provider stream adapter, turn consumer, and typed errors. |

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

An upgrade bot creates a branch, opens a draft PR, lets Claude edit the repo, and parks for review. If the reviewer rejects, the engine closes the PR and deletes the branch in reverse start order:

```typescript
const flow = new Workflow<{ repo: string }>('dependency-upgrade')
  .step('create-branch', async (ctx) => {
    forge.branches.add(`${ctx.input.repo}#bot/upgrade`);
    return { branch: 'bot/upgrade' };
  }, {
    compensate: async (ctx) => { forge.branches.delete(`${ctx.input.repo}#bot/upgrade`); },
  })
  .step('open-draft-pr', async () => {
    forge.prs.set('PR-7', 'open');
    return { pr: 'PR-7' };
  }, {
    compensate: async () => { forge.prs.set('PR-7', 'closed'); },
  })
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

`agent-edit` needs no `compensate` because it edits a working copy on a branch that `create-branch`'s compensator deletes. Only steps that mutate state outside the branch need an inverse.

### Live run transcript

Sample output from `bun scripts/agent-sdks/claude-agent-live.ts` (opt-in live script requiring provider credentials):

```text title="bun scripts/agent-sdks/claude-agent-live.ts"
[S1] branch created (1 open)
[S1] draft PR opened
[S1] agent session 229a3785 replied: DONE
[S1] parked at the review gate, PR is open
[S1] file on disk: lodash 4.17.21
[S1] compensate: PR closed
[S1] compensate: branch deleted
[S1] rollbackStatus=completed prs=closed branches=0
[S2] turn 1 session 3c6cd752 -> OK
[S2] turn 2 session 3c6cd752 -> FLAMINGO
[S2] same session=true remembered=true

PASS  S1 rejected review unwinds around a live agent turn
PASS  S2 journaled session id continues the conversation
2/2 passed
```

### Resume continues the conversation across steps

Pass the journaled `sessionId` into `resume` on the next step so the conversation continues even after a process restart (provided Claude's local transcript directory and `cwd` remain intact):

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
    // The id came out of the journal, not out of a variable in this process.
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

If a remote call times out or the process dies between issuing the call and committing the journal row, `runAgentEffect` leaves the effect `pending` and throws `AgentEffectUncertainError` on retry until a `reconcile` callback proves either `{ status: 'completed', result }` or `{ status: 'not_applied' }`:

```typescript
import { AgentEffectUncertainError, runAgentEffect } from 'bunqueue/agents';

try {
  await runAgentEffect({
    journal: agentJournal, executionId: runId, stepId: 'agent-turn', callId: 'refund:ORDER-9:49',
    invoke: (key) => ledger.refund('ORDER-9', 49, key),
    reconcile: async (key) => {
      const result = await ledger.lookup(key);
      if (result) return { status: 'completed', result };
      // Absence during an in-flight request does not prove non-application.
      return { status: 'unknown' };
    },
  });
} catch (error) {
  if (error instanceof AgentEffectUncertainError) {
    await requestOperatorReconciliation(error.idempotencyKey);
  } else throw error;
}
```

For [OpenAI streaming runs](https://developers.openai.com/api/docs/guides/agents/running-agents), await `stream.completed` before trusting final output and pass `ctx.signal` through `run()` options.

### Replay bounded progress

```typescript
const page = agentJournal.replay(runId, { after: cursor, limit: 100 });
if (page.gap) showRetentionGap(page.gap.droppedThrough);
for (const entry of page.events) showRedactedProgress(entry.event);
cursor = page.nextCursor;
```

`replay()` polls up to 1,000 redacted events per call and flags per-run evictions via `page.gap`.

### The transcript survives the step boundary

Return `r.history` from `turn-1` and pass it into `turn-2` so multi-step continuations survive restarts:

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

LangGraph checkpointers track where a graph paused, not how to undo resources created along the way. Accumulate created resource IDs in graph state, return them from the step, and destroy them in reverse order inside `compensate`:

```typescript
import { StateGraph, Annotation, START, END } from '@langchain/langgraph';

const State = Annotation.Root({
  tenant: Annotation<string>,
  resources: Annotation<string[]>,
});

const graph = new StateGraph(State)
  .addNode('create-db', async (s) => {
    provisioner.create(`db:${s.tenant}`);
    return { resources: [...(s.resources ?? []), `db:${s.tenant}`] };
  })
  .addNode('create-bucket', async (s) => {
    provisioner.create(`bucket:${s.tenant}`);
    return { resources: [...(s.resources ?? []), `bucket:${s.tenant}`] };
  })
  .addEdge(START, 'create-db')
  .addEdge('create-db', 'create-bucket')
  .addEdge('create-bucket', END)
  .compile();

const flow = new Workflow<{ tenant: string }>('langgraph-provision')
  .step('run-graph', async (ctx) => {
    const out = await graph.invoke({ tenant: ctx.input.tenant, resources: [] });
    return { resources: out.resources };
  }, {
    compensate: async (ctx) => {
      const rec = ctx.steps['run-graph'] as { resources: string[] } | undefined;
      // Reverse, because the graph created them in order.
      for (const r of [...(rec?.resources ?? [])].reverse()) provisioner.destroy(r);
    },
  })
  .step('bill', async () => { throw new Error('billing provider rejected the tenant'); });
```

:::note[Per-node durability in LangGraph]
Invoking a compiled graph inside one `.step()` creates a single journal entry, so a mid-graph crash replays from the start of the graph. For per-node durability, attach a LangGraph checkpointer inside the step or lift nodes into separate `.step()` calls.
:::

## The trap that catches everyone

Whichever SDK you use, never store compensation state only in process memory:

| Wrong (breaks on restart) | Right (survives restarts) |
|---|---|
| Handler closes over a local array | Handler reads `ctx.steps[...]` from storage |
| Effects tracked in a module variable | Effects returned by the step or stored in `AgentJournal` |
| Undo keyed on an in-memory counter | Undo keyed on [`ctx.forwardIdempotencyKey`](/guide/workflow/durability/#idempotency-keys) or `agentEffectKey()` |

Every code sample on this page is verified continuously in CI against the real installed SDK packages (using deterministic offline models where network APIs would otherwise be required).

Next: [Durability & Idempotency](/guide/workflow/durability/) for crash/partition recovery, or [Rollback (Saga)](/guide/workflow/rollback/) for the complete unwind rules.
