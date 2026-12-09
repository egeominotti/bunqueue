import type { DocIsoSpec } from '../../components/diagrams/isoTypes';

export const WORKFLOWS_ISO = {
  'guide/workflow': {
    eyebrow: 'Durable Execution Engine',
    title: 'Chain checkpointed steps, branches, sleeps, signals, and Saga rollbacks',
    caption:
      '<strong>Zero extra orchestrator:</strong> run multi-step workflows straight on SQLite or multi-pod PostgreSQL 17-19—crashes resume from the last finished step, never from scratch.',
    scene: {
      kind: 'dag',
      root: { label: 'Workflow Run', sub: 'engine.start()', tone: 'pink' },
      branches: [
        { label: 'Step + Retry', tone: 'indigo' },
        { label: 'Sleep / Signal', tone: 'amber' },
        { label: 'Saga Rollback', tone: 'rose' },
      ],
      sink: { label: 'Checkpoint DB', sub: 'SQLite or PG 17-19', tone: 'teal', shape: 'cylinder' },
      leftEdge: 'execute',
      rightEdge: 'checkpoint',
      footer: 'Built-in compensation, human approval gates, and multi-pod lease fencing',
    },
  },
  'guide/workflow/quickstart': {
    eyebrow: 'First Workflow in 4 Steps',
    title: 'Define steps once, start a run, checkpoint each output, and inspect state',
    caption:
      '<strong>Replay-safe by design:</strong> every completed <code>.step()</code> output is stored immediately so a restart skips finished work and continues right where it stopped.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'DEF', label: 'Workflow()', sub: 'typed steps', tone: 'neutral' },
        { badge: 'ENG', label: 'Engine.start()', sub: 'creates run ID', tone: 'pink' },
        {
          badge: 'SAVE',
          label: 'Step Checkpoints',
          sub: 'SQLite or PG',
          tone: 'indigo',
          shape: 'cylinder',
        },
        { badge: 'DONE', label: 'Final Output', sub: 'getExecution(id)', tone: 'teal' },
      ],
      edges: ['register', 'checkpoint', 'complete'],
      footer: 'Zero external Temporal/Inngest servers required—runs in your app process',
    },
  },
  'guide/workflow/steps': {
    eyebrow: 'Control Flow Primitives',
    title: 'Compose sequential steps, parallel fan-out, conditional branches, and loops',
    caption:
      '<strong>Plain TypeScript control flow:</strong> combine <code>.step()</code>, <code>.branch()</code>, <code>.parallel()</code>, <code>.forEach()</code>, and <code>.subWorkflow()</code> with typed context.',
    scene: {
      kind: 'dag',
      root: { label: 'Step Input', sub: 'ctx.input', tone: 'neutral' },
      branches: [
        { label: '.branch() route', tone: 'indigo' },
        { label: '.parallel() fanout', tone: 'pink' },
        { label: '.forEach() items', tone: 'amber' },
      ],
      sink: { label: 'ctx.steps[name]', sub: 'memoized outputs', tone: 'teal', shape: 'cylinder' },
      leftEdge: 'orchestrate',
      rightEdge: 'memoize',
      footer: 'Every step supports per-step retry counts, timeouts, and compensation hooks',
    },
  },
  'guide/workflow/rollback': {
    eyebrow: 'Saga Compensation Pattern',
    title: 'When a later step fails, undo completed steps automatically in reverse order',
    caption:
      '<strong>Consistent distributed state:</strong> attach a <code>compensate</code> handler to any side-effecting step; if step 3 fails, bunqueue unwinds step 2 then step 1 reliably.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'S1', label: 'Reserve Stock', sub: 'compensate: release', tone: 'teal' },
        { badge: 'S2', label: 'Charge Card', sub: 'compensate: refund', tone: 'indigo' },
        { badge: 'S3', label: 'Ship Fails!', sub: 'throws error', tone: 'rose' },
        { badge: 'UNDO', label: 'Reverse Unwind', sub: 'S2 → S1 rolled back', tone: 'amber' },
      ],
      edges: ['ok', 'ok', 'fail → unwind'],
      returnArc: {
        label: 'Compensations run in reverse order and are themselves durable',
        tone: 'amber',
      },
    },
  },
  'guide/workflow/durability': {
    eyebrow: 'Multi-Pod Crash Recovery',
    title: 'Stateless Engine pods share token-fenced execution leases in PostgreSQL 17-19',
    caption:
      '<strong>Zero leader election:</strong> if a pod crashes mid-workflow, a surviving pod recovers the expired lease, replays cached checkpoints, and finishes safely.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Engine Pod 1', sub: 'runs step 1..2', tone: 'teal' },
        { label: 'Engine Pod N', sub: 'takes over on crash', tone: 'indigo' },
      ],
      center: {
        label: 'PostgreSQL 17-19',
        sub: 'Fenced leases + steps',
        tone: 'indigo',
        shape: 'cylinder',
      },
      right: [
        { label: 'Cached Steps', sub: 'never re-executed', tone: 'teal' },
        { label: 'Durable Timers', sub: '.sleep() survives kill', tone: 'amber' },
      ],
      leftEdge: 'lease & checkpoint',
      rightEdge: 'guarantees',
      footer: 'Same Engine API works on single-node SQLite WAL or multi-pod PostgreSQL',
    },
  },
  'guide/workflow/approval': {
    eyebrow: 'Human-in-the-Loop Gate',
    title: 'Pause a run for hours or days at zero CPU cost until a human sends a signal',
    caption:
      '<strong>No polling threads:</strong> <code>.waitFor(event)</code> persists execution state and releases the worker; calling <code>engine.signal()</code> resumes immediately.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'RUN', label: 'Draft Action', sub: 'step completes', tone: 'indigo' },
        {
          badge: 'PARK',
          label: '.waitFor()',
          sub: '0% CPU while waiting',
          tone: 'amber',
          shape: 'cylinder',
        },
        { badge: 'SIG', label: 'Human Signal', sub: 'approve / reject', tone: 'pink' },
        { badge: 'GO', label: 'Resume Step', sub: 'execute or unwind', tone: 'teal' },
      ],
      edges: ['park state', 'engine.signal()', 'continue'],
      returnArc: {
        label: 'Optional timeout triggers automatic fallback or Saga rollback',
        tone: 'rose',
      },
    },
  },
  'guide/workflow/api': {
    eyebrow: 'Workflow API Map',
    title: 'Build typed workflows, drive runs with Engine, and observe live state',
    caption:
      '<strong>Three clean surfaces:</strong> fluent <code>Workflow</code> builder for definitions, <code>Engine</code> for execution/signals/recovery, and read/subscribe helpers for UIs.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Workflow Builder', sub: 'step · branch · parallel', tone: 'pink' },
        { label: 'Engine Runtime', sub: 'start · signal · cancel', tone: 'indigo' },
      ],
      center: { label: 'Run Store', sub: 'SQLite / PostgreSQL', tone: 'teal', shape: 'cylinder' },
      right: [
        { label: 'Query State', sub: 'getExecution · list', tone: 'neutral' },
        { label: 'Live Events', sub: 'subscribe · archive', tone: 'amber' },
      ],
      leftEdge: 'define & drive',
      rightEdge: 'inspect & stream',
      footer: 'Full TypeScript inference flows from input schema through every ctx.steps key',
    },
  },
  'guide/mcp': {
    eyebrow: 'Model Context Protocol',
    title: 'Connect Claude, Cursor, or any MCP client to inspect and control 79 queue tools',
    caption:
      '<strong>AI-native operations:</strong> launch <code>bunqueue-mcp</code> over stdio or HTTP so coding assistants can inspect queues, replay DLQs, manage crons, and debug failures safely.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Claude / Cursor', sub: 'IDE & desktop clients', tone: 'indigo' },
        { label: 'Custom Agents', sub: 'MCP stdio / HTTP', tone: 'neutral' },
      ],
      center: { label: 'MCP Server', sub: '79 primary tools', tone: 'pink' },
      right: [
        { label: 'Queues & DLQ', sub: 'push · triage · retry', tone: 'teal' },
        { label: 'Crons & Flows', sub: 'schedules · webhooks', tone: 'amber' },
      ],
      leftEdge: 'tool calls',
      rightEdge: 'live broker actions',
      footer: 'Runs in embedded SQLite mode or connects to any remote TCP bunqueue server',
    },
  },
  'guide/workflow/ai-agents': {
    eyebrow: 'Durable Agent Loop',
    title: 'Checkpoint every LLM turn and tool effect so crashes never re-bill tokens',
    caption:
      '<strong>Reliability for AI:</strong> wrap each model turn in a durable step, keep side effects idempotent with <code>compensate</code>, and gate risky tool calls with human approval.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'LLM', label: 'Model Turn', sub: 'checkpointed step', tone: 'indigo' },
        { badge: 'TOOL', label: 'Intent Tools', sub: 'validated args', tone: 'pink' },
        { badge: 'GATE', label: 'Approve / Run', sub: 'compensatable effect', tone: 'amber' },
        {
          badge: 'DONE',
          label: 'Durable State',
          sub: 'zero lost progress',
          tone: 'teal',
          shape: 'cylinder',
        },
      ],
      edges: ['plan', 'dispatch', 'commit'],
      returnArc: {
        label: 'Process crash resumes from last saved turn without re-calling LLM',
        tone: 'teal',
      },
    },
  },
  'guide/workflow/agent-sdks': {
    eyebrow: 'Agent SDK Wrapper',
    title: 'Run Claude Agent SDK, OpenAI Agents, Mastra, or LangGraph inside a durable saga',
    caption:
      '<strong>Clean ownership seam:</strong> let your agent SDK run the prompt/tool loop while bunqueue journals sessions, checkpoints business effects, and rolls back failed turns.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Claude / OpenAI', sub: 'Agent SDKs', tone: 'indigo' },
        { label: 'Mastra / LangGraph', sub: 'Graph & thread agents', tone: 'amber' },
      ],
      center: { label: 'bunqueue Saga', sub: 'Durable step boundary', tone: 'pink' },
      right: [
        { label: 'AgentJournal', sub: 'session + effect log', tone: 'teal', shape: 'cylinder' },
        { label: 'Rollback + Gate', sub: 'compensate · approval', tone: 'rose' },
      ],
      leftEdge: 'agent turns',
      rightEdge: 'durable guarantees',
      footer: 'Never imposes a default model—bring your own provider, keys, and harness',
    },
  },
  'guide/ai-gpu-queues': {
    eyebrow: 'AI, LLM & GPU Operational Backbone',
    title: 'Replace 5 separate AI infra pieces with one MIT queue & workflow binary',
    caption:
      '<strong>Built for AI &amp; GPU fleets:</strong> enforce 64-bit TPM budgets with <code>weight</code>, route H100/A100 pools via <code>tags</code>, burst onto spot tiers with <code>minWaitMs</code>/<code>minWaiting</code>, and stream tokens over SSE.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Web API', sub: 'TS / Go · weight+tags', tone: 'indigo' },
        { label: 'GPU Fleet', sub: 'Python H100 / vLLM', tone: 'teal' },
      ],
      center: {
        label: 'bunqueue Broker',
        sub: 'SQLite WAL or PG 17-19',
        tone: 'pink',
        shape: 'cylinder',
      },
      right: [
        { label: 'TPM & Tags', sub: '64-bit weight + GIN', tone: 'amber' },
        { label: 'SSE & Sagas', sub: 'job.stream + 79 MCP', tone: 'teal' },
      ],
      leftEdge: 'push · pull · stream',
      rightEdge: 'enforced in broker',
      footer: 'One MIT binary across Bun, Node.js, Deno, Python, Go, and Rust (C01-C23)',
    },
  },
  'guide/streaming': {
    eyebrow: 'Incremental Worker-to-Client Streaming',
    title: 'Stream tokens from background workers to browsers with replay & retry safety',
    caption:
      '<strong>Zero Redis Pub/Sub required:</strong> workers emit chunks via <code>job.stream()</code>; clients consume live over TCP or HTTP SSE <code>GET /jobs/:id/stream</code> with <code>Last-Event-ID</code> replay and terminal <code>event: done</code>.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'WRK', label: 'job.stream()', sub: 'lease-fenced emit', tone: 'pink' },
        {
          badge: 'BUF',
          label: 'Ring / PG v27',
          sub: '1,024 chunks · 2 MiB',
          tone: 'indigo',
          shape: 'cylinder',
        },
        { badge: 'SUB', label: 'Capture + Replay', sub: 'zero gaps/dupes', tone: 'amber' },
        { badge: 'SSE', label: 'Browser / SDK', sub: 'Last-Event-ID + done', tone: 'teal' },
      ],
      edges: ['StreamChunk', 'NOTIFY / live', 'monotonic seq'],
      returnArc: {
        label: 'Disconnect? Reconnect with Last-Event-ID or ?afterSeq= to replay missed tokens',
        tone: 'teal',
      },
    },
  },
} as const satisfies Record<string, DocIsoSpec>;
