/** Argument parser and help text for `bunqueue top`. */

import { parseArgs } from 'node:util';
import { CommandError, parseNumberArg } from '../commands/types';
import { parseNodeEndpoints } from './clusterArgs';
import { TOP_THEMES, parseTheme } from './themes';
import type { TopCliOptions, TopTheme, TopView } from './types';

const DEFAULT_INTERVAL_MS = 1000;
const MIN_INTERVAL_MS = 200;
const MAX_INTERVAL_MS = 60_000;
const DEFAULT_DLQ_LIMIT = 200;
const MIN_DLQ_LIMIT = 1;
const MAX_DLQ_LIMIT = 1000;
const DEFAULT_TCP_PORT = 6789;
const VALID_VIEWS: readonly TopView[] = [
  'queues',
  'workers',
  'crons',
  'dlq',
  'webhooks',
  'activity',
  'workflows',
  'nodes',
];

function parseBoundedInt(
  raw: string | undefined,
  name: string,
  min: number,
  max: number,
  fallback: number
): number {
  if (raw === undefined) return fallback;
  const parsed = parseNumberArg(raw, name);
  if (parsed === undefined || !Number.isInteger(parsed) || parsed < min || parsed > max) {
    throw new CommandError(`Invalid ${name}: ${raw}. Must be an integer between ${min} and ${max}`);
  }
  return parsed;
}

function parseView(raw: string | undefined): TopView {
  if (raw === undefined) return 'queues';
  const normalized = raw.trim().toLowerCase() as TopView;
  if (!VALID_VIEWS.includes(normalized)) {
    throw new CommandError(`Invalid view: ${raw}. Use one of: ${VALID_VIEWS.join(', ')}`);
  }
  return normalized;
}

function parseThemeArg(raw: string | undefined): TopTheme {
  if (raw === undefined) return 'cyber';
  const parsed = parseTheme(raw);
  if (!parsed) {
    throw new CommandError(`Invalid theme: ${raw}. Use one of: ${TOP_THEMES.join(', ')}`);
  }
  return parsed;
}

/** Parse command-specific arguments for `bunqueue top`. */
export function parseTopArgs(args: string[], defaultPort = DEFAULT_TCP_PORT): TopCliOptions {
  let values: Record<string, string | boolean | string[] | undefined>;
  let positionals: string[];
  try {
    const parsed = parseArgs({
      args,
      options: {
        interval: { type: 'string', short: 'i' },
        once: { type: 'boolean', default: false },
        demo: { type: 'boolean', default: false },
        queue: { type: 'string', short: 'q' },
        view: { type: 'string' },
        theme: { type: 'string' },
        limit: { type: 'string' },
        nodes: { type: 'string', multiple: true },
        node: { type: 'string', multiple: true },
        'workflow-db': { type: 'string' },
        'workflow-pg': { type: 'string' },
        'workflow-ns': { type: 'string' },
        'workflow-queue': { type: 'string' },
      },
      allowPositionals: true,
      strict: true,
    });
    values = parsed.values;
    positionals = parsed.positionals;
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new CommandError(message);
  }

  if (positionals.length > 0) {
    throw new CommandError(
      `Unexpected argument: ${positionals[0]}. Use --queue <name> to focus a queue`
    );
  }

  const intervalMs = parseBoundedInt(
    values.interval as string | undefined,
    'interval',
    MIN_INTERVAL_MS,
    MAX_INTERVAL_MS,
    DEFAULT_INTERVAL_MS
  );
  const dlqLimit = parseBoundedInt(
    values.limit as string | undefined,
    'limit',
    MIN_DLQ_LIMIT,
    MAX_DLQ_LIMIT,
    DEFAULT_DLQ_LIMIT
  );
  const view = parseView(values.view as string | undefined);
  const theme = parseThemeArg(values.theme as string | undefined);
  const queueRaw = values.queue as string | undefined;
  const queue = queueRaw?.trim() || undefined;
  if (queueRaw !== undefined && !queue) {
    throw new CommandError('Queue name must not be empty');
  }
  const wfDbRaw = values['workflow-db'] as string | undefined;
  const wfPgRaw = values['workflow-pg'] as string | undefined;
  const wfNsRaw = values['workflow-ns'] as string | undefined;
  const wfQueueRaw = values['workflow-queue'] as string | undefined;
  if (wfDbRaw !== undefined && !wfDbRaw.trim()) {
    throw new CommandError('--workflow-db must not be empty');
  }
  if (wfPgRaw !== undefined && !wfPgRaw.trim()) {
    throw new CommandError('--workflow-pg must not be empty');
  }
  if (wfNsRaw !== undefined && !wfNsRaw.trim()) {
    throw new CommandError('--workflow-ns must not be empty');
  }
  if (wfQueueRaw !== undefined && !wfQueueRaw.trim()) {
    throw new CommandError('--workflow-queue must not be empty');
  }
  const explicitDb = wfDbRaw?.trim() || undefined;
  const explicitPg = wfPgRaw?.trim() || undefined;
  if (explicitDb && explicitPg) {
    throw new CommandError(
      'Cannot configure both --workflow-db (SQLite) and --workflow-pg (PostgreSQL) at the same time'
    );
  }
  const workflowDb =
    explicitDb ??
    (explicitPg
      ? undefined
      : process.env.BUNQUEUE_WORKFLOW_DB?.trim() ||
        process.env.BUNQUEUE_MCP_WORKFLOW_DB?.trim() ||
        undefined);
  const workflowPg =
    explicitPg ??
    (explicitDb
      ? undefined
      : process.env.BUNQUEUE_WORKFLOW_POSTGRES_URL?.trim() ||
        process.env.BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL?.trim() ||
        undefined);
  const workflowNs =
    wfNsRaw?.trim() ||
    process.env.BUNQUEUE_WORKFLOW_POSTGRES_NAMESPACE?.trim() ||
    process.env.BUNQUEUE_MCP_WORKFLOW_POSTGRES_NAMESPACE?.trim() ||
    undefined;
  const workflowQueue =
    wfQueueRaw?.trim() ||
    process.env.BUNQUEUE_WORKFLOW_QUEUE?.trim() ||
    process.env.BUNQUEUE_MCP_WORKFLOW_QUEUE?.trim() ||
    undefined;
  if (workflowDb && workflowPg) {
    throw new CommandError(
      'Cannot configure both --workflow-db (SQLite) and --workflow-pg (PostgreSQL) at the same time'
    );
  }

  const rawNodes = [
    ...((values.nodes as string[] | undefined) ?? []),
    ...((values.node as string[] | undefined) ?? []),
  ];
  const nodes = rawNodes.length > 0 ? parseNodeEndpoints(rawNodes, defaultPort) : undefined;

  return {
    intervalMs,
    once: Boolean(values.once),
    demo: Boolean(values.demo),
    view,
    theme,
    queue,
    dlqLimit,
    ...(nodes ? { nodes } : {}),
    workflowDb,
    workflowPg,
    workflowNs,
    workflowQueue,
  };
}

/** Render dedicated help text for `bunqueue top --help`. */
export function renderTopHelp(): string {
  return `
Usage: bunqueue top [options]

Live terminal dashboard (TUI) for monitoring and operating a bunqueue server or multi-node cluster.

Options:
  -i, --interval <ms>     Refresh interval in milliseconds (default: 1000, range: 200-60000)
  -q, --queue <name>      Focus or pre-select a queue on startup
  --view <tab>            Initial view: queues, workers, crons, dlq, webhooks, activity, workflows, nodes
  --theme <name>          Color theme: cyber, tokyo, amber, mono (default: cyber)
  --limit <n>             Max DLQ entries clustered in DLQ triage (default: 200, max: 1000)
  --nodes <list>          Comma-separated cluster nodes: [label@]host[:port],... (env: BUNQUEUE_NODES)
  --node <endpoint>       Add one cluster node endpoint (repeatable)
  --workflow-db <path>    Workflow Engine SQLite dataPath for [7] Workflows (read + signal)
  --workflow-pg <url>     Workflow Engine PostgreSQL URL for [7] Workflows (read + signal)
  --workflow-ns <ns>      Workflow PostgreSQL namespace (default: default)
  --workflow-queue <q>    Workflow Engine step queue name (default: __wf:steps)
  --demo                  Run interactive built-in 3-node cluster simulator (no server required)
  --once                  Render one snapshot frame and exit (non-interactive)
  --json                  Output one live snapshot as JSON and exit
  -H, --host <host>       Server host (default: localhost)
  -p, --port <port>       TCP port (default: 6789)
  -t, --token <token>     Authentication token (env: BQ_TOKEN, BUNQUEUE_TOKEN)
  --tls, --tls-ca, --tls-no-verify   TLS connection options
  --help                  Show this help

Interactive keys:
  1..8 or Tab/Shift+Tab   Switch views: Queues, Workers, Crons, DLQ, Webhooks, Activity, Workflows, Nodes
  ↑/↓ or j/k              Move selection (PgUp/PgDn, g/G for top/bottom)
  Enter / Esc             Drill into queue/job/workflow or focus node / go back
  [ / ]  or  a (in Nodes) Cycle focused cluster node / return to ALL NODES aggregate
  p / l / c / n / D       Pause, rate-limit, concurrency, quick push, drain [y/N]
  d                       Open DLQ triage clusters for selected queue
  R / A / P (in DLQ)      Canary retry / retry all / purge DLQ [y/N]
  x / m / X (in Job)      Cancel / promote delayed / discard job to DLQ [y/N]
  s (in Workflows)        Deliver workflow signal (event or event={json})
  e / X (Webhooks/Crons)  Toggle webhook enabled / delete cron or webhook [y/N]
  M                       Compact memory on broker / all online cluster nodes [y/N]
  :                       Open k9s-style command palette (:nodes, :node <id|all>, :dlq, :theme, :pause)
  / / s / S               Live filter / cycle queue sort / reverse sort
  t / v / +/- / Space     Cycle theme / toggle split preview / speed / freeze polling
  r / ? / q / Ctrl+C      Refresh now / help overlay / quit cleanly
`;
}
