/** Argument parser and help text for `bunqueue top`. */

import { parseArgs } from 'node:util';
import { CommandError, parseNumberArg } from '../commands/types';
import { TOP_THEMES, parseTheme } from './themes';
import type { TopCliOptions, TopTheme, TopView } from './types';

const DEFAULT_INTERVAL_MS = 1000;
const MIN_INTERVAL_MS = 200;
const MAX_INTERVAL_MS = 60_000;
const DEFAULT_DLQ_LIMIT = 200;
const MIN_DLQ_LIMIT = 1;
const MAX_DLQ_LIMIT = 1000;
const VALID_VIEWS: readonly TopView[] = [
  'queues',
  'workers',
  'crons',
  'dlq',
  'webhooks',
  'activity',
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
export function parseTopArgs(args: string[]): TopCliOptions {
  let values: Record<string, string | boolean | undefined>;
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

  return {
    intervalMs,
    once: Boolean(values.once),
    demo: Boolean(values.demo),
    view,
    theme,
    queue,
    dlqLimit,
  };
}

/** Render dedicated help text for `bunqueue top --help`. */
export function renderTopHelp(): string {
  return `
Usage: bunqueue top [options]

Live terminal dashboard (TUI) for monitoring and operating a running bunqueue server.

Options:
  -i, --interval <ms>     Refresh interval in milliseconds (default: 1000, range: 200-60000)
  -q, --queue <name>      Focus or pre-select a queue on startup
  --view <tab>            Initial view: queues, workers, crons, dlq, webhooks, activity
  --theme <name>          Color theme: cyber, tokyo, amber, mono (default: cyber)
  --limit <n>             Max DLQ entries clustered in DLQ triage (default: 200, max: 1000)
  --demo                  Run interactive built-in simulator (no server required)
  --once                  Render one snapshot frame and exit (non-interactive)
  --json                  Output one live snapshot as JSON and exit
  -H, --host <host>       Server host (default: localhost)
  -p, --port <port>       TCP port (default: 6789)
  -t, --token <token>     Authentication token (env: BQ_TOKEN, BUNQUEUE_TOKEN)
  --tls, --tls-ca, --tls-no-verify   TLS connection options
  --help                  Show this help

Interactive keys:
  1..6 or Tab/Shift+Tab   Switch views: Queues, Workers, Crons, DLQ, Webhooks, Activity
  ↑/↓ or j/k              Move selection (PgUp/PgDn, g/G for top/bottom)
  Enter / Esc             Drill into queue -> job + logs / go back
  p / l / c / n / D       Pause, rate-limit, concurrency, quick push, drain [y/N]
  d                       Open DLQ triage clusters for selected queue
  R / A / P (in DLQ)      Canary retry / retry all / purge DLQ [y/N]
  x / m / X (in Job)      Cancel / promote delayed / discard job to DLQ [y/N]
  e / X (Webhooks/Crons)  Toggle webhook enabled / delete cron or webhook [y/N]
  M                       Compact broker memory [y/N]
  :                       Open k9s-style command palette (:dlq, :theme, :pause, :compact)
  / / s / S               Live filter / cycle queue sort / reverse sort
  t / v / +/- / Space     Cycle theme / toggle split preview / speed / freeze polling
  r / ? / q / Ctrl+C      Refresh now / help overlay / quit cleanly
`;
}
