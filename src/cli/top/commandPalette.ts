/** k9s-style `:` command palette parser for `bunqueue top`. */

import { parseTheme } from './themes';
import type { TopTheme, TopView } from './types';

export type PaletteCommand =
  | { readonly kind: 'view'; readonly view: TopView }
  | { readonly kind: 'dlq'; readonly queue?: string }
  | { readonly kind: 'focus-node'; readonly target: string | null }
  | { readonly kind: 'theme'; readonly theme: TopTheme }
  | { readonly kind: 'pause'; readonly queue: string; readonly pause: boolean }
  | { readonly kind: 'drain'; readonly queue: string }
  | { readonly kind: 'compact' }
  | { readonly kind: 'help' }
  | { readonly kind: 'quit' }
  | { readonly kind: 'error'; readonly message: string };

const VIEW_ALIASES: Readonly<Record<string, TopView>> = {
  queue: 'queues',
  queues: 'queues',
  w: 'workers',
  worker: 'workers',
  workers: 'workers',
  c: 'crons',
  cron: 'crons',
  crons: 'crons',
  wh: 'webhooks',
  webhook: 'webhooks',
  webhooks: 'webhooks',
  act: 'activity',
  activity: 'activity',
  events: 'activity',
  log: 'activity',
  wf: 'workflows',
  workflow: 'workflows',
  workflows: 'workflows',
  n: 'nodes',
  nodes: 'nodes',
  cluster: 'nodes',
  brokers: 'nodes',
};

/** Parse a command entered after `:` in the TUI command palette. */
export function parsePaletteCommand(raw: string): PaletteCommand {
  const trimmed = raw.trim();
  if (!trimmed) {
    return { kind: 'error', message: 'Empty command. Try :queues, :workers, :dlq, :theme cyber' };
  }
  const parts = trimmed.split(/\s+/);
  const verb = parts[0].toLowerCase();
  const arg = parts.slice(1).join(' ').trim();

  if (verb === 'quit' || verb === 'exit' || verb === 'q!') return { kind: 'quit' };
  if (verb === 'q' && !arg) return { kind: 'quit' };
  if (verb === 'help' || verb === '?') return { kind: 'help' };
  if (verb === 'compact' || verb === 'gc') return { kind: 'compact' };

  if (verb === 'dlq' || verb === 'triage') {
    return { kind: 'dlq', queue: arg || undefined };
  }

  if (verb === 'node' || verb === 'focus') {
    if (!arg) return { kind: 'view', view: 'nodes' };
    const normalized = arg.toLowerCase();
    return {
      kind: 'focus-node',
      target: normalized === 'all' || normalized === '*' ? null : arg,
    };
  }

  if (Object.hasOwn(VIEW_ALIASES, verb)) {
    return { kind: 'view', view: VIEW_ALIASES[verb] };
  }

  if (verb === 'theme') {
    const theme = parseTheme(arg);
    if (!theme) {
      return { kind: 'error', message: 'Unknown theme. Use: cyber, tokyo, amber, mono' };
    }
    return { kind: 'theme', theme };
  }

  if (verb === 'pause' || verb === 'resume') {
    if (!arg) return { kind: 'error', message: `Usage: :${verb} <queue>` };
    return { kind: 'pause', queue: arg, pause: verb === 'pause' };
  }

  if (verb === 'drain') {
    if (!arg) return { kind: 'error', message: 'Usage: :drain <queue>' };
    return { kind: 'drain', queue: arg };
  }

  return {
    kind: 'error',
    message: `Unknown command ":${verb}". Try :queues, :workers, :crons, :dlq, :webhooks, :activity, :workflows, :nodes, :node <id|all>, :theme, :pause, :compact, :quit`,
  };
}
