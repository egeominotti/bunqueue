/** CLI entry runner for `bunqueue top` (interactive TTY, `--once`, `--json`, and `--demo`). */

import { stdoutColorEnabled } from '../../shared/colorSupport';
import { VERSION } from '../../shared/version';
import { CommandError } from '../commands/types';
import type { GlobalOptions } from '../globalOptions';
import { emitLocalOutput } from '../localOutput';
import { parseTopArgs } from './args';
import { TopTcpClient } from './client';
import { createDemoDataSource } from './demo';
import { loadInitialTopState, runInteractiveTui } from './interactive';
import { renderFrame } from './render';
import { visibleQueues } from './state';
import type { TopCliOptions, TopDataSource } from './types';

function terminalSize(): { cols: number; rows: number } {
  return { cols: process.stdout.columns || 110, rows: process.stdout.rows || 30 };
}

function errMsg(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

async function runSingleSnapshot(
  source: TopDataSource,
  cliOpts: TopCliOptions,
  json: boolean
): Promise<number> {
  let state = await loadInitialTopState(source, cliOpts);
  const snapshot = state.snapshot!;
  const dlqTarget = cliOpts.queue ?? visibleQueues(state)[0]?.name;

  if (cliOpts.view === 'dlq' && dlqTarget) {
    const dlqTriage = await source.fetchDlqTriage(dlqTarget, cliOpts.dlqLimit);
    state = { ...state, dlqQueue: dlqTarget, dlqTriage };
  }

  if (json) {
    emitLocalOutput(
      {
        exitCode: 0,
        json: { ok: true, snapshot, ...(state.dlqTriage ? { dlqTriage: state.dlqTriage } : {}) },
        text: '',
      },
      true
    );
    return 0;
  }

  const { cols, rows } = terminalSize();
  process.stdout.write(`${renderFrame(state, cols, rows, stdoutColorEnabled())}\n`);
  return 0;
}

/** Execute `bunqueue top` with global TCP/TLS/auth/JSON options (or built-in `--demo`). */
export async function runTopCommand(args: string[], options: GlobalOptions): Promise<number> {
  let cliOpts: TopCliOptions;
  try {
    cliOpts = parseTopArgs(args);
  } catch (err) {
    const message = errMsg(err);
    emitLocalOutput(
      {
        exitCode: err instanceof CommandError ? 2 : 1,
        json: { ok: false, error: message },
        text: `Error: ${message}`,
        stream: 'stderr',
      },
      options.json
    );
    return err instanceof CommandError ? 2 : 1;
  }

  const source: TopDataSource = cliOpts.demo
    ? createDemoDataSource(`${VERSION}-demo`)
    : new TopTcpClient({
        host: options.host,
        port: options.port,
        token: options.token,
        tls: options.tls,
      });

  try {
    const interactive =
      !cliOpts.once &&
      !options.json &&
      process.stdout.isTTY === true &&
      process.stdin.isTTY === true;
    return interactive
      ? await runInteractiveTui(source, cliOpts)
      : await runSingleSnapshot(source, cliOpts, options.json);
  } catch (err) {
    const message = errMsg(err);
    emitLocalOutput(
      {
        exitCode: 1,
        json: { ok: false, error: message },
        text: `Error: ${message}`,
        stream: 'stderr',
      },
      options.json
    );
    return 1;
  } finally {
    source.close();
  }
}
