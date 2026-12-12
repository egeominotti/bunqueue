#!/usr/bin/env bun

import { stdoutColorEnabled } from '../shared/colorSupport';
import { executeCommand } from './client';
import { executeBackupCommand, isBackupCommand } from './commands/backup';
import { runDoctorCommand } from './commands/doctor';
import { renderDoctorHelp } from './commands/doctorArgs';
import { runServer } from './commands/server';
import { runHealthcheck } from './commands/healthcheck';
import { runUpdateCommand } from './commands/update';
import { renderUpdateHelp } from './commands/updateArgs';
import { renderTopHelp } from './top/args';
import { runTopCommand } from './top/runner';
import {
  renderCronAddHelp,
  renderHelp,
  renderPushHelp,
  renderServerHelp,
  renderVersion,
} from './help';
import { parseGlobalOptions, type GlobalOptions } from './globalOptions';
import {
  collectVersionInfo,
  emitLocalOutput,
  formatVersionInfoText,
  type LocalOutput,
} from './localOutput';
import { VERSION } from '../shared/version';

export { parseGlobalOptions } from './globalOptions';

function finish(output: LocalOutput, json: boolean): never {
  emitLocalOutput(output, json);
  process.exit(output.exitCode);
}

function helpFor(command: string | undefined, color: boolean): string {
  if (command === 'start') return renderServerHelp();
  if (command === 'push') return renderPushHelp();
  if (command === 'cron') return renderCronAddHelp();
  if (command === 'doctor') return renderDoctorHelp();
  if (command === 'top') return renderTopHelp();
  if (command === 'update' || command === 'upgrade') return renderUpdateHelp();
  return renderHelp(color);
}

async function executeLocalCommand(
  command: string,
  args: string[],
  options: GlobalOptions
): Promise<boolean> {
  const { host, port, json } = options;

  if (command === 'healthcheck') {
    process.exit(await runHealthcheck(args, json));
  }

  if (command === 'top') {
    process.exit(await runTopCommand(args, options));
  }

  if (command === 'version') {
    const info = await collectVersionInfo(host, port + 1);
    finish(
      {
        exitCode: 0,
        json: { ok: true, ...info },
        text: formatVersionInfoText(info),
      },
      json
    );
  }

  if (command === 'doctor') {
    process.exit(await runDoctorCommand(args, options));
  }

  if (command === 'update' || command === 'upgrade') {
    process.exit(await runUpdateCommand(args, options));
  }

  if (!isBackupCommand(command)) return false;
  try {
    const result = await executeBackupCommand(args);
    finish(
      {
        exitCode: result.success ? 0 : 1,
        json: result,
        text: result.data
          ? `${result.message}\n${JSON.stringify(result.data, null, 2)}`
          : result.message,
      },
      json
    );
  } catch (error) {
    const message = error instanceof Error ? error.message : 'Unknown error occurred';
    finish(
      {
        exitCode: 1,
        json: { success: false, message },
        text: `Error: ${message}`,
        stream: 'stderr',
      },
      json
    );
  }
}

export async function main(): Promise<void> {
  const { options, commandArgs } = parseGlobalOptions();
  const command = commandArgs[0];

  if (options.version) {
    finish(
      {
        exitCode: 0,
        json: { ok: true, version: VERSION },
        text: renderVersion(VERSION),
      },
      options.json
    );
  }

  if (options.help) {
    const help = helpFor(command, !options.json && stdoutColorEnabled());
    finish(
      {
        exitCode: 0,
        json: { ok: true, help },
        text: help,
      },
      options.json
    );
  }

  if (!command || command === 'start' || command.startsWith('-')) {
    const serverArgs = command === 'start' ? commandArgs.slice(1) : commandArgs;
    await runServer(serverArgs, false);
    return;
  }

  if (await executeLocalCommand(command, commandArgs.slice(1), options)) {
    return;
  }

  await executeCommand(command, commandArgs.slice(1), {
    host: options.host,
    port: options.port,
    token: options.token,
    tls: options.tls,
    json: options.json,
  });
}

if (import.meta.main) {
  main().catch((error: unknown) => {
    const message = error instanceof Error ? error.message : 'Unknown error occurred';
    const json = process.argv.includes('--json');
    emitLocalOutput(
      {
        exitCode: 1,
        json: { ok: false, error: message },
        text: `Fatal error: ${message}`,
        stream: 'stderr',
      },
      json
    );
    process.exit(1);
  });
}
