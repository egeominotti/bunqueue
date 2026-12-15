/// <reference path="./bunqueue-client.d.ts" />
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import process from 'node:process';
import * as sdk from 'bunqueue-client';
import { runBunqueueContract } from '../../test/core-e2e/contracts/bunqueue-contract';
import { runConcurrencyPoolContract } from '../../test/core-e2e/contracts/concurrency-pool-contract';
import { runFlowProducerContract } from '../../test/core-e2e/contracts/flow-producer-contract';
import { runJobContract } from '../../test/core-e2e/contracts/job-contract';
import { runQueueControlContract } from '../../test/core-e2e/contracts/queue-control-contract';
import { runQueueCronContract } from '../../test/core-e2e/contracts/queue-cron-contract';
import { runQueueDlqContract } from '../../test/core-e2e/contracts/queue-dlq-contract';
import { runQueueEventsContract } from '../../test/core-e2e/contracts/queue-events-contract';
import { runQueueFlowContract } from '../../test/core-e2e/contracts/queue-flow-contract';
import { runQueueForwardContract } from '../../test/core-e2e/contracts/queue-forward-contract';
import { runQueueGroupContract } from '../../test/core-e2e/contracts/queue-group-contract';
import { runQueueGroupsV7Contract } from '../../test/core-e2e/contracts/queue-groups-v7-contract';
import { runQueueLimitsWorkerContract } from '../../test/core-e2e/contracts/queue-limits-worker-contract';
import { runQueueQueryContract } from '../../test/core-e2e/contracts/queue-query-contract';
import { runSandboxedWorkerContract } from '../../test/core-e2e/contracts/sandboxed-worker-contract';
import { runTcpConnectionPoolContract } from '../../test/core-e2e/contracts/tcp-connection-pool-contract';
import { runV6QueueSchedulerContract } from '../../test/core-e2e/contracts/v6-queue-scheduler-contract';
import { runV6RelayContract } from '../../test/core-e2e/contracts/v6-relay-contract';
import { runV6UtilitiesContract } from '../../test/core-e2e/contracts/v6-utilities-contract';
import { runWorkerContract } from '../../test/core-e2e/contracts/worker-contract';
import type { CoreE2eMode } from '../../test/core-e2e/support/harness';
import {
  setCoreE2eRuntimeContext,
  type ClientModule,
} from '../../test/core-e2e/support/runtime-context';
import { CoverageTracker } from '../../test/core-e2e/support/tracker';
import type { CertCell } from './applicability';
import { BrokerProcessManager } from './broker-process';
import { runBrokerAdminContract } from './contracts/broker-admin-contract';
import { runConnectionPoolContract } from './contracts/connection-pool-contract';
import { runExportsAndErrorsContract } from './contracts/exports-and-errors-contract';
import { runResilienceChaosContract } from './contracts/resilience-chaos-contract';
import { runV6ExportsContract } from './contracts/v6-exports-contract';
import type { SdkClientModule } from './contracts/types';
import {
  createExternalBrokerProvider,
  formatError,
  parseWorkerArgs,
  serializeRecords,
  type ContractError,
} from './worker-helpers';

const CANONICAL_CONTRACTS: ReadonlyArray<
  readonly [string, (mode: CoreE2eMode) => Promise<CoverageTracker>]
> = [
  ['queue-query', runQueueQueryContract],
  ['queue-control', runQueueControlContract],
  ['queue-limits-worker', runQueueLimitsWorkerContract],
  ['queue-groups-v7', runQueueGroupsV7Contract],
  ['queue-cron', runQueueCronContract],
  ['queue-dlq', runQueueDlqContract],
  ['queue-flow', runQueueFlowContract],
  ['queue-forward', runQueueForwardContract],
  ['flow-producer', runFlowProducerContract],
  ['worker', runWorkerContract],
  ['concurrency-pool', runConcurrencyPoolContract],
  ['sandboxed-worker', runSandboxedWorkerContract],
  ['job', runJobContract],
  ['queue-events', runQueueEventsContract],
  ['queue-group', runQueueGroupContract],
  ['bunqueue', runBunqueueContract],
  ['v6-queue-scheduler', runV6QueueSchedulerContract],
  ['v6-relay', runV6RelayContract],
  ['v6-utilities', runV6UtilitiesContract],
];

function verifyNonBunEmbeddedGuard(sdkModule: SdkClientModule): void {
  if (process.versions?.bun) {
    throw new Error('Expected non-Bun runtime, but process.versions.bun is defined');
  }
  let caught: unknown;
  try {
    const queue = new sdkModule.Queue('embed-guard', { embedded: true });
    queue.close();
  } catch (err) {
    caught = err;
  }
  const message = caught instanceof Error ? caught.message : String(caught ?? '');
  if (!caught || !/Embedded mode requires Bun/.test(message)) {
    throw new Error(`Expected /Embedded mode requires Bun/, got: ${message || 'no error thrown'}`);
  }
}

async function runContract(
  cell: CertCell,
  name: string,
  fn: () => Promise<CoverageTracker>,
  aggregate: CoverageTracker,
  errors: ContractError[]
): Promise<void> {
  const started = Date.now();
  try {
    const tracker = await fn();
    aggregate.merge(tracker);
    console.log(`[${cell}] PASS ${name} (${Date.now() - started}ms)`);
  } catch (error) {
    const message = formatError(error);
    errors.push({ contract: name, message });
    console.error(`[${cell}] FAIL ${name} (${Date.now() - started}ms): ${message}`);
  }
}

async function main(): Promise<void> {
  const args = parseWorkerArgs(process.argv.slice(2), import.meta.url);
  const brokers = new BrokerProcessManager(args.repoRoot);
  const sdkModule = sdk as unknown as SdkClientModule;
  const clientModule = sdk as unknown as ClientModule;
  const aggregate = new CoverageTracker();
  const errors: ContractError[] = [];
  const safely = async (label: string, fn: () => void | Promise<void>): Promise<void> => {
    try {
      await fn();
    } catch (error) {
      const detail = formatError(error);
      errors.push({ contract: 'cleanup', message: `${label}: ${detail}` });
      console.error(`[${args.cell}] FAIL cleanup (${label}): ${detail}`);
    }
  };

  try {
    if (args.cell === 'bun-embedded') {
      setCoreE2eRuntimeContext({
        client: clientModule,
        externalBroker: createExternalBrokerProvider(brokers, null),
        sandboxProcessorPath: args.sandboxProcessorPath,
      });
      for (const [name, run] of CANONICAL_CONTRACTS) {
        await runContract(args.cell, name, () => run('embedded'), aggregate, errors);
      }
      await runContract(
        args.cell,
        'exports-and-errors',
        () => runExportsAndErrorsContract(sdkModule, null, 'embedded'),
        aggregate,
        errors
      );
      await runContract(
        args.cell,
        'v6-exports',
        () => runV6ExportsContract(sdkModule, null, 'embedded'),
        aggregate,
        errors
      );
    } else {
      if (!args.host || !args.port || !Number.isInteger(args.port) || args.port <= 0) {
        throw new Error(`TCP cell ${args.cell} requires --host and valid --port`);
      }
      if (args.cell === 'node-tcp' || args.cell === 'deno-tcp') {
        try {
          verifyNonBunEmbeddedGuard(sdkModule);
          console.log(`[${args.cell}] PASS embedded-guard`);
        } catch (error) {
          const message = formatError(error);
          errors.push({ contract: 'embedded-guard', message });
          console.error(`[${args.cell}] FAIL embedded-guard: ${message}`);
        }
      }
      const conn = { host: args.host, port: args.port };
      setCoreE2eRuntimeContext({
        client: clientModule,
        externalBroker: createExternalBrokerProvider(brokers, conn, args.pgUrl),
        sandboxProcessorPath: args.sandboxProcessorPath,
      });
      for (const [name, run] of CANONICAL_CONTRACTS) {
        await runContract(args.cell, name, () => run('tcp'), aggregate, errors);
      }
      await runContract(
        args.cell,
        'tcp-connection-pool',
        () => runTcpConnectionPoolContract('tcp'),
        aggregate,
        errors
      );
      await runContract(
        args.cell,
        'broker-admin',
        () => runBrokerAdminContract(sdkModule, conn, 'tcp'),
        aggregate,
        errors
      );
      await runContract(
        args.cell,
        'connection-pool',
        () => runConnectionPoolContract(sdkModule, conn, 'tcp'),
        aggregate,
        errors
      );
      await runContract(
        args.cell,
        'exports-and-errors',
        () => runExportsAndErrorsContract(sdkModule, conn, 'tcp'),
        aggregate,
        errors
      );
      await runContract(
        args.cell,
        'v6-exports',
        () => runV6ExportsContract(sdkModule, conn, 'tcp'),
        aggregate,
        errors
      );
      if (args.runChaos) {
        await runContract(
          args.cell,
          'resilience-chaos',
          () => runResilienceChaosContract(sdkModule, brokers, 'tcp'),
          aggregate,
          errors
        );
      }
    }
  } catch (error) {
    const message = formatError(error);
    errors.push({ contract: args.cell, message });
    console.error(`[${args.cell}] FAIL runtime: ${message}`);
  } finally {
    await safely('setCoreE2eRuntimeContext', () => setCoreE2eRuntimeContext(null));
    await safely('closeAllSharedPools', () => sdkModule.closeAllSharedPools());
    await safely('closeSharedTcpClient', () => sdkModule.closeSharedTcpClient());
    await safely('shutdownManager', () => sdkModule.shutdownManager());
    await safely('brokers.closeAll', () => brokers.closeAll());
  }

  mkdirSync(dirname(args.outPath), { recursive: true });
  writeFileSync(
    args.outPath,
    `${JSON.stringify({ cell: args.cell, records: serializeRecords(aggregate), errors }, null, 2)}\n`,
    'utf8'
  );
  process.exitCode = errors.length > 0 ? 1 : 0;
}

await main();
