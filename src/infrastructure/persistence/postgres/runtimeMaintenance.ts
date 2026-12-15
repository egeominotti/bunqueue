import { storageLog } from '../../../shared/logger';
import { listPostgresCrons, reconcilePostgresCronsOnStartup } from './crons';
import { maintainPostgresDlq, repairPostgresDlq } from './dlqMaintenance';
import { prunePostgresEventCommits } from './eventJournal';
import { sweepPostgresCompletionRetention } from './completionLifecycle';
import { prunePostgresGroupStates } from './groupStateRetention';
import { pruneExpiredPostgresJobStreams } from './jobStreams';
import { recoverExpiredPostgresLeases } from './recovery';
import { sweepAllPostgresRelayExpiredNodes } from './relayMaintenance';
import { sweepPostgresEventRetention } from './telemetry';
import {
  assertPostgresOperationNotAborted,
  isRetryablePostgresTransactionError,
} from './transactionRetry';
import {
  isRetryablePostgresStartupConnectionError,
  postgresErrorLogMeta,
  runPostgresStartupWithRetry,
} from './startupRetry';
import { purgeStalePostgresBrokers } from './brokerSessions';
import { purgeStalePostgresWorkers } from './workers';
import type { PostgresContext } from './context';
import type { PostgresFlowFailureMaintenance } from './flowFailureMaintenance';
import {
  POSTGRES_MAINTENANCE_CONTENDED,
  type PostgresPostCommitMaintenance,
} from './postCommitMaintenance';

export interface PostgresStartupMaintenanceOptions {
  readonly signal?: AbortSignal;
  readonly runStartupStep?: <T>(step: string, operation: () => Promise<T>) => Promise<T>;
}

async function runStartupCronReconcile(
  ctx: PostgresContext,
  options?: PostgresStartupMaintenanceOptions
): Promise<void> {
  assertPostgresOperationNotAborted(options?.signal);
  const run = () => reconcilePostgresCronsOnStartup(ctx);
  try {
    if (options?.runStartupStep) await options.runStartupStep('cron-reconcile', run);
    else await runPostgresStartupWithRetry(ctx, 'cron-reconcile', run, { signal: options?.signal });
  } catch (error) {
    if (!isRetryablePostgresTransactionError(error)) throw error;
    const { code, sqlState } = postgresErrorLogMeta(error);
    storageLog.warn(
      'Deferring PostgreSQL startup cron reconciliation due to peer lock contention',
      {
        namespace: ctx.config.namespace,
        brokerId: ctx.config.brokerId,
        step: 'cron-reconcile',
        code,
        sqlState,
        error: error instanceof Error ? error.message : String(error),
      }
    );
  }
}

async function runStartupMaintenanceStep(
  ctx: PostgresContext,
  step: string,
  operation: () => Promise<unknown>,
  signal?: AbortSignal
): Promise<void> {
  assertPostgresOperationNotAborted(signal);
  try {
    await operation();
  } catch (error) {
    if (
      !isRetryablePostgresTransactionError(error) &&
      !isRetryablePostgresStartupConnectionError(error)
    ) {
      throw error;
    }
    const { code, sqlState } = postgresErrorLogMeta(error);
    storageLog.warn(
      'Deferring PostgreSQL startup maintenance step due to transient contention or failover',
      {
        namespace: ctx.config.namespace,
        brokerId: ctx.config.brokerId,
        step,
        code,
        sqlState,
        error: error instanceof Error ? error.message : String(error),
      }
    );
  }
}

/** Run post-registration startup recovery and retention sweeps in order. */
export async function runPostgresStartupMaintenance(
  ctx: PostgresContext,
  flowFailures: PostgresFlowFailureMaintenance,
  options?: PostgresStartupMaintenanceOptions
): Promise<void> {
  const signal = options?.signal;
  await runStartupCronReconcile(ctx, options);
  await runStartupMaintenanceStep(
    ctx,
    'lease-recovery',
    () => recoverExpiredPostgresLeases(ctx),
    signal
  );
  // Reported, not fatal: one bad record must not keep the broker from starting.
  assertPostgresOperationNotAborted(signal);
  await flowFailures.recover(true);
  await runStartupMaintenanceStep(ctx, 'dlq-repair', () => repairPostgresDlq(ctx), signal);
  await runStartupMaintenanceStep(
    ctx,
    'completion-retention',
    () => sweepPostgresCompletionRetention(ctx),
    signal
  );
  await runStartupMaintenanceStep(
    ctx,
    'group-state-retention',
    () => prunePostgresGroupStates(ctx),
    signal
  );
  await runStartupMaintenanceStep(
    ctx,
    'event-retention',
    () => sweepPostgresEventRetention(ctx),
    signal
  );
  await runStartupMaintenanceStep(
    ctx,
    'event-commit-gc',
    () => prunePostgresEventCommits(ctx),
    signal
  );
  await runStartupMaintenanceStep(
    ctx,
    'relay-retention',
    () => sweepAllPostgresRelayExpiredNodes(ctx),
    signal
  );
}

/** Pre-registration cron table warmup check. */
export async function warmPostgresCronTable(ctx: PostgresContext): Promise<void> {
  await listPostgresCrons(ctx);
}

/** Schedule retryable periodic DLQ, worker/broker purge, and retention sweeps. */
export function runPostgresPeriodicSweeps(
  ctx: PostgresContext,
  postCommitMaintenance: PostgresPostCommitMaintenance
): void {
  void postCommitMaintenance.run('dlq', async () => {
    await maintainPostgresDlq(ctx);
    await purgeStalePostgresWorkers(ctx);
    await purgeStalePostgresBrokers(ctx);
  });
  void postCommitMaintenance.run('event-retention', () => sweepPostgresEventRetention(ctx));
  void postCommitMaintenance.run('completion-retention', async () =>
    (await sweepPostgresCompletionRetention(ctx)) === null ? POSTGRES_MAINTENANCE_CONTENDED : 0
  );
  void postCommitMaintenance.run('group-state-retention', () => prunePostgresGroupStates(ctx));
  void postCommitMaintenance.run('job-stream-retention', () => pruneExpiredPostgresJobStreams(ctx));
  void postCommitMaintenance.run('relay-retention', () => sweepAllPostgresRelayExpiredNodes(ctx));
}
