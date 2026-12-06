import { storageLog } from '../../../shared/logger';
import { listPostgresCrons, reconcilePostgresCronsOnStartup } from './crons';
import { maintainPostgresDlq, repairPostgresDlq } from './dlqMaintenance';
import { prunePostgresEventCommits } from './eventJournal';
import { prunePostgresCompletionTombstones } from './completionLifecycle';
import { prunePostgresGroupStates } from './groupStateRetention';
import { recoverExpiredPostgresLeases } from './recovery';
import { sweepPostgresEventRetention } from './telemetry';
import { isRetryablePostgresTransactionError, postgresErrorSqlState } from './transactionRetry';
import { purgeStalePostgresBrokers } from './brokerSessions';
import { purgeStalePostgresWorkers } from './workers';
import type { PostgresContext } from './context';
import type { PostgresFlowFailureMaintenance } from './flowFailureMaintenance';
import type { PostgresPostCommitMaintenance } from './postCommitMaintenance';

async function runStartupMaintenanceStep(
  ctx: PostgresContext,
  step: string,
  operation: () => Promise<unknown>
): Promise<void> {
  try {
    await operation();
  } catch (error) {
    if (!isRetryablePostgresTransactionError(error)) throw error;
    storageLog.warn('Deferring PostgreSQL startup maintenance step due to transient contention', {
      namespace: ctx.config.namespace,
      brokerId: ctx.config.brokerId,
      step,
      sqlState: postgresErrorSqlState(error),
      error: error instanceof Error ? error.message : String(error),
    });
  }
}

/** Run post-registration startup recovery and retention sweeps in order. */
export async function runPostgresStartupMaintenance(
  ctx: PostgresContext,
  flowFailures: PostgresFlowFailureMaintenance
): Promise<void> {
  await runStartupMaintenanceStep(ctx, 'cron-reconcile', () =>
    reconcilePostgresCronsOnStartup(ctx)
  );
  await runStartupMaintenanceStep(ctx, 'lease-recovery', () => recoverExpiredPostgresLeases(ctx));
  // Reported, not fatal: one bad record must not keep the broker from starting.
  await flowFailures.recover(true);
  await runStartupMaintenanceStep(ctx, 'dlq-repair', () => repairPostgresDlq(ctx));
  await runStartupMaintenanceStep(ctx, 'completion-retention', () =>
    prunePostgresCompletionTombstones(ctx)
  );
  await runStartupMaintenanceStep(ctx, 'group-state-retention', () =>
    prunePostgresGroupStates(ctx)
  );
  await runStartupMaintenanceStep(ctx, 'event-retention', () => sweepPostgresEventRetention(ctx));
  await runStartupMaintenanceStep(ctx, 'event-commit-gc', () => prunePostgresEventCommits(ctx));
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
  void postCommitMaintenance.run('completion-retention', () =>
    prunePostgresCompletionTombstones(ctx)
  );
  void postCommitMaintenance.run('group-state-retention', () => prunePostgresGroupStates(ctx));
}
