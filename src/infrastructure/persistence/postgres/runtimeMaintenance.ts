import { listPostgresCrons, reconcilePostgresCronsOnStartup } from './crons';
import { maintainPostgresDlq, repairPostgresDlq } from './dlqMaintenance';
import { prunePostgresEventCommits } from './eventJournal';
import { prunePostgresCompletionTombstones } from './completionLifecycle';
import { prunePostgresGroupStates } from './groupStateRetention';
import { recoverExpiredPostgresLeases } from './recovery';
import { sweepPostgresEventRetention } from './telemetry';
import { purgeStalePostgresBrokers } from './brokerSessions';
import { purgeStalePostgresWorkers } from './workers';
import type { PostgresContext } from './context';
import type { PostgresFlowFailureMaintenance } from './flowFailureMaintenance';
import type { PostgresPostCommitMaintenance } from './postCommitMaintenance';

/** Run post-registration startup recovery and retention sweeps in order. */
export async function runPostgresStartupMaintenance(
  ctx: PostgresContext,
  flowFailures: PostgresFlowFailureMaintenance
): Promise<void> {
  await reconcilePostgresCronsOnStartup(ctx);
  await recoverExpiredPostgresLeases(ctx);
  // Reported, not fatal: one bad record must not keep the broker from starting.
  await flowFailures.recover(true);
  await repairPostgresDlq(ctx);
  await prunePostgresCompletionTombstones(ctx);
  await prunePostgresGroupStates(ctx);
  await sweepPostgresEventRetention(ctx);
  await prunePostgresEventCommits(ctx);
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
