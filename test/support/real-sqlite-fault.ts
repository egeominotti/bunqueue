/**
 * Real SQLite fault-injection helpers using native SQLite triggers on a real Database.
 * Exercises WriteBuffer, BatchInsertManager, and SqliteStorage through genuine SQLite
 * engine errors without swapping or mocking storage internals.
 */
import type { Database } from 'bun:sqlite';

const TRIGGER_NAME = 'bq_test_abort_jobs_insert';

function escapeSqlString(message: string): string {
  return message.replaceAll("'", "''");
}

/** Make every INSERT into `jobs` fail inside SQLite with a real SQLITE_ABORT error. */
export function installJobsInsertAbortTrigger(
  db: Database,
  message = 'Simulated SQLite disk error'
): void {
  removeJobsInsertAbortTrigger(db);
  db.run(
    `CREATE TEMP TRIGGER ${TRIGGER_NAME} BEFORE INSERT ON jobs
     BEGIN
       SELECT RAISE(ABORT, '${escapeSqlString(message)}');
     END;`
  );
}

/** Make INSERT into `jobs` fail only for one specific job ID (real row-level failure). */
export function installPoisonJobIdAbortTrigger(
  db: Database,
  poisonJobId: string,
  message = 'Simulated poison job constraint error'
): void {
  removeJobsInsertAbortTrigger(db);
  db.run(
    `CREATE TEMP TRIGGER ${TRIGGER_NAME} BEFORE INSERT ON jobs
     WHEN NEW.id = '${escapeSqlString(poisonJobId)}'
     BEGIN
       SELECT RAISE(ABORT, '${escapeSqlString(message)}');
     END;`
  );
}

/** Remove any active test abort trigger. */
export function removeJobsInsertAbortTrigger(db: Database): void {
  db.run(`DROP TRIGGER IF EXISTS temp.${TRIGGER_NAME}`);
}

/**
 * Trigger a genuine SQLITE_FULL error on INSERT into `jobs` using a tiny attached
 * in-memory database while keeping `main.dlq` and other tables writable.
 */
export function installSqliteFullJobsTrigger(db: Database): void {
  removeSqliteFullJobsTrigger(db);
  db.run(`ATTACH DATABASE ':memory:' AS bq_full_fault`);
  db.run(`PRAGMA bq_full_fault.max_page_count = 2`);
  db.run(`CREATE TABLE bq_full_fault.sink (blob BLOB)`);
  db.run(
    `CREATE TEMP TRIGGER ${TRIGGER_NAME} BEFORE INSERT ON jobs
     BEGIN
       INSERT INTO bq_full_fault.sink VALUES (zeroblob(200000));
     END;`
  );
}

/** Remove the SQLITE_FULL trigger and detach the tiny fault database. */
export function removeSqliteFullJobsTrigger(db: Database): void {
  db.run(`DROP TRIGGER IF EXISTS temp.${TRIGGER_NAME}`);
  try {
    db.run(`DETACH DATABASE bq_full_fault`);
  } catch {
    // Not attached
  }
}
