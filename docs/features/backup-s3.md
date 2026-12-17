# S3 Backup

> **Category:** Infrastructure · **Source:** `src/infrastructure/backup/{index,s3Backup,s3BackupConfig,s3BackupDefaults,s3BackupOperations,sqliteBackupFiles,s3BackupIo,backupTelemetry}.ts`, `src/config/backup.ts`

## Purpose & Boundary

Creates off-host, transactionally consistent gzip-compressed snapshots of bunqueue's SQLite database paired with JSON metadata (`size`, `compressedSize`, `checksum` SHA-256, `compressed: true`). Shared by the scheduled server backup (`bootstrap.ts`), Cloud `s3:backup` trigger, and local `bunqueue backup` CLI.

- **Persistent SQLite only:** enabling S3 backup with `memory` or `postgres` storage is a fatal startup error (`bootServer` exits `1` before binding; `bunqueue backup` refuses memory/PostgreSQL).
- **Flush guarantee:** server-side snapshots first call `QueueManager.flushPersistence()`, aborting if any `WriteBuffer` entry stays pending so snapshots never omit accepted in-memory state.

## Configuration

Parsed uniformly by `src/config/backup.ts` (config file `backup.*` > `S3_*` > `AWS_*` > defaults):

| Env var | Config field | Default / Rule |
| --- | --- | --- |
| `S3_BACKUP_ENABLED` | `enabled` | `false` (boolean `1/0/true/false/yes/no/on/off`) |
| `S3_ACCESS_KEY_ID` / `AWS_ACCESS_KEY_ID` | `accessKeyId` | required when enabled |
| `S3_SECRET_ACCESS_KEY` / `AWS_SECRET_ACCESS_KEY` | `secretAccessKey` | required when enabled |
| `S3_SESSION_TOKEN` / `AWS_SESSION_TOKEN` | `sessionToken` | optional temporary credentials |
| `S3_BUCKET` / `AWS_BUCKET` | `bucket` | required when enabled |
| `S3_ENDPOINT` / `AWS_ENDPOINT` | `endpoint` | unset for AWS |
| `S3_VIRTUAL_HOSTED_STYLE` | `virtualHostedStyle` | provider default (boolean) |
| `S3_REGION` / `AWS_REGION` | `region` | `us-east-1` |
| `S3_BACKUP_INTERVAL` | `intervalMs` | `21600000` (6 h); whole ms `>= 60000` (`0`/no number warns -> default) |
| `S3_BACKUP_RETENTION` | `retention` | `7`; whole `>= 1` (`0`/no number warns -> default) |
| `S3_BACKUP_PREFIX` | `prefix` | `backups/` |
| `storage.dataPath` / data-path env chain | `databasePath` | required |
| constructor only | `timeoutMs` | `30000` ms per S3 attempt |

- **Server non-fatal degradation:** missing credentials or invalid interval/retention on SQLite record problems in `configErrors` without crashing the server; `start()` logs errors and schedules nothing, and manual `backup()` returns `{ success: false }`. The `bunqueue backup` CLI throws `ConfigError` on invalid interval/retention.
- **Programmatic guards:** `cleanupOldBackups` deletes nothing unless `retention` is a whole number `>= 1`; scheduling uses `safeInterval` and per-call deadlines use `safeTimeout`.

## Backup & Restore State Machines

### Backup (`S3BackupManager` & `s3BackupOperations.ts`)

`start()` is idempotent (first backup after 1 min, then every `intervalMs`); `stop()` invalidates scheduler generation without cancelling an in-flight `backup()`. Process-local overlap guard rejects concurrent runs on the same manager (not a distributed lock across processes).

1. Flush server `WriteBuffer` (`flushPersistence()`); abort if pending > 0.
2. Run SQLite `VACUUM INTO` on a separate connection to a unique sibling snapshot (captures committed WAL frames even if a reader pins `wal_checkpoint`).
3. Verify snapshot with `PRAGMA integrity_check`.
4. Gzip and compute SHA-256 over uncompressed bytes.
5. Generate collision-resistant key `${prefix}bunqueue-${timestamp}-${crypto.randomUUID()}.db`.
6. **Commit order:** upload `<key>.meta.json` **first**, then `<key>` (listing/retention treat `.db` as the committed set, so `.db` is never visible without metadata; immediate PUT failure cleans up both best-effort).
7. Prune `.db` + `.meta.json` pairs beyond newest `retention` entries (sorted by `LastModified DESC, key DESC`).
8. Remove local snapshot and sidecars in `finally`.

`BackupTelemetry` exposes zero-initialized Prometheus counters satisfying `attempts_total == successes_total + failures_total + (in_progress ? 1 : 0)`; overlaps increment only `overlap_rejections_total`.

### Restore (`bunqueue backup restore <key> --force`)

Requires `--force` and a stopped server:
1. Validate restore key via `validateBackupRestoreKey` (rejecting path traversal `..`, leading `/`, backslashes, and control characters) and download payload + `<key>.meta.json` (retried with per-attempt timeout).
2. Current format: validate metadata (enforcing `size <= DEFAULT_MAX_RESTORE_BYTES` 4 GiB), stream-decompress with bounded `gunzipAsync(downloaded, Math.min(metadata.size, DEFAULT_MAX_RESTORE_BYTES))` to block gzip bombs, and verify compressed/uncompressed sizes and SHA-256. Without metadata: accept only legacy **uncompressed** SQLite (reject unauthenticated gzip).
3. Verify `SQLite format 3` header (blocks empty payloads), write temp candidate, run `PRAGMA integrity_check`.
4. If an existing DB has a WAL/journal, open read/write and run `PRAGMA wal_checkpoint(TRUNCATE)` (busy/failed checkpoint aborts before touching sidecars).
5. Quarantine live `-wal`, `-shm`, `-journal` sidecars (rolled back on pre-swap error).
6. Atomically rename validated candidate over the main database and delete quarantined sidecars so stale WAL frames never replay.

## S3 Retry & Pagination Semantics

- Every S3 operation uses a 30 s per-attempt `safeTimeout` (local timeouts are terminal — never retried because in-flight PUTs cannot be cancelled).
- `S3Error` codes `SlowDown`, `InternalError`, `ServiceUnavailable`, and `RequestTimeout` retry up to 3 times (`500 / 1000 / 2000 ms`); permission/signature/unknown service codes fail immediately. Errors without a service code fall back to network/5xx message matching.
- `listBackups` validates continuation tokens (rejecting missing/repeated loops) and throws on S3 error instead of returning an empty list.

Verified by deterministic WAL/corruption/header tests and `test/model-based/backup-model.test.ts` + `enterprise-telemetry-model.test.ts`.

## Related Docs

- [Persistence](./persistence.md) · [Configuration](./configuration.md) · [CLI](./cli.md)
- [Stats & Monitoring](./stats-and-monitoring.md) · [Cloud Integration](./cloud-integration.md)
