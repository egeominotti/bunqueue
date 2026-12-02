---
title: 'S3 Backup: Automatic Off-Site Copies of Your Queue'
description: 'Automated gzip-compressed, SHA-256 verified SQLite snapshots to AWS S3, Cloudflare R2, MinIO, and DigitalOcean Spaces with safe offline restore.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/backup.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">server · s3 backup</span>
  <h1 class="bq-hero-h1 bq-bench-h1">The whole queue, backed up to <em>S3.</em></h1>
  <p class="bq-hero-sub">In SQLite mode, bunqueue uploads consistent, gzip-compressed, SHA-256 verified database snapshots to any S3-compatible bucket. PostgreSQL deployments use database-native backups and PITR.</p>
</div>

## Quick start

Configure credentials via environment variables (or `AWS_*` fallbacks) alongside a persistent `BUNQUEUE_DATA_PATH`. The first snapshot runs one minute after startup, then every 6 hours by default:

```bash
BUNQUEUE_DATA_PATH=/var/lib/bunqueue/bunqueue.db
S3_BACKUP_ENABLED=1
S3_BUCKET=my-backups
S3_ACCESS_KEY_ID=your-access-key
S3_SECRET_ACCESS_KEY=your-secret-key
S3_REGION=us-east-1
S3_BACKUP_INTERVAL=21600000   # 6 hours (minimum: 60000 ms)
S3_BACKUP_RETENTION=7         # snapshots kept (minimum: 1)
S3_BACKUP_PREFIX=backups/
```

Or configure the `backup` block in [`bunqueue.config.ts`](/guide/configuration/#backup-sqlite-only):

```typescript
import { defineConfig } from 'bunqueue';

export default defineConfig({
  storage: { dataPath: '/var/lib/bunqueue/bunqueue.db' },
  backup: {
    enabled: true,
    bucket: process.env.S3_BUCKET!,
    accessKeyId: process.env.S3_ACCESS_KEY_ID,
    secretAccessKey: process.env.S3_SECRET_ACCESS_KEY,
    sessionToken: process.env.S3_SESSION_TOKEN, // optional STS credentials
    region: 'us-east-1',
    interval: 6 * 60 * 60 * 1000,
    retention: 7,
  },
});
```

Enabling S3 backup without persistent SQLite (in-memory or PostgreSQL mode) fails startup before ports bind. Missing bucket/credentials log `S3 backup configuration invalid` and run the server without backups.

## Supported providers

Set `S3_ENDPOINT` (`backup.endpoint`) for S3-compatible services, and `S3_VIRTUAL_HOSTED_STYLE=true` if your provider requires bucket-in-host addressing:

| Provider | `S3_ENDPOINT` |
| --- | --- |
| AWS S3 | (default) |
| Cloudflare R2 | `https://<account>.r2.cloudflarestorage.com` |
| MinIO | `http://localhost:9000` |
| DigitalOcean Spaces | `https://<region>.digitaloceanspaces.com` |

## Backup and restore CLI

Backup commands run **locally** against the configured SQLite path (reading `bunqueue.config.ts` / `--config`, then `S3_*` env vars):

```bash
bunqueue backup now                                    # trigger immediate snapshot
bunqueue backup list                                   # list snapshots with size & age
bunqueue backup status -c ./config/production.config.ts
bunqueue backup restore <key> --force                  # stop the server first!
```

:::caution[Stop the broker before restoring]
`bunqueue backup restore <key> --force` overwrites the local database file. Always stop the running server first so open SQLite file handles do not race the swap, and avoid running `bunqueue backup now` while the server's scheduler is actively uploading.
:::

## How snapshot and restore work

1. **Consistent snapshot:** Flushes pending write buffers (failing the cycle if storage backoff leaves writes pending) and runs SQLite `VACUUM INTO` so committed WAL frames are included without locking live readers.
2. **Integrity & compression:** Verifies `PRAGMA integrity_check`, compresses with gzip, and computes a SHA-256 checksum over the uncompressed bytes.
3. **Atomic publication:** Uploads `<key>.meta.json` followed by `<key>.db` with exponential retry (30 s timeout per attempt), then prunes snapshots beyond `retention`.
4. **Guarded restore:** Downloads to a temporary file, validates metadata, compressed size, uncompressed size, SHA-256, `SQLite format 3` header, and `PRAGMA integrity_check`, then quarantines stale `-wal`/`-shm`/`-journal` sidecars before atomically renaming into place. Any pre-swap failure leaves the existing database untouched.

## Monitoring backup freshness

Alert on backup age and failures in Prometheus (`time() - bunqueue_backup_last_success_timestamp_seconds`):

```text
bunqueue_backup_scheduler_running
bunqueue_backup_consecutive_failures
bunqueue_backup_last_success_timestamp_seconds
bunqueue_backup_last_size_bytes
```

See [Monitoring: Backup metrics](/guide/monitoring/#backup-metrics) for all 14 backup series and bundled Alertmanager rules.
