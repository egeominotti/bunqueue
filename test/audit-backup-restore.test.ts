/**
 * AUDIT — CLAIM M3: Non-atomic restore clobbers the live database.
 *
 * src/infrastructure/backup/s3BackupOperations.ts (restoreBackup):
 *
 * CORRECT/SAFE behavior asserted here: when the downloaded backup fails
 * validation, the EXISTING live database file is left UNCHANGED (restore writes
 * to a temp file and only swaps on success).
 *
 * If the original DB content survives a failed restore -> M3 REFUTED (GREEN).
 * If the original DB is overwritten/corrupted -> M3 CONFIRMED (RED).
 *
 * TEST ONLY — does not modify src/.
 */

import { describe, test, expect, afterEach } from 'bun:test';
import { Database } from 'bun:sqlite';
import { unlink } from 'fs/promises';
import type { BackupMetadata } from '../src/infrastructure/backup/s3BackupConfig';
import { DEFAULTS } from '../src/infrastructure/backup/s3BackupConfig';
import { gzipAsync, sha256 } from '../src/infrastructure/backup/s3BackupIo';
import { restoreBackup } from '../src/infrastructure/backup/s3BackupOperations';
import { startLocalS3Server, type LocalS3Server } from './support/real-s3-server';

const TMP = Bun.env.TMPDIR ?? '/tmp';
let tempFiles: string[] = [];
const activeServers: LocalS3Server[] = [];

function tmpPath(name: string): string {
  const p = `${TMP}/bunqueue-m3-${name}-${Date.now()}-${Math.random().toString(36).slice(2)}.db`;
  tempFiles.push(p);
  return p;
}

/**
 * Build a payload that:
 *  - begins with a valid "SQLite format 3\0" header (passes the header guard)
 *  - is structurally CORRUPT (fails PRAGMA integrity_check)
 * Built from a real SQLite file with mangled page contents so the SQLite header
 * stays intact but the b-tree pages are garbage.
 */
async function buildCorruptButHeaderValidPayload(): Promise<Uint8Array> {
  const seed = tmpPath('seed');
  const db = new Database(seed);
  db.exec('PRAGMA journal_mode=DELETE'); // single-file, no WAL sidecar
  db.run('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)');
  for (let i = 0; i < 50; i++) db.run('INSERT INTO t VALUES (?, ?)', [i, `row-${i}`]);
  db.close();

  const bytes = new Uint8Array(await Bun.file(seed).arrayBuffer());
  // Header is the first 100 bytes of a SQLite file. Leave the magic string +
  // header intact, but corrupt the b-tree page data so integrity_check fails.
  // Overwrite a swath well past the header with garbage.
  for (let i = 200; i < bytes.length; i++) {
    bytes[i] = (bytes[i] + 0x5a + i) & 0xff;
  }
  return bytes;
}

describe('AUDIT M3: restore must be atomic (live DB unchanged on failed restore)', () => {
  afterEach(async () => {
    await Promise.all(activeServers.splice(0).map((server) => server.stop()));
    for (const f of tempFiles) {
      for (const suffix of ['', '-wal', '-shm']) {
        try {
          await unlink(`${f}${suffix}`);
        } catch {
          /* ok */
        }
      }
    }
    tempFiles = [];
  });

  test('failed restore (integrity check) leaves existing live database UNCHANGED', async () => {
    const s3Server = startLocalS3Server();
    activeServers.push(s3Server);
    const client = s3Server.createClient();

    // 1) Create a VALID live database with known content.
    const dbPath = tmpPath('live');
    const live = new Database(dbPath);
    live.run('CREATE TABLE original (id INTEGER PRIMARY KEY, data TEXT)');
    live.run("INSERT INTO original VALUES (1, 'must-survive')");
    live.close();

    const beforeBytes = new Uint8Array(await Bun.file(dbPath).arrayBuffer());
    const beforeChecksum = sha256(beforeBytes);

    // 2) Stage a backup in S3 that passes BOTH pre-write guards
    //    (checksum matches the payload + valid SQLite header) but is
    //    structurally corrupt, so PRAGMA integrity_check fails.
    const corruptPayload = await buildCorruptButHeaderValidPayload();

    // sanity: header guard would pass
    const header = new TextDecoder().decode(corruptPayload.slice(0, 16));
    expect(header.startsWith('SQLite format 3')).toBe(true);

    const key = `${DEFAULTS.prefix}bunqueue-corrupt.db`;
    const compressedPayload = await gzipAsync(corruptPayload);
    await client.file(key).write(compressedPayload);

    // metadata checksum MATCHES the payload -> checksum guard passes
    const meta: BackupMetadata = {
      timestamp: new Date().toISOString(),
      version: 'test',
      size: corruptPayload.byteLength,
      compressedSize: compressedPayload.byteLength,
      checksum: sha256(corruptPayload),
      compressed: true,
    };
    await client.file(`${key}.meta.json`).write(JSON.stringify(meta));

    // 3) Attempt restore onto the live DB path.
    const result = await restoreBackup(key, s3Server.createConfig(dbPath), client);

    // Restore must NOT succeed (payload is corrupt).
    expect(result.success).toBe(false);
    expect(result.error).toContain('integrity check failed');

    // 4) THE CORE ASSERTION: the original live DB file must be intact.
    const stillExists = await Bun.file(dbPath).exists();
    expect(stillExists).toBe(true); // original must not be deleted

    const afterBytes = new Uint8Array(await Bun.file(dbPath).arrayBuffer());
    const afterChecksum = sha256(afterBytes);

    // Original bytes must be byte-for-byte identical.
    expect(afterChecksum).toBe(beforeChecksum);

    // And it must still be a readable DB with the original row.
    const reopened = new Database(dbPath);
    const row = reopened.query('SELECT data FROM original WHERE id = 1').get() as {
      data: string;
    } | null;
    reopened.close();
    expect(row?.data).toBe('must-survive');
  });
});
