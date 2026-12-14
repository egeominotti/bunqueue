import { afterEach, expect, test } from 'bun:test';
import { cleanupOldBackups, listBackups } from '../src/infrastructure/backup/s3BackupOperations';
import { startLocalS3Server, type LocalS3Server } from './support/real-s3-server';

const older = 'backups/bunqueue-2026-10-15T10-00-00-100-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.db';
const newer = 'backups/bunqueue-2026-10-15T10-00-00-900-bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb.db';

const activeServers: LocalS3Server[] = [];

afterEach(async () => {
  await Promise.all(activeServers.splice(0).map((server) => server.stop()));
});

function makeS3Server(): LocalS3Server {
  const server = startLocalS3Server();
  activeServers.push(server);
  return server;
}

function listXml(
  bucket: string,
  prefix: string,
  items: Array<{ key: string; lastModified: string; size: number }>
): Response {
  const contents = items
    .map(
      (item) =>
        `<Contents>` +
        `<Key>${item.key}</Key>` +
        `<LastModified>${item.lastModified}</LastModified>` +
        `<ETag>"deadbeef"</ETag>` +
        `<Size>${item.size}</Size>` +
        `</Contents>`
    )
    .join('');
  const xml =
    `<?xml version="1.0" encoding="UTF-8"?>` +
    `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
    `<Name>${bucket}</Name>` +
    `<Prefix>${prefix}</Prefix>` +
    `<KeyCount>${items.length}</KeyCount>` +
    `<MaxKeys>100</MaxKeys>` +
    `<IsTruncated>false</IsTruncated>` +
    contents +
    `</ListBucketResult>`;
  return new Response(xml, { status: 200, headers: { 'Content-Type': 'application/xml' } });
}

for (const keys of [
  [older, newer],
  [newer, older],
]) {
  test(`retention preserves the newest timestamped backup with tied S3 dates (${keys[0] === older ? 'ascending' : 'descending'})`, async () => {
    const s3Server = makeS3Server();
    const tiedIso = '2026-10-15T10:00:00.000Z';
    const tiedDate = new Date(tiedIso);
    for (const key of keys) {
      s3Server.putObject(key, new Uint8Array(100), tiedDate);
      s3Server.putObject(`${key}.meta.json`, '{}', tiedDate, 'application/json');
    }

    if (keys[0] === newer) {
      s3Server.setInterceptor((ctx) => {
        if (!ctx.listType) return null;
        const present = keys
          .filter((key) => s3Server.objects.has(key))
          .map((key) => ({ key, lastModified: tiedIso, size: 100 }));
        return listXml(s3Server.bucket, 'backups/', present);
      });
    }

    const cfg = s3Server.createConfig('/tmp/unused-s3-retention.db', { retention: 1 });
    const client = s3Server.createClient();
    const listed = await listBackups(cfg, client);
    await cleanupOldBackups(cfg, client);
    expect([...s3Server.objects.keys()].sort()).toEqual([newer, `${newer}.meta.json`].sort());
    expect(listed.map(({ key }) => key)).toEqual([newer, older]);
  });
}

test('retention keeps LastModified as its primary order for legacy backup names', async () => {
  const s3Server = makeS3Server();
  s3Server.putObject('backups/z-older.db', new Uint8Array(100), new Date('2026-10-14T10:00:00Z'));
  s3Server.putObject('backups/a-newer.db', new Uint8Array(100), new Date('2026-10-15T10:00:00Z'));

  const cfg = s3Server.createConfig('/tmp/unused-s3-retention.db', { retention: 1 });
  const client = s3Server.createClient();
  await cleanupOldBackups(cfg, client);
  expect([...s3Server.objects.keys()]).toEqual(['backups/a-newer.db']);
});
