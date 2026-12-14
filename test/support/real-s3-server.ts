/**
 * Local real HTTP S3 server for testing Bun.S3Client over real HTTP/XML.
 * Replaces in-memory S3Client stubs so every backup/restore/list/delete test
 * exercises Bun.S3Client's real signing, HTTP transport, XML parsing, and errors.
 */
import { S3Client } from 'bun';
import type { S3BackupConfig } from '../../src/infrastructure/backup/s3BackupConfig';

export interface StoredS3Object {
  data: Uint8Array;
  contentType: string;
  lastModified: Date;
  etag: string;
}

export interface RecordedS3Request {
  method: string;
  key: string;
  listType: boolean;
  url: string;
}

export type S3RequestInterceptor = (
  ctx: RecordedS3Request & { req: Request }
) => Response | null | undefined | Promise<Response | null | undefined>;

export interface LocalS3Server {
  readonly endpoint: string;
  readonly bucket: string;
  readonly objects: Map<string, StoredS3Object>;
  readonly requests: RecordedS3Request[];
  createClient(overrides?: Partial<S3BackupConfig> & { retry?: number }): S3Client;
  createConfig(databasePath: string, overrides?: Partial<S3BackupConfig>): S3BackupConfig;
  putObject(
    key: string,
    data: Uint8Array | string,
    lastModified?: Date,
    contentType?: string
  ): void;
  setInterceptor(fn: S3RequestInterceptor | null): void;
  setMaxListPageSize(size: number | null): void;
  stop(): Promise<void>;
}

function escapeXml(value: string): string {
  return value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&apos;');
}

function makeEtag(data: Uint8Array): string {
  const hasher = new Bun.CryptoHasher('md5');
  hasher.update(data);
  return `"${hasher.digest('hex')}"`;
}

export function startLocalS3Server(bucket = 'test-backups'): LocalS3Server {
  const objects = new Map<string, StoredS3Object>();
  const requests: RecordedS3Request[] = [];
  let interceptor: S3RequestInterceptor | null = null;
  let maxListPageSize: number | null = null;

  const extractKey = (pathname: string): string => {
    const trimmed = pathname.replace(/^\/+/, '');
    const bucketPrefix = `${bucket}/`;
    const raw = trimmed.startsWith(bucketPrefix)
      ? trimmed.slice(bucketPrefix.length)
      : trimmed === bucket
        ? ''
        : trimmed;
    try {
      return decodeURIComponent(raw);
    } catch {
      return raw;
    }
  };

  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    async fetch(req: Request): Promise<Response> {
      const url = new URL(req.url);
      const listType = req.method === 'GET' && url.searchParams.get('list-type') === '2';
      const key = listType ? '' : extractKey(url.pathname);
      const record: RecordedS3Request = { method: req.method, key, listType, url: req.url };
      requests.push(record);

      if (interceptor) {
        const overridden = await interceptor({ ...record, req });
        if (overridden) return overridden;
      }

      if (listType) {
        const prefix = url.searchParams.get('prefix') ?? '';
        const reqMax = Number.parseInt(url.searchParams.get('max-keys') ?? '1000', 10);
        const pageSize = Math.max(
          1,
          maxListPageSize ? Math.min(reqMax || 1000, maxListPageSize) : reqMax || 1000
        );
        const token = url.searchParams.get('continuation-token');
        const parsedStart = token ? Number.parseInt(token, 10) : 0;
        const start = Number.isFinite(parsedStart) && parsedStart >= 0 ? parsedStart : 0;

        const matching = [...objects.entries()]
          .filter(([k]) => k.startsWith(prefix))
          .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));

        const slice = matching.slice(start, start + pageSize);
        const isTruncated = start + slice.length < matching.length;
        const nextToken = isTruncated ? String(start + slice.length) : null;

        const itemsXml = slice
          .map(
            ([k, obj]) =>
              `<Contents>` +
              `<Key>${escapeXml(k)}</Key>` +
              `<LastModified>${obj.lastModified.toISOString()}</LastModified>` +
              `<ETag>${escapeXml(obj.etag)}</ETag>` +
              `<Size>${obj.data.byteLength}</Size>` +
              `</Contents>`
          )
          .join('');

        const xml =
          `<?xml version="1.0" encoding="UTF-8"?>` +
          `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
          `<Name>${escapeXml(bucket)}</Name>` +
          `<Prefix>${escapeXml(prefix)}</Prefix>` +
          `<KeyCount>${slice.length}</KeyCount>` +
          `<MaxKeys>${pageSize}</MaxKeys>` +
          `<IsTruncated>${isTruncated}</IsTruncated>` +
          (nextToken
            ? `<NextContinuationToken>${escapeXml(nextToken)}</NextContinuationToken>`
            : '') +
          itemsXml +
          `</ListBucketResult>`;

        return new Response(xml, { status: 200, headers: { 'Content-Type': 'application/xml' } });
      }

      if (req.method === 'PUT') {
        const bytes = new Uint8Array(await req.arrayBuffer());
        const contentType = req.headers.get('content-type') ?? 'application/octet-stream';
        const etag = makeEtag(bytes);
        objects.set(key, { data: bytes, contentType, lastModified: new Date(), etag });
        return new Response(null, { status: 200, headers: { ETag: etag } });
      }

      if (req.method === 'GET') {
        const obj = objects.get(key);
        if (!obj) {
          return new Response(
            `<Error><Code>NoSuchKey</Code><Message>The specified key does not exist: ${escapeXml(key)}</Message></Error>`,
            { status: 404, headers: { 'Content-Type': 'application/xml' } }
          );
        }
        return new Response(Buffer.from(obj.data), {
          status: 200,
          headers: {
            'Content-Type': obj.contentType,
            'Content-Length': String(obj.data.byteLength),
            ETag: obj.etag,
            'Last-Modified': obj.lastModified.toUTCString(),
          },
        });
      }

      if (req.method === 'HEAD') {
        const obj = objects.get(key);
        if (!obj) return new Response(null, { status: 404 });
        return new Response(null, {
          status: 200,
          headers: {
            'Content-Type': obj.contentType,
            'Content-Length': String(obj.data.byteLength),
            ETag: obj.etag,
            'Last-Modified': obj.lastModified.toUTCString(),
          },
        });
      }

      if (req.method === 'DELETE') {
        objects.delete(key);
        return new Response(null, { status: 204 });
      }

      return new Response('Method Not Allowed', { status: 405 });
    },
  });

  const endpoint = server.url.origin;

  const createConfig = (
    databasePath: string,
    overrides: Partial<S3BackupConfig> = {}
  ): S3BackupConfig => ({
    enabled: true,
    accessKeyId: 'test-access-key',
    secretAccessKey: 'test-secret-key',
    bucket,
    region: 'us-east-1',
    endpoint,
    intervalMs: 60_000,
    retention: 7,
    prefix: 'backups/',
    databasePath,
    timeoutMs: 5_000,
    ...overrides,
  });

  const createClient = (overrides: Partial<S3BackupConfig> & { retry?: number } = {}): S3Client =>
    new S3Client({
      accessKeyId: overrides.accessKeyId ?? 'test-access-key',
      secretAccessKey: overrides.secretAccessKey ?? 'test-secret-key',
      bucket: overrides.bucket ?? bucket,
      region: overrides.region ?? 'us-east-1',
      endpoint: overrides.endpoint ?? endpoint,
      retry: overrides.retry ?? 0,
    });

  const putObject = (
    key: string,
    data: Uint8Array | string,
    lastModified = new Date(),
    contentType = 'application/octet-stream'
  ): void => {
    const bytes = typeof data === 'string' ? new TextEncoder().encode(data) : new Uint8Array(data);
    objects.set(key, { data: bytes, contentType, lastModified, etag: makeEtag(bytes) });
  };

  return {
    endpoint,
    bucket,
    objects,
    requests,
    createClient,
    createConfig,
    putObject,
    setInterceptor(fn) {
      interceptor = fn;
    },
    setMaxListPageSize(size) {
      maxListPageSize = size;
    },
    async stop() {
      await server.stop(true);
    },
  };
}
