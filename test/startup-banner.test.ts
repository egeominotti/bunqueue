import { describe, expect, test } from 'bun:test';
import { basename } from 'node:path';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { resolveServerConfig } from '../src/config';
import { POSTGRES_SCHEMA_VERSION } from '../src/infrastructure/persistence/postgres/schema';
import type { S3BackupConfig } from '../src/infrastructure/backup';
import {
  formatBrokerId,
  formatInterval,
  redactUrlForBanner,
  renderBanner,
  renderBrandHeader,
  stdoutTruecolorEnabled,
} from '../src/infrastructure/server/banner';
import { renderHelp } from '../src/cli/help';
import { SHARD_COUNT } from '../src/shared/hash';

const ANSI_SGR_GLOBAL = /\x1b\[[0-9;]*m/g;
const ANSI_TRUECOLOR = /\x1b\[38;2;\d+;\d+;\d+m/;

function baseConfig(env: Record<string, string> = {}) {
  return resolveServerConfig(null, env);
}

describe('startup banner renderer', () => {
  test('preserves all required positioning, listener, endpoint, runtime, and quick-tool lines in plain mode', () => {
    const out = renderBanner(
      {
        config: baseConfig(),
        pid: 4242,
        cores: 16,
        bunVersion: '1.4.5',
      },
      false
    );

    expect(out.includes('\x1b')).toBe(false);
    expect(out).toContain('One queue. Any language.');
    expect(out).toContain('AI agents');
    expect(out).not.toContain('job queue for Bun');
    expect(out).not.toContain('READY');
    expect(out).toContain('TCP · HTTP');
    expect(out).toContain('0.0.0.0:6789');
    expect(out).toContain('http://0.0.0.0:6790');
    expect(out).toMatch(/○ Unix socket\s+disabled/);
    expect(out).toContain('/health · /ready · /live');
    expect(out).toContain('/prometheus · /events · /ws');
    expect(out).toContain('/jobs/:id/stream');
    expect(out).toMatch(/• Storage\s+in-memory · ephemeral/);
    expect(out).toMatch(/○ S3 Backup\s+disabled/);
    expect(out).toMatch(/○ TLS\s+disabled/);
    expect(out).toMatch(/○ Auth\s+disabled/);
    expect(out).toMatch(/○ Cloud\s+disabled/);
    expect(out).toMatch(new RegExp(`• Shards\\s+${SHARD_COUNT} · 16 logical CPUs`));
    expect(out).toContain('pid 4242');
    expect(out).toContain('Bun 1.4.5');
    expect(out).toContain('bunqueue top');
    expect(out).toContain('bunqueue doctor --deep');
    expect(out).toContain('bunx bunqueue-dashboard');
    expect(out).toContain('bunqueue-mcp');
    expect(/logical CPUs[\s\S]*?─{20}/.test(out)).toBe(true);
  });

  test('renders SQLite storage, valid S3 backup schedule, TLS cert basename with SIGHUP, and redacted auth count', () => {
    const config = baseConfig({
      DATA_PATH: '/var/lib/bunqueue/queue.db',
      TCP_PORT: '7789',
      HTTP_PORT: '7790',
      TLS_CERT_FILE: '/etc/ssl/private/prod-cert.pem',
      TLS_KEY_FILE: '/etc/ssl/private/prod-key.pem',
      AUTH_TOKENS: 'super-secret-token-1,super-secret-token-2',
      METRICS_AUTH: 'true',
      S3_BACKUP_ENABLED: 'true',
    });
    const backupConfig: S3BackupConfig = {
      enabled: true,
      accessKeyId: 'AKIA_SECRET_KEY',
      secretAccessKey: 'TOP_SECRET_S3_VALUE',
      bucket: 'prod-bq-backups',
      intervalMs: 6 * 60 * 60 * 1000,
      retention: 14,
      prefix: 'backups/',
      databasePath: '/var/lib/bunqueue/queue.db',
    };

    const out = renderBanner(
      {
        config,
        backupConfig,
        cloudUrl: 'https://user:secretpass@cloud.bunqueue.dev/ingest?apiKey=xyz',
        pid: 100,
        cores: 8,
        bunVersion: '1.4.5',
      },
      false
    );

    expect(out).toContain('https://0.0.0.0:7790');
    expect(out).toContain('SQLite · /var/lib/bunqueue/queue.db');
    expect(out).toContain('WAL durable');
    expect(out).toContain('● S3 Backup');
    expect(out).toContain('s3://prod-bq-backups');
    expect(out).toContain('every 6h');
    expect(out).toContain('keep 14');
    expect(out).toContain('● TLS');
    expect(out).toContain(`${basename('/etc/ssl/private/prod-cert.pem')} · SIGHUP reload`);
    expect(out).toContain('2 tokens · metrics protected');
    expect(out).toContain('https://cloud.bunqueue.dev/ingest');
    expect(out).toContain('bunqueue top -p 7789 --tls -t <token>');
    // 7790 === 7789 + 1 (doctor default httpPort = port + 1), auth flag included
    expect(out).toContain('bunqueue doctor --deep --port 7789 --tls -t <token>');

    // Never leak credentials, tokens, or query secrets
    expect(out).not.toContain('super-secret-token-1');
    expect(out).not.toContain('super-secret-token-2');
    expect(out).not.toContain('AKIA_SECRET_KEY');
    expect(out).not.toContain('TOP_SECRET_S3_VALUE');
    expect(out).not.toContain('secretpass');
    expect(out).not.toContain('apiKey=xyz');
    expect(out).not.toContain('prod-key.pem');
  });

  test('builds accurate doctor commands when TCP port changes with default HTTP port or Unix TCP socket + non-local HTTP host', () => {
    const customTcpOnly = baseConfig({ TCP_PORT: '7000' });
    const out1 = renderBanner({ config: customTcpOnly, pid: 1, cores: 4 }, false);
    expect(out1).toContain('bunqueue doctor --deep --port 7000 --http-port 6790');

    const unixTcpWithRemoteHttp = baseConfig({
      HOST: '10.0.0.5',
      TCP_SOCKET_PATH: '/tmp/bq-tcp.sock',
      HTTP_PORT: '8080',
    });
    const out2 = renderBanner({ config: unixTcpWithRemoteHttp, pid: 1, cores: 4 }, false);
    expect(out2).toContain('bunqueue doctor --deep --host 10.0.0.5 --http-port 8080');
  });

  test('surfaces amber warnings for misconfigured S3 backup (stripping got values) and locked /prometheus without auth tokens', () => {
    const config = baseConfig({
      DATA_PATH: '/tmp/bq.db',
      S3_BACKUP_ENABLED: 'true',
      METRICS_AUTH: 'true',
    });
    const backupConfig: S3BackupConfig = {
      enabled: true,
      accessKeyId: '',
      secretAccessKey: '',
      bucket: '',
      intervalMs: 3600_000,
      retention: 7,
      prefix: 'backups/',
      databasePath: '/tmp/bq.db',
      configErrors: ['backup.secretAccessKey must be a string (got 999888777)'],
    };

    const out = renderBanner({ config, backupConfig, pid: 1, cores: 4 }, false);
    expect(out).toContain('▲ S3 Backup');
    expect(out).toContain('misconfigured');
    expect(out).toContain('backup.secretAccessKey must be a string');
    expect(out).not.toContain('999888777');
    expect(out).toContain('▲ Auth');
    expect(out).toContain('/prometheus locked (503)');
  });

  test('renders PostgreSQL redacted URL, schema version, broker ID, and PostgresQueueManager.getBrokerId()', () => {
    const config = baseConfig({
      BUNQUEUE_POSTGRES_URL:
        'postgres://bq_admin:s3cr3tP@ss@pg-ha.internal:5432/bunqueue_prod?sslmode=require',
      BUNQUEUE_POSTGRES_NAMESPACE: 'gpu-fleet',
    });

    const brokerId = PostgresQueueManager.prototype.getBrokerId.call({
      postgresStore: { config: { brokerId: 'broker-eu-west-1' } },
    });
    expect(brokerId).toBe('broker-eu-west-1');

    const out = renderBanner({ config, postgresBrokerId: brokerId, pid: 7, cores: 12 }, false);
    expect(out).toContain('PostgreSQL · namespace gpu-fleet');
    expect(out).toContain('pg-ha.internal:5432/bunqueue_prod');
    expect(out).toContain(`schema v${POSTGRES_SCHEMA_VERSION}`);
    expect(out).toContain('broker broker-eu-west-1');
    expect(out).not.toContain('bq_admin');
    expect(out).not.toContain('s3cr3tP@ss');
    expect(out).not.toContain('sslmode=require');
  });

  test('brackets bare IPv6 hosts in TCP and HTTP listener endpoints', () => {
    const anyV6 = renderBanner({ config: baseConfig({ HOST: '::' }), pid: 1, cores: 4 }, false);
    expect(anyV6).toContain('[::]:6789');
    expect(anyV6).toContain('http://[::]:6790');

    const loopbackV6 = renderBanner(
      {
        config: baseConfig({ HOST: '::1', TLS_CERT_FILE: '/cert.pem', TLS_KEY_FILE: '/key.pem' }),
        pid: 1,
        cores: 4,
      },
      false
    );
    expect(loopbackV6).toContain('[::1]:6789');
    expect(loopbackV6).toContain('https://[::1]:6790');
  });

  test('sanitizes ANSI and control characters from dynamic config values even in plain mode', () => {
    const config = baseConfig({
      HOST: '10.0.0.9\x1b[31m\x1b]2;evil\x07\r\n',
      DATA_PATH: '/tmp/bq-\x1b[32m.db\n',
      TLS_CERT_FILE: '/',
      TLS_KEY_FILE: '/k',
    });
    const out = renderBanner(
      {
        config,
        postgresBrokerId: '  \x1b[31mbroker\x07  ',
        pid: 1,
        cores: 4,
      },
      false
    );
    expect(out.includes('\x1b')).toBe(false);
    expect(out.includes('\x07')).toBe(false);
    expect(out.includes('\r')).toBe(false);
    expect(out).toContain('10.0.0.9:6789');
    expect(out).toContain('/ · SIGHUP reload');
  });

  test('renders Unix socket endpoints cleanly', () => {
    const config = baseConfig({
      TCP_SOCKET_PATH: '/tmp/bq-tcp.sock',
      HTTP_SOCKET_PATH: '/tmp/bq-http.sock',
    });
    const out = renderBanner({ config, pid: 1, cores: 4 }, false);
    expect(out).toContain('UNIX · SERVER');
    expect(out).toContain('/tmp/bq-tcp.sock (unix)');
    expect(out).toContain('/tmp/bq-http.sock (unix)');
    expect(out).toMatch(/● Unix socket\s+enabled \(TCP\+HTTP\)/);
  });

  test('emits strictly SGR-only ANSI in 16-color and truecolor modes and strips cleanly to plain text', () => {
    const config = baseConfig();
    const plain = renderBanner({ config, pid: 10, cores: 8, bunVersion: '1.4.5' }, false);
    const ansi16 = renderBanner(
      { config, pid: 10, cores: 8, bunVersion: '1.4.5', truecolor: false },
      true
    );
    const ansi24 = renderBanner(
      { config, pid: 10, cores: 8, bunVersion: '1.4.5', truecolor: true },
      true
    );

    expect(plain.includes('\x1b')).toBe(false);
    expect(ANSI_SGR_GLOBAL.test(ansi16)).toBe(true);
    expect(ANSI_TRUECOLOR.test(ansi16)).toBe(false);
    expect(ANSI_TRUECOLOR.test(ansi24)).toBe(true);
    // Strict SGR-only proof: removing ONLY SGR escapes yields exact plain text with 0 remaining ESC bytes
    expect(ansi16.replace(ANSI_SGR_GLOBAL, '')).toBe(plain);
    expect(ansi24.replace(ANSI_SGR_GLOBAL, '')).toBe(plain);
    expect(Bun.stripANSI(ansi16)).toBe(plain);
    expect(Bun.stripANSI(ansi24)).toBe(plain);
  });

  test('detects truecolor environments case-insensitively', () => {
    expect(stdoutTruecolorEnabled({ COLORTERM: 'truecolor' })).toBe(true);
    expect(stdoutTruecolorEnabled({ COLORTERM: '24BIT' })).toBe(true);
    expect(stdoutTruecolorEnabled({ TERM_PROGRAM: 'WezTerm' })).toBe(true);
    expect(stdoutTruecolorEnabled({ TERM_PROGRAM: 'alacritty' })).toBe(true);
    expect(stdoutTruecolorEnabled({ TERM: 'xterm-256color' })).toBe(false);
    expect(stdoutTruecolorEnabled({})).toBe(false);
  });

  test('redacts valid, malformed, authority-confused, and Unix-socket URLs safely', () => {
    expect(redactUrlForBanner('postgres://u:p@db.local:5432/app?ssl=1')).toBe('db.local:5432/app');
    expect(redactUrlForBanner('postgres:///bunqueue?host=/var/run/postgresql')).toBe(
      'unix:bunqueue'
    );
    expect(redactUrlForBanner('https://u:p@cloud.example.com/v1?k=secret#frag')).toBe(
      'https://cloud.example.com/v1'
    );
    expect(redactUrlForBanner('https://user:1234/secret@cloud.example.com/ingest')).toBe(
      'configured'
    );
    expect(redactUrlForBanner('not a valid url')).toBe('configured');
  });

  test('handles formatInterval and code-point-safe formatBrokerId edge cases', () => {
    expect(formatInterval(0)).toBe('custom');
    expect(formatInterval(-1000)).toBe('custom');
    expect(formatInterval(Number.NaN)).toBe('custom');
    expect(formatInterval(Number.POSITIVE_INFINITY)).toBe('custom');
    expect(formatInterval(15 * 60 * 1000)).toBe('15m');
    expect(formatInterval(45_000)).toBe('45s');
    expect(formatInterval(250)).toBe('250ms');

    expect(formatBrokerId('   ')).toBe('');
    const emojiId = `${'a'.repeat(28)}🚀bcde`;
    const truncated = formatBrokerId(emojiId);
    expect(truncated).toBe(`${'a'.repeat(28)}🚀...`);
    expect(truncated.includes('\ud83d') && !truncated.includes('🚀')).toBe(false);
  });

  test('renders custom non-local host quick-tools and long PG broker ID truncation', () => {
    const config = baseConfig({
      HOST: '10.0.0.5',
      DATA_PATH: '/var/lib/bunqueue/q.db',
      S3_BACKUP_ENABLED: 'true',
    });
    const backupConfig: S3BackupConfig = {
      enabled: true,
      accessKeyId: 'k',
      secretAccessKey: 's',
      bucket: 'b',
      intervalMs: 15 * 60 * 1000,
      retention: 3,
      prefix: 'p/',
      databasePath: '/var/lib/bunqueue/q.db',
    };
    const out = renderBanner({ config, backupConfig, pid: 2, cores: 4 }, false);
    expect(out).toContain('every 15m');
    expect(out).toContain('bunqueue top -H 10.0.0.5');
    expect(out).toContain('bunqueue doctor --deep --host 10.0.0.5');

    const pgOut = renderBanner(
      {
        config: baseConfig({ BUNQUEUE_POSTGRES_URL: 'postgres://pg:5432/bq' }),
        postgresBrokerId: 'broker-very-long-kubernetes-pod-identifier-123456',
        pid: 3,
        cores: 4,
      },
      false
    );
    expect(pgOut).toContain('broker broker-very-long-kubernetes-p...');
  });

  test('brand header and CLI help share the polyglot tagline and obey deterministic color modes', () => {
    const headerPlain = renderBrandHeader(false, {
      version: '2.9.26',
      status: 'TCP · HTTP',
    });
    expect(headerPlain.includes('\x1b')).toBe(false);
    expect(headerPlain).toContain('One queue. Any language.');

    const helpPlain = renderHelp(false);
    const help16 = renderHelp(true, false);
    const help24 = renderHelp(true, true);
    expect(helpPlain.includes('\x1b')).toBe(false);
    expect(ANSI_TRUECOLOR.test(help16)).toBe(false);
    expect(ANSI_TRUECOLOR.test(help24)).toBe(true);
    expect(help16.replace(ANSI_SGR_GLOBAL, '')).toBe(helpPlain);
    expect(help24.replace(ANSI_SGR_GLOBAL, '')).toBe(helpPlain);
    expect(helpPlain).toContain('One queue. Any language.');
  });
});
