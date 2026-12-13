import { once } from 'node:events';
import { createServer } from 'node:net';
import { CoverageTracker, ensure, type CoverageMode } from '../../../test/core-e2e/support/tracker';
import type { BrokerProcessManager, EphemeralCerts } from '../broker-process';
import { verifyAuthResilience, verifyBrokerRestart } from './resilience-scenarios';
import { verifyBoundaryGuards, verifyLeaseFencing } from './resilience-guards';
import type { SdkClientModule } from './types';

function tag(prefix: string): string {
  return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 7)}`;
}

async function expectConnectOrPingFailure(
  conn: InstanceType<SdkClientModule['Connection']>,
  label: string
): Promise<void> {
  try {
    await conn.connect();
    await conn.call({ cmd: 'Ping' }, 2_000);
  } catch {
    return;
  }
  throw new Error(`Expected TLS/mTLS failure for ${label}`);
}

async function canBindIpv6Loopback(): Promise<boolean> {
  const probe = createServer();
  try {
    probe.listen(0, '::1');
    await once(probe, 'listening');
    await new Promise<void>((res) => probe.close(() => res()));
    return true;
  } catch {
    probe.close();
    return false;
  }
}

async function verifyServerTlsAndIpv6(
  client: SdkClientModule,
  brokers: BrokerProcessManager,
  certs: EphemeralCerts,
  tracker: CoverageTracker
): Promise<void> {
  const tlsBroker = await brokers.startBroker({
    tlsCertFile: certs.serverCertPath,
    tlsKeyFile: certs.serverKeyPath,
  });
  let trustedConn: InstanceType<SdkClientModule['Connection']> | null = null;
  let untrustedConn: InstanceType<SdkClientModule['Connection']> | null = null;
  let trustedQueue: InstanceType<SdkClientModule['Queue']> | null = null;
  let untrustedQueue: InstanceType<SdkClientModule['Queue']> | null = null;

  try {
    const trustedTls = { ca: certs.caPem, servername: 'localhost' };
    const untrustedTls = { ca: certs.untrustedCaPem, servername: 'localhost' };
    trustedConn = new client.Connection({
      host: tlsBroker.host,
      port: tlsBroker.port,
      tls: trustedTls,
    });
    untrustedConn = new client.Connection({
      host: tlsBroker.host,
      port: tlsBroker.port,
      tls: untrustedTls,
      connectTimeoutMs: 3_000,
    });
    trustedQueue = new client.Queue<{ tls: boolean }>(`tls-ok-${tag('q')}`, {
      connection: { host: tlsBroker.host, port: tlsBroker.port, tls: trustedTls, poolSize: 1 },
    });
    untrustedQueue = new client.Queue<{ tls: boolean }>(`tls-bad-${tag('q')}`, {
      connection: {
        host: tlsBroker.host,
        port: tlsBroker.port,
        tls: untrustedTls,
        poolSize: 1,
        connectTimeout: 3_000,
        commandTimeout: 3_000,
        maxReconnectAttempts: 0,
      },
    });

    await tracker.invoke('Connection', 'connect', () => trustedConn!.connect());
    ensure(await trustedConn.ping(), 'Trusted CA TLS Connection.ping failed');

    const job = await tracker.invoke('Queue', 'add', () =>
      trustedQueue!.add('tls-job', { tls: true })
    );
    ensure((await trustedQueue.getJob(job.id))?.id === job.id, 'Trusted CA TLS Queue failed');

    await expectConnectOrPingFailure(untrustedConn, 'Connection untrusted CA');

    let queueRejected = false;
    try {
      await untrustedQueue.add('reject-me', { tls: false });
    } catch {
      queueRejected = true;
    }
    ensure(queueRejected, 'Queue with untrusted CA must reject TLS handshake');
  } finally {
    trustedConn?.close();
    untrustedConn?.close();
    trustedQueue?.close();
    untrustedQueue?.close();
    await tlsBroker.stop();
  }

  if (await canBindIpv6Loopback()) {
    const ipv6Broker = await brokers.startBroker({ host: '::1' });
    let v6Conn: InstanceType<SdkClientModule['Connection']> | null = null;
    let v6Queue: InstanceType<SdkClientModule['Queue']> | null = null;
    try {
      v6Conn = new client.Connection({ host: '[::1]', port: ipv6Broker.port });
      v6Queue = new client.Queue<{ v6: boolean }>(`ipv6-${tag('q')}`, {
        connection: { host: '[::1]', port: ipv6Broker.port, poolSize: 1 },
      });
      ensure(await v6Conn.ping(), 'IPv6 [::1] Connection.ping failed');
      const v6Job = await v6Queue.add('v6-job', { v6: true });
      ensure((await v6Queue.getJob(v6Job.id))?.id === v6Job.id, 'IPv6 [::1] Queue failed');
    } finally {
      v6Conn?.close();
      v6Queue?.close();
      await ipv6Broker.stop();
    }
  }
}

async function verifyMtls(
  client: SdkClientModule,
  brokers: BrokerProcessManager,
  certs: EphemeralCerts,
  tracker: CoverageTracker
): Promise<void> {
  const broker = await brokers.startBroker();
  let proxy: Awaited<ReturnType<BrokerProcessManager['startMtlsProxy']>> | null = null;
  let missingClientCert: InstanceType<SdkClientModule['Connection']> | null = null;
  let badClientCert: InstanceType<SdkClientModule['Connection']> | null = null;
  let admin: InstanceType<SdkClientModule['BrokerAdmin']> | null = null;
  let queue: InstanceType<SdkClientModule['Queue']> | null = null;

  try {
    proxy = await brokers.startMtlsProxy(broker.port, certs);
    missingClientCert = new client.Connection({
      host: '127.0.0.1',
      port: proxy.port,
      tls: { ca: certs.caPem, servername: 'localhost' },
      connectTimeoutMs: 3_000,
    });
    badClientCert = new client.Connection({
      host: '127.0.0.1',
      port: proxy.port,
      tls: {
        ca: certs.caPem,
        cert: certs.untrustedClientCertPem,
        key: certs.untrustedClientKeyPem,
        servername: 'localhost',
      },
      connectTimeoutMs: 3_000,
    });
    const validMtls = {
      ca: certs.caPem,
      cert: certs.clientCertPem,
      key: certs.clientKeyPem,
      servername: 'localhost',
    };
    admin = new client.BrokerAdmin({
      connection: { host: '127.0.0.1', port: proxy.port, tls: validMtls },
    });
    queue = new client.Queue<{ mtls: boolean }>(`mtls-${tag('q')}`, {
      connection: { host: '127.0.0.1', port: proxy.port, tls: validMtls, poolSize: 1 },
    });

    await expectConnectOrPingFailure(missingClientCert, 'mTLS missing client cert');
    await expectConnectOrPingFailure(badClientCert, 'mTLS untrusted client cert');

    const pong = await tracker.invoke('BrokerAdmin', 'ping', () => admin!.ping());
    ensure(pong === true, 'Valid mTLS BrokerAdmin.ping failed');

    const job = await tracker.invoke('Queue', 'add', () => queue!.add('mtls-job', { mtls: true }));
    ensure((await queue.getJob(job.id))?.id === job.id, 'Valid mTLS Queue.add/getJob failed');
  } finally {
    missingClientCert?.close();
    badClientCert?.close();
    admin?.close();
    queue?.close();
    try {
      await proxy?.close();
    } finally {
      await broker.stop();
    }
  }
}

export async function runResilienceChaosContract(
  client: SdkClientModule,
  brokers: BrokerProcessManager,
  mode: CoverageMode
): Promise<CoverageTracker> {
  const tracker = new CoverageTracker(mode, 'resilience-chaos-contract');
  const certs = await brokers.generateCerts();
  try {
    await verifyServerTlsAndIpv6(client, brokers, certs, tracker);
    await verifyMtls(client, brokers, certs, tracker);
    await verifyAuthResilience(client, brokers, tracker);
    await verifyBrokerRestart(client, brokers, tracker);
    await verifyLeaseFencing(client, brokers, tracker);
    await verifyBoundaryGuards(client, brokers, tracker);
  } finally {
    certs.cleanup();
  }
  return tracker;
}
