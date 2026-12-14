import { expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { runCliRaw } from './cli-invariants/runtimeHarness';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

for (const [family, subcommand, protocolCommand, verb] of [
  ['dlq', 'retry', 'RetryDlq', 'Retried'],
  ['queue', 'drain', 'Drain', 'Drained'],
] as const) {
  test(`CLI: ${family} family markers preserve legacy batch result labels`, async () => {
    const queue = `marker-legacy-${process.pid}-${family}`;
    const qm = new QueueManager();
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    let seededId: string;
    if (family === 'dlq') {
      const pushed = await qm.push(queue, { data: { legacy: true }, maxAttempts: 1 });
      await qm.pull(queue);
      await qm.fail(pushed.id, 'dlq-seed');
      seededId = String(pushed.id);
    } else {
      const pushed = await qm.push(queue, { data: { legacy: true } });
      seededId = String(pushed.id);
    }

    // Forward the real CLI command verbatim to the REAL createTcpServer + QueueManager,
    // and adapt only the wire reply envelope on the proxy boundary to the legacy `{ ok: true, ids }`
    // shape so the CLI output formatter's legacy-label branch is exercised end-to-end.
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onResponse: (payload) =>
        payload.ok === true
          ? {
              reply: {
                ok: true,
                ids: [seededId],
                ...(payload.reqId ? { reqId: payload.reqId } : {}),
              },
            }
          : 'forward',
    });

    try {
      const result = await runCliRaw([
        '--host',
        '127.0.0.1',
        '--port',
        String(proxy.port),
        family,
        '--',
        subcommand,
        queue,
      ]);
      expect(result.exitCode).toBe(0);
      expect(result.stderr).toBe('');
      expect(proxy.commands.map((c) => c.payload)).toEqual([{ cmd: protocolCommand, queue }]);
      expect(result.stdout).toContain(`${verb} 1 jobs: ${seededId}`);
      if (family === 'dlq') {
        expect(qm.getDlqStats(queue).total).toBe(0);
      } else {
        expect(qm.count(queue)).toBe(0);
      }
    } finally {
      proxy.stop();
      server.stop();
      qm.shutdown();
    }
  });
}
