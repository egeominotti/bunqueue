/**
 * Memory Leak Test: HTTP client tracking
 *
 * BUG: Every HTTP request creates a new clientId (uuid). When PULL registers
 * a job under clientId-A, and ACK arrives on a separate HTTP request with
 * clientId-B, the unregisterClientJob call uses clientId-B which doesn't
 * match. The original clientId-A entry in clientJobs is never cleaned up.
 *
 * FIX: HTTP context should NOT set clientId, and ended deliveries are now also
 * detached by job ownership on ACK/ACKB/FAIL (`detachEndedClientJob`) so even
 * cross-clientId / pooled-connection settlements do not leak `clientJobs`.
 * The stall detector handles orphaned HTTP jobs via timeout.
 */

import { describe, test, expect, beforeEach, afterEach } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { handleCommand } from '../src/infrastructure/server/handler';
import type { HandlerContext } from '../src/infrastructure/server/types';

describe('HTTP clientJobs memory leak', () => {
  let qm: QueueManager;

  beforeEach(() => {
    qm = new QueueManager();
  });
  afterEach(async () => {
    qm.shutdown();
    await Bun.sleep(50);
  });

  test('HTTP without clientId does NOT leak', async () => {
    const queue = 'no-leak-http';

    for (let i = 0; i < 100; i++) {
      // Push
      await handleCommand(
        { cmd: 'PUSH', queue, data: { i } },
        { queueManager: qm, authTokens: new Set(), authenticated: true }
      );

      // Pull (HTTP: no clientId)
      const pull = await handleCommand(
        { cmd: 'PULL', queue },
        { queueManager: qm, authTokens: new Set(), authenticated: true }
      );
      const job = (pull as { job: { id: string } }).job;

      // ACK (HTTP: no clientId, separate "request")
      await handleCommand(
        { cmd: 'ACK', id: job.id },
        { queueManager: qm, authTokens: new Set(), authenticated: true }
      );
    }

    const memStats = qm.getMemoryStats();
    expect(memStats.clientJobs).toBe(0);
    expect(memStats.clientJobsTotal).toBe(0);
  });

  test('cross-clientId ACK detaches ended delivery without leaking clientJobs', async () => {
    const queue = 'leak-http';

    for (let i = 0; i < 100; i++) {
      await handleCommand(
        { cmd: 'PUSH', queue, data: { i } },
        { queueManager: qm, authTokens: new Set(), authenticated: true }
      );

      // Pull with unique clientId (cross-connection / ephemeral client pattern)
      const pullCtx: HandlerContext = {
        queueManager: qm,
        authTokens: new Set(),
        authenticated: true,
        clientId: `pull-${i}`,
      };
      const pull = await handleCommand({ cmd: 'PULL', queue }, pullCtx);
      const job = (pull as { job: { id: string } }).job;

      // ACK with DIFFERENT clientId (separate connection or request)
      const ackCtx: HandlerContext = {
        queueManager: qm,
        authTokens: new Set(),
        authenticated: true,
        clientId: `ack-${i}`,
      };
      await handleCommand({ cmd: 'ACK', id: job.id }, ackCtx);
    }

    const memStats = qm.getMemoryStats();
    // Ended deliveries are detached by job ownership regardless of settling clientId.
    expect(memStats.clientJobs).toBe(0);
    expect(memStats.clientJobsTotal).toBe(0);
  });

  test('TCP/WS with persistent clientId does NOT leak', async () => {
    const queue = 'no-leak-tcp';
    const tcpCtx: HandlerContext = {
      queueManager: qm,
      authTokens: new Set(),
      authenticated: true,
      clientId: 'tcp-connection-1', // same clientId for all operations
    };

    for (let i = 0; i < 100; i++) {
      await handleCommand({ cmd: 'PUSH', queue, data: { i } }, tcpCtx);
      const pull = await handleCommand({ cmd: 'PULL', queue }, tcpCtx);
      const job = (pull as { job: { id: string } }).job;
      await handleCommand({ cmd: 'ACK', id: job.id }, tcpCtx);
    }

    const memStats = qm.getMemoryStats();
    expect(memStats.clientJobs).toBe(0);
    expect(memStats.clientJobsTotal).toBe(0);
  });
});
