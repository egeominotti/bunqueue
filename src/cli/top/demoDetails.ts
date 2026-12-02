/** Detail view builders for the built-in `bunqueue top --demo` simulator. */

import type { DemoQueueState } from './demoSeed';
import type { JobInspectData, QueueInspectData, RawDlqRecord } from './types';

export function buildDemoQueueDetail(
  queue: string,
  q: DemoQueueState | undefined,
  now: number
): QueueInspectData {
  return {
    name: queue,
    paused: q?.paused ?? false,
    counts: {
      waiting: q?.paused ? 0 : (q?.waiting ?? 0),
      prioritized: q?.paused ? 0 : (q?.prioritized ?? 0),
      delayed: q?.delayed ?? 0,
      active: q?.active ?? 0,
      completed: 42_100,
      failed: q?.dlq.length ?? 0,
      paused: q?.paused ? (q?.waiting ?? 0) : 0,
    },
    limits: q
      ? { rateLimit: q.rateLimit, concurrencyLimit: q.concurrencyLimit, activeCount: q.active }
      : null,
    jobs: {
      active:
        q && !q.paused
          ? [
              {
                id: `${queue}-act-1`,
                priority: 10,
                createdAt: now - 4200,
                runAt: now - 4200,
                attempts: 1,
                progress: 65,
              },
              {
                id: `${queue}-act-2`,
                priority: 5,
                createdAt: now - 1900,
                runAt: now - 1900,
                attempts: 1,
                progress: 25,
              },
            ]
          : [],
      waiting:
        q && q.waiting > 0
          ? [
              {
                id: `${queue}-wait-1`,
                priority: 5,
                createdAt: now - 900,
                runAt: now - 900,
                attempts: 0,
                progress: 0,
              },
              {
                id: `${queue}-wait-2`,
                priority: 0,
                createdAt: now - 400,
                runAt: now - 400,
                attempts: 0,
                progress: 0,
              },
            ]
          : [],
      delayed:
        q && q.delayed > 0
          ? [
              {
                id: `${queue}-del-1`,
                priority: 0,
                createdAt: now - 6000,
                runAt: now + 15_000,
                attempts: 1,
                progress: 0,
              },
            ]
          : [],
      paused: q?.paused
        ? [
            {
              id: `${queue}-pau-1`,
              priority: 0,
              createdAt: now - 8000,
              runAt: now - 8000,
              attempts: 0,
              progress: 0,
            },
          ]
        : [],
    },
    dlqPreview: (q?.dlq ?? []).slice(0, 5).map((r) => ({
      id: r.jobId,
      attempts: r.attempts.length,
      createdAt: r.enteredAt,
    })),
    loadedAt: now,
  };
}

export function buildDemoJobDetail(
  jobId: string,
  dlqHit: { queue: string; record: RawDlqRecord } | null,
  now: number
): JobInspectData {
  if (dlqHit) {
    return {
      id: jobId,
      name: 'stripe.charge',
      queue: dlqHit.queue,
      state: 'failed',
      priority: 5,
      attempts: dlqHit.record.attempts.length,
      maxAttempts: 3,
      progress: 0,
      createdAt: dlqHit.record.enteredAt - 45_000,
      startedAt: dlqHit.record.enteredAt - 12_000,
      dataPreview: JSON.stringify(
        { amount: '49,90', currency: 'EUR', customer: '[REDACTED]' },
        null,
        2
      ),
      logs: dlqHit.record.attempts.map((a) => ({
        timestamp:
          dlqHit.record.enteredAt - Math.max(0, dlqHit.record.attempts.length - a.attempt) * 5000,
        level: 'error',
        message: `Attempt ${a.attempt} (${a.duration}ms): ${a.error ?? a.reason}`,
      })),
      loadedAt: now,
    };
  }
  const parsedQueue = jobId.replace(/-(?:act|wait|del|pau)-\d+$/, '');
  return {
    id: jobId,
    name: 'process',
    queue: parsedQueue && parsedQueue !== jobId ? parsedQueue : 'billing-webhooks',
    state: jobId.includes('-del-') ? 'delayed' : jobId.includes('-act-') ? 'active' : 'waiting',
    priority: 5,
    attempts: 1,
    maxAttempts: 3,
    progress: jobId.includes('-act-') ? 65 : 0,
    createdAt: now - 4000,
    startedAt: jobId.includes('-act-') ? now - 2500 : null,
    dataPreview: JSON.stringify({ demo: true, id: jobId, source: 'bunqueue-top' }, null, 2),
    logs: [{ timestamp: now - 1500, level: 'info', message: `Processing job ${jobId}` }],
    loadedAt: now,
  };
}
