/** Built-in zero-setup interactive simulator for `bunqueue top --demo`. */

import { buildDemoJobDetail, buildDemoQueueDetail } from './demoDetails';
import { seedDemoCrons, seedDemoQueues, seedDemoWebhooks } from './demoSeed';
import { createDemoWorkflowController } from './demoWorkflows';
import { clusterDlqForTop } from './dlqCluster';
import type {
  DlqTriageSummary,
  QueueRow,
  RawDlqRecord,
  TopDataSource,
  TopSnapshot,
  WorkerRow,
} from './types';

/** Create an in-memory live simulator implementing TopDataSource for `--demo`. */
export function createDemoDataSource(serverVersion = 'demo'): TopDataSource {
  const bootNow = Date.now();
  const startedAt = bootNow - 4 * 3600 * 1000 - 12 * 60 * 1000;
  let tick = 0;
  let totalPushed = 184_200;
  let totalPulled = 183_500;
  let totalCompleted = 182_900;
  let totalFailed = 54;
  let heapUsed = 46;
  let rss = 78;
  let nextPushId = 10_001;

  const queues = seedDemoQueues(bootNow);
  let crons = seedDemoCrons(bootNow);
  let webhooks = seedDemoWebhooks(bootNow);
  const workflows = createDemoWorkflowController(bootNow);

  const findDlq = (jobId: string): { queue: string; record: RawDlqRecord } | null => {
    for (const [queue, q] of queues) {
      const hit = q.dlq.find((r) => r.jobId === jobId);
      if (hit) return { queue, record: hit };
    }
    return null;
  };

  return {
    async fetchSnapshot(): Promise<TopSnapshot> {
      tick += 1;
      const now = Date.now();
      const wave = 0.55 + 0.45 * Math.sin(tick * 0.42) + 0.18 * Math.cos(tick * 1.15);
      const pushPerSec = Math.round((780 + wave * 1350) * 10) / 10;
      const pullPerSec = Math.round(pushPerSec * (0.96 + 0.03 * Math.sin(tick * 0.7)) * 10) / 10;
      const failPerSec = tick % 5 === 0 ? Math.round((14 + (tick % 4) * 8) * 10) / 10 : 1.4;
      const completePerSec = Math.max(0, Math.round((pullPerSec - failPerSec) * 10) / 10);

      totalPushed += Math.round(pushPerSec / 2);
      totalPulled += Math.round(pullPerSec / 2);
      totalCompleted += Math.round(completePerSec / 2);
      totalFailed += Math.round(failPerSec / 2);

      const queueRows: QueueRow[] = [];
      let waitSum = 0;
      let activeSum = 0;
      let delaySum = 0;
      let dlqSum = 0;

      for (const [name, q] of queues) {
        if (!q.paused) {
          const jitter = Math.round(Math.sin(tick * 0.8 + name.length) * 12);
          q.waiting = Math.max(0, q.waiting + jitter);
          const cap = q.concurrencyLimit ?? 24;
          q.active = Math.max(1, Math.min(cap, q.active + (tick % 3 === 0 ? 1 : -1)));
        } else {
          q.active = 0;
        }
        waitSum += q.waiting;
        activeSum += q.active;
        delaySum += q.delayed;
        dlqSum += q.dlq.length;
        queueRows.push({
          name,
          waiting: q.waiting,
          prioritized: q.prioritized,
          delayed: q.delayed,
          active: q.active,
          dlq: q.dlq.length,
          paused: q.paused,
        });
      }

      const workers: WorkerRow[] = [
        {
          id: 'w-eu-1',
          name: 'worker-eu-billing-1',
          queues: ['billing-webhooks'],
          lastSeen: now - 1200,
          activeJobs: queues.get('billing-webhooks')?.active ?? 0,
          processedJobs: 62_400 + tick * 18,
          failedJobs: 49,
        },
        {
          id: 'w-eu-2',
          name: 'worker-eu-mailer-2',
          queues: ['emails-transactional', 'audit-export'],
          lastSeen: now - 800,
          activeJobs: queues.get('emails-transactional')?.active ?? 0,
          processedJobs: 91_200 + tick * 24,
          failedJobs: 3,
        },
        {
          id: 'w-ai-1',
          name: 'worker-agent-gpu-1',
          queues: ['ai-agent-runs'],
          lastSeen: now - 2100,
          activeJobs: queues.get('ai-agent-runs')?.active ?? 0,
          processedJobs: 18_300 + tick * 7,
          failedJobs: 2,
        },
        {
          id: 'w-pdf-old',
          name: 'worker-pdf-standby',
          queues: ['pdf-render'],
          lastSeen: now - 48_000,
          activeJobs: 0,
          processedJobs: 11_000,
          failedJobs: 0,
        },
      ];

      heapUsed = Math.max(24, Math.min(60, 42 + Math.round(Math.sin(tick * 0.3) * 8)));
      rss = heapUsed + 32;

      return {
        connected: true,
        host: 'demo',
        port: 6789,
        serverVersion,
        timestamp: now,
        stats: {
          waiting: waitSum,
          active: activeSum,
          delayed: delaySum,
          completed: totalCompleted,
          dlq: dlqSum,
          totalPushed,
          totalPulled,
          totalCompleted,
          totalFailed,
          uptime: Math.floor((now - startedAt) / 1000),
        },
        throughput: { pushPerSec, pullPerSec, completePerSec, failPerSec },
        latency: {
          averages: { pushMs: 0.35, pullMs: 0.28, ackMs: 0.49 },
          percentiles: {
            push: { p50: 0.3, p95: 0.9 + (tick % 3) * 0.1, p99: 1.9 + (tick % 4) * 0.2 },
            pull: { p50: 0.2, p95: 0.7, p99: 1.4 },
            ack: { p50: 0.4, p95: 1.2, p99: 2.6 + (tick % 3) * 0.2 },
          },
        },
        memory: { heapUsed, heapTotal: 64, rss },
        storage: { diskFull: false, error: null, since: null },
        queues: queueRows,
        workers: {
          total: workers.length,
          active: workers.filter((w) => now - w.lastSeen < 30_000 && w.activeJobs > 0).length,
          list: workers,
        },
        crons,
        webhooks,
      };
    },

    async fetchQueueDetail(queue: string) {
      return buildDemoQueueDetail(queue, queues.get(queue), Date.now());
    },

    async fetchJobDetail(jobId: string) {
      return buildDemoJobDetail(jobId, findDlq(jobId), Date.now());
    },

    async fetchDlqTriage(queue: string, limit: number): Promise<DlqTriageSummary> {
      const entries = queues.get(queue)?.dlq ?? [];
      const slice = entries.slice(Math.max(0, entries.length - limit));
      const byReason = Object.create(null) as Record<string, number>;
      for (const e of entries) byReason[e.reason] = (byReason[e.reason] ?? 0) + 1;
      return {
        queue,
        totalInDlq: entries.length,
        analyzed: slice.length,
        byReason,
        oldestEntry: entries[0]?.enteredAt ?? null,
        newestEntry: entries[entries.length - 1]?.enteredAt ?? null,
        clusters: clusterDlqForTop(slice),
        loadedAt: Date.now(),
      };
    },

    async togglePause(queue: string, pause: boolean) {
      const q = queues.get(queue);
      if (q) q.paused = pause;
    },
    async setRateLimit(queue: string, limit: number | null) {
      const q = queues.get(queue);
      if (q) q.rateLimit = limit;
    },
    async setConcurrency(queue: string, limit: number | null) {
      const q = queues.get(queue);
      if (q) q.concurrencyLimit = limit;
    },
    async pushJob(queue: string) {
      const q = queues.get(queue);
      if (q) q.waiting += 1;
      totalPushed += 1;
      return `demo-job-${nextPushId++}`;
    },
    async drainQueue(queue: string) {
      const q = queues.get(queue);
      if (!q) return 0;
      const n = q.waiting;
      q.waiting = 0;
      return n;
    },
    async cancelJob(jobId: string) {
      const qName = jobId.replace(/-(?:act|wait|del|pau)-\d+$/, '');
      const q = queues.get(qName);
      if (q && q.waiting > 0) q.waiting -= 1;
    },
    async promoteJob(jobId: string) {
      const qName = jobId.replace(/-(?:act|wait|del|pau)-\d+$/, '');
      const q = queues.get(qName);
      if (q && q.delayed > 0) {
        q.delayed -= 1;
        q.waiting += 1;
      }
    },
    async discardJob(jobId: string) {
      const qName = jobId.replace(/-(?:act|wait|del|pau)-\d+$/, '');
      const q = queues.get(qName);
      if (q) {
        if (q.waiting > 0) q.waiting -= 1;
        q.dlq.push({
          jobId,
          reason: 'explicit_fail',
          error: 'Discarded by operator via bunqueue top',
          enteredAt: Date.now(),
          retryCount: 0,
          attempts: [{ attempt: 1, reason: 'explicit_fail', error: 'Discarded', duration: 1 }],
        });
      }
    },
    async retryDlqJob(queue: string, jobId: string) {
      const q = queues.get(queue);
      if (!q) return 0;
      const before = q.dlq.length;
      q.dlq = q.dlq.filter((r) => r.jobId !== jobId);
      const retried = before - q.dlq.length;
      q.waiting += retried;
      return retried;
    },
    async retryDlqAll(queue: string) {
      const q = queues.get(queue);
      if (!q) return 0;
      const n = q.dlq.length;
      q.dlq = [];
      q.waiting += n;
      return n;
    },
    async purgeDlq(queue: string) {
      const q = queues.get(queue);
      if (!q) return 0;
      const n = q.dlq.length;
      q.dlq = [];
      return n;
    },
    async toggleWebhook(id: string, enabled: boolean) {
      webhooks = webhooks.map((w) => (w.id === id ? { ...w, enabled } : w));
    },
    async removeWebhook(id: string) {
      webhooks = webhooks.filter((w) => w.id !== id);
    },
    async deleteCron(name: string) {
      crons = crons.filter((c) => c.name !== name);
    },
    async fetchWorkflows(limit: number) {
      return workflows.fetchWorkflows(limit);
    },
    async fetchWorkflowDetail(executionId: string) {
      return workflows.fetchWorkflowDetail(executionId);
    },
    async signalWorkflow(executionId: string, event: string, payload?: unknown) {
      return workflows.signalWorkflow(executionId, event, payload);
    },
    async compactMemory() {
      heapUsed = Math.max(20, heapUsed - 12);
      rss = Math.max(48, rss - 16);
    },
    close() {},
  };
}
