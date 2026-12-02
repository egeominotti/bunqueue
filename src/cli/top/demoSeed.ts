/** Initial realistic synthetic fixture seeds for `bunqueue top --demo`. */

import type { CronRow, RawDlqRecord, WebhookRow } from './types';

export interface DemoQueueState {
  waiting: number;
  prioritized: number;
  delayed: number;
  active: number;
  paused: boolean;
  rateLimit: number | null;
  concurrencyLimit: number | null;
  dlq: RawDlqRecord[];
}

export function seedBillingDlq(now: number): RawDlqRecord[] {
  const rows: RawDlqRecord[] = [];
  for (let i = 0; i < 36; i++) {
    rows.push({
      jobId: `job-stripe-${9800 + i}`,
      reason: 'max_attempts_exceeded',
      error: `StripeRateLimitError: 429 Too Many Requests (req_9af3c80${i})`,
      enteredAt: now - (40 - i) * 15_000,
      retryCount: 0,
      attempts: [
        { attempt: 1, reason: 'explicit_fail', error: '429 Too Many Requests', duration: 42 },
        { attempt: 2, reason: 'explicit_fail', error: '429 Too Many Requests', duration: 38 },
        {
          attempt: 3,
          reason: 'max_attempts_exceeded',
          error: '429 Too Many Requests',
          duration: 41,
        },
      ],
    });
  }
  for (let i = 0; i < 9; i++) {
    rows.push({
      jobId: `job-locale-${9710 + i}`,
      reason: 'explicit_fail',
      error:
        'TypeError: expected integer cents at $.amount for mario.rossi@acme.it (Bearer eyJhbGciOiJIUzI1NiJ9.demo.sig)',
      enteredAt: now - (12 - i) * 20_000,
      retryCount: 0,
      attempts: [
        { attempt: 1, reason: 'explicit_fail', error: 'TypeError at $.amount', duration: 11 },
        { attempt: 2, reason: 'explicit_fail', error: 'TypeError at $.amount', duration: 9 },
      ],
    });
  }
  for (let i = 0; i < 4; i++) {
    rows.push({
      jobId: `job-idem-${9600 + i}`,
      reason: 'max_attempts_exceeded',
      error: `DuplicateKeyError: charge already exists for invoice 550e8400-e29b-41d4-a716-44665544000${i}`,
      enteredAt: now - (5 - i) * 30_000,
      retryCount: 0,
      attempts: [
        { attempt: 1, reason: 'timeout', error: 'Upstream timeout 30000ms', duration: 30_012 },
        { attempt: 2, reason: 'timeout', error: 'Upstream timeout 30000ms', duration: 30_008 },
        { attempt: 3, reason: 'explicit_fail', error: 'DuplicateKeyError', duration: 16 },
      ],
    });
  }
  return rows;
}

export function seedDemoQueues(now: number): Map<string, DemoQueueState> {
  return new Map<string, DemoQueueState>([
    [
      'billing-webhooks',
      {
        waiting: 184,
        prioritized: 12,
        delayed: 28,
        active: 14,
        paused: false,
        rateLimit: 120,
        concurrencyLimit: 20,
        dlq: seedBillingDlq(now),
      },
    ],
    [
      'emails-transactional',
      {
        waiting: 92,
        prioritized: 4,
        delayed: 45,
        active: 18,
        paused: false,
        rateLimit: null,
        concurrencyLimit: 32,
        dlq: [],
      },
    ],
    [
      'ai-agent-runs',
      {
        waiting: 34,
        prioritized: 8,
        delayed: 19,
        active: 12,
        paused: false,
        rateLimit: 30,
        concurrencyLimit: 16,
        dlq: [
          {
            jobId: 'job-agent-401',
            reason: 'timeout',
            error: 'ToolCallTimeoutError: browser_eval exceeded 45000ms',
            enteredAt: now - 120_000,
            retryCount: 1,
            attempts: [{ attempt: 1, reason: 'timeout', error: '45000ms', duration: 45_010 }],
          },
          {
            jobId: 'job-agent-402',
            reason: 'timeout',
            error: 'ToolCallTimeoutError: browser_eval exceeded 45000ms',
            enteredAt: now - 60_000,
            retryCount: 0,
            attempts: [{ attempt: 1, reason: 'timeout', error: '45000ms', duration: 45_004 }],
          },
        ],
      },
    ],
    [
      'pdf-render',
      {
        waiting: 68,
        prioritized: 0,
        delayed: 82,
        active: 0,
        paused: true,
        rateLimit: null,
        concurrencyLimit: 4,
        dlq: [],
      },
    ],
    [
      'audit-export',
      {
        waiting: 6,
        prioritized: 0,
        delayed: 4,
        active: 2,
        paused: false,
        rateLimit: null,
        concurrencyLimit: null,
        dlq: [],
      },
    ],
  ]);
}

export function seedDemoCrons(now: number): CronRow[] {
  return [
    {
      name: 'daily-reconcile',
      queue: 'billing-webhooks',
      schedule: '0 2 * * *',
      repeatEvery: null,
      nextRun: now + 340_000,
      executions: 142,
    },
    {
      name: 'digest-mailer',
      queue: 'emails-transactional',
      schedule: '*/15 * * * *',
      repeatEvery: null,
      nextRun: now + 58_000,
      executions: 984,
    },
    {
      name: 'agent-heartbeat-sweep',
      queue: 'ai-agent-runs',
      schedule: null,
      repeatEvery: 30_000,
      nextRun: now + 18_000,
      executions: 4210,
    },
  ];
}

export function seedDemoWebhooks(now: number): WebhookRow[] {
  return [
    {
      id: 'wh-ops-slack',
      url: 'https://hooks.internal.local/services/ops-alerts',
      events: ['job.failed', 'job.progress'],
      queue: 'billing-webhooks',
      enabled: true,
      successCount: 1842,
      failureCount: 2,
      lastTriggered: now - 8000,
    },
    {
      id: 'wh-audit-sink',
      url: 'https://audit.internal.local/ingest',
      events: ['job.completed'],
      queue: null,
      enabled: true,
      successCount: 41_200,
      failureCount: 0,
      lastTriggered: now - 1200,
    },
  ];
}
