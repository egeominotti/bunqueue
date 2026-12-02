/**
 * Deterministic regression for model-based test failure (seed 756118303, path "3"):
 *
 * When an execution fails after crossing a `.pivot()`, persisting `state: 'failed'`
 * with `rollbackStatus: undefined` before `runCompensation` ran across async yields
 * let a forced close or concurrent observer see a failed post-pivot execution without
 * `rollbackStatus: 'not-applicable'` (I12 pivot coherence) or an uncompensated
 * `failed` row before `compensating` (I10 state/rollback coherence).
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { shutdownManager } from '../src/client/manager';
import { Engine, Workflow } from '../src/client/workflow';
import type { Execution } from '../src/client/workflow/types';

const engines: Engine[] = [];

afterEach(async () => {
  for (const engine of engines.splice(0)) {
    await engine.close(true);
  }
  shutdownManager();
});

describe('REPRO: workflow failure after pivot persists rollbackStatus atomically (seed 756118303)', () => {
  test('workflow:failed listener and store immediately see rollbackStatus="not-applicable" past pivot', async () => {
    const engine = new Engine({
      embedded: true,
      queueName: `wf-repro-pivot-${Date.now()}`,
    });
    engines.push(engine);

    const wf = new Workflow('repro-pivot-atomic').pivot().parallel((w) =>
      w
        .step('ok-branch', () => ({ ok: true }), { retry: 1 })
        .step(
          'fail-branch',
          () => {
            throw new Error('boom past pivot');
          },
          { retry: 1 }
        )
    );
    engine.register(wf);

    let observedAtFailedEvent: Execution | null = null;
    const failedEvent = new Promise<void>((resolve) => {
      engine.on('workflow:failed', (evt) => {
        observedAtFailedEvent = engine.getExecution(evt.executionId);
        resolve();
      });
    });

    const run = await engine.start('repro-pivot-atomic', {});
    await failedEvent;

    expect(observedAtFailedEvent).not.toBeNull();
    expect(observedAtFailedEvent!.state).toBe('failed');
    expect(observedAtFailedEvent!.committedAt).toBe(0);
    expect(observedAtFailedEvent!.rollbackStatus).toBe('not-applicable');

    // Closing immediately on workflow:failed must still leave a coherent terminal row.
    await engine.close(true);
    engines.pop();
    expect(observedAtFailedEvent!.id).toBe(run.id);
  });
});
