/**
 * SignalCoordinator — sole owner of the `signals` column.
 *
 * Signal payloads cannot be persisted the way step state is. A worker holds one
 * in-memory `Execution` for the whole duration of a node, so any full-row write from
 * that snapshot silently reverts a signal that landed while the node was running —
 * the approval disappears and the run parks forever
 * (test/repro-workflow-signal-lost-update.test.ts).
 *
 * So every mutation of `signals` goes through here instead: read-modify-write inside
 * a transaction, and the two state transitions that pair with it ('waiting' ->
 * 'running' on resume, 'running' -> 'waiting' on park) expressed as conditional
 * UPDATEs. Making those conditional is also what collapses duplicate or concurrent
 * signals to exactly one resume, at the database rather than relying on the event
 * loop never yielding at the right moment.
 *
 * The third transition that pairs with a signal, a timed-out gate failing because its
 * signal is still absent, lives in storeWaitExpiry.ts. It reads this column inside the
 * same kind of IMMEDIATE reservation and never writes it, so a late signal and the
 * timeout are decided first-writer-wins exactly like two concurrent signals.
 */

import type { Database } from 'bun:sqlite';
import { pack, unpack } from './storeCodec';
import type { Execution, ParkOutcome, SignalOutcome } from './types';
import { clock } from './clock';
import { unusableEventName } from './workflowValidation';

export interface ParkOptions {
  nodeIndex?: number;
  steps?: Execution['steps'];
}

/**
 * Has this signal arrived? A KEY test, deliberately not a value test.
 *
 * `payload` is optional on `Engine.signal()`, so "the human said go" with nothing to
 * carry is recorded as `signals[event] = undefined`. The codec is configured with
 * `structuredClone: true` and round-trips that faithfully — the key is present, the
 * value is `undefined` — so `signals[event] !== undefined` answers "did it arrive?"
 * with NO for the most idiomatic call in the whole human-in-the-loop API.
 *
 * That disagreed with `record()`, which claims the resume without inspecting the
 * payload: the run resumed, re-entered the waitFor, was told no signal had arrived,
 * and parked again. With a timeout it then expired and compensated work the approver
 * had just authorised (`test/repro-workflow-signal-no-payload.test.ts`).
 *
 * The predicate itself is `Object.hasOwn`, and an earlier revision of this comment
 * claimed `in` was safe here because the object is always a fresh decode. That was
 * wrong twice over: `in` walks the prototype chain regardless of where the object came
 * from, and the EVENT NAME is user-supplied even when the object is not.
 */
export function hasSignal(signals: Record<string, unknown>, event: string): boolean {
  // `Object.hasOwn`, not `in`, and not `signals[event] !== undefined`. All three read
  // like the same question and only one of them asks it.
  //
  // `signals` is a plain object used as a map, so `in` walks the prototype chain:
  // `'toString' in {}` is true, and a gate named `toString`, `constructor`, `valueOf`
  // or `hasOwnProperty` opened the instant it parked, with nobody having signalled
  // anything. The value test that preceded it failed identically, because
  // `signals['toString']` is the inherited function and not `undefined`.
  //
  // The names are not exotic in a real vocabulary, and an event name read from config
  // or user input is attacker-influenced. The failure is silent and it opens the one
  // control that exists to stop things
  // (`test/repro-workflow-prototype-gate.test.ts`, found by the generated-input suite
  // in `test/workflow-properties.test.ts`).
  return Object.hasOwn(signals, event);
}

/** True when a parked execution's steps blob carries an active durable `.sleep()` timer. */
export function hasActiveSleep(stepsBlob: Uint8Array | null | undefined): boolean {
  const steps = unpack(stepsBlob) as Execution['steps'] | null;
  if (!steps || typeof steps !== 'object') return false;
  for (const record of Object.values(steps)) {
    if (record?.status === 'running' && record.wakeAt !== undefined) return true;
  }
  return false;
}

export class SignalCoordinator {
  private readonly read: ReturnType<Database['prepare']>;
  private readonly write: ReturnType<Database['prepare']>;
  private readonly claimResume: ReturnType<Database['prepare']>;
  private readonly restoreWait: ReturnType<Database['prepare']>;
  private readonly claimPark: ReturnType<Database['prepare']>;
  private readonly claimParkAtNode: ReturnType<Database['prepare']>;
  private readonly claimParkWithSteps: ReturnType<Database['prepare']>;
  private readonly claimParkAtNodeWithSteps: ReturnType<Database['prepare']>;

  constructor(private readonly db: Database) {
    this.read = db.prepare(
      `SELECT workflow_name, state, current_node_index, signals, steps, definition_hash FROM workflow_executions WHERE id = ?`
    );
    this.write = db.prepare(
      `UPDATE workflow_executions SET signals = ?, updated_at = ? WHERE id = ?`
    );
    this.claimResume = db.prepare(
      `UPDATE workflow_executions SET state = 'running', updated_at = ? WHERE id = ? AND state = 'waiting'`
    );
    this.restoreWait = db.prepare(
      `UPDATE workflow_executions
       SET state = 'waiting', updated_at = ?
       WHERE id = ? AND state = 'running' AND current_node_index = ?`
    );
    // 'waiting' is accepted as a source state so re-parking is idempotent: a clamped
    // or partial timeout re-arm re-enters the same waitFor node while the row is
    // still 'waiting', and must be allowed to park (and re-arm) again.
    this.claimPark = db.prepare(
      `UPDATE workflow_executions SET state = 'waiting', updated_at = ? WHERE id = ? AND state IN ('running', 'waiting')`
    );
    this.claimParkAtNode = db.prepare(
      `UPDATE workflow_executions SET state = 'waiting', updated_at = ? WHERE id = ? AND state IN ('running', 'waiting') AND current_node_index = ?`
    );
    this.claimParkWithSteps = db.prepare(
      `UPDATE workflow_executions SET state = 'waiting', steps = ?, updated_at = ? WHERE id = ? AND state IN ('running', 'waiting')`
    );
    this.claimParkAtNodeWithSteps = db.prepare(
      `UPDATE workflow_executions SET state = 'waiting', steps = ?, updated_at = ? WHERE id = ? AND state IN ('running', 'waiting') AND current_node_index = ?`
    );
  }

  /**
   * Record a signal payload and, if the run is parked at a `waitFor`, atomically
   * claim the single resume for this caller.
   */
  record(
    id: string,
    event: string,
    payload: unknown,
    shouldResume?: (
      workflowName: string,
      currentNodeIndex: number,
      definitionHash?: string
    ) => boolean
  ): SignalOutcome {
    const bad = unusableEventName(event);
    if (bad !== null) throw new Error(`Cannot signal an event ${bad}`);
    const tx = this.db.transaction((): SignalOutcome => {
      const row = this.read.get(id) as Record<string, unknown> | null;
      if (!row) return { found: false, resumed: false, workflowName: '', currentNodeIndex: 0 };

      const state = row.state as string;
      if (state !== 'running' && state !== 'waiting') {
        throw new Error(`Execution "${id}" is "${state}" and cannot receive the signal "${event}"`);
      }

      const signals = this.decode(row);
      if (hasSignal(signals, event)) {
        throw new Error(`Signal "${event}" was already received for execution "${id}"`);
      }
      signals[event] = payload;
      const now = clock().now();
      this.write.run(pack(signals), now, id);

      const workflowName = row.workflow_name as string;
      const currentNodeIndex = row.current_node_index as number;
      const definitionHash =
        typeof row.definition_hash === 'string' ? row.definition_hash : undefined;
      const canResume =
        state === 'waiting' &&
        !hasActiveSleep(row.steps as Uint8Array | null) &&
        (!shouldResume || shouldResume(workflowName, currentNodeIndex, definitionHash));
      const claimed = canResume
        ? (this.claimResume.run(now, id) as { changes: number })
        : { changes: 0 };
      return {
        found: true,
        resumed: claimed.changes === 1,
        workflowName,
        currentNodeIndex,
      };
    });
    // A signal key lives inside one msgpack blob, so there is no SQL UNIQUE
    // constraint that can arbitrate two writers. Taking the write reservation before
    // the read makes the read/check/write sequence first-writer-wins across database
    // connections as well as within this process.
    return tx.immediate();
  }

  /**
   * Put a claimed wait back when publishing its resume job failed.
   *
   * The signal stays recorded: recovery sees the waiting row plus the signal key and
   * retries the resume. The cursor predicate prevents a delayed enqueue rejection
   * from parking an execution that another driver has already advanced.
   */
  restoreWaiting(id: string, event: string, nodeIndex: number): boolean {
    const tx = this.db.transaction((): boolean => {
      const row = this.read.get(id) as Record<string, unknown> | null;
      if (!row || row.current_node_index !== nodeIndex || row.state !== 'running') return false;
      if (!hasSignal(this.decode(row), event)) return false;
      const restored = this.restoreWait.run(clock().now(), id, nodeIndex) as { changes: number };
      return restored.changes === 1;
    });
    return tx.immediate();
  }

  /**
   * Park a running execution at a `waitFor`, unless the awaited signal has already
   * been recorded.
   *
   * Closes the window where a signal lands after `runWaitFor` read its in-memory
   * snapshot but before the run reaches state `waiting`: without the re-check the
   * payload is stored, nobody claims the resume, and the run hangs.
   */
  park(id: string, event: string, options?: ParkOptions): ParkOutcome {
    const tx = this.db.transaction((): ParkOutcome => {
      const row = this.read.get(id) as Record<string, unknown> | null;
      const signals = this.decode(row);
      if (!row) return { signalPresent: false, parked: false, signals };
      const state = row.state as string;
      if (state !== 'running' && state !== 'waiting') {
        return { signalPresent: false, parked: false, signals };
      }
      if (options?.nodeIndex !== undefined && row.current_node_index !== options.nodeIndex) {
        return { signalPresent: false, parked: false, signals };
      }
      if (hasSignal(signals, event)) return { signalPresent: true, parked: false, signals };
      const claimed = this.runClaimPark(id, clock().now(), options);
      return { signalPresent: false, parked: claimed.changes === 1, signals };
    });
    // Serialize the signal check with record(): a deferred transaction can let both
    // sides read first and then surface SQLITE_BUSY while upgrading their locks.
    return tx.immediate();
  }

  /** Park a running execution at a durable sleep node without checking signals. */
  parkSleep(id: string, options: { nodeIndex: number; steps: Execution['steps'] }): boolean {
    const tx = this.db.transaction((): boolean => {
      const row = this.read.get(id) as Record<string, unknown> | null;
      if (!row) return false;
      const state = row.state as string;
      if (state !== 'running' && state !== 'waiting') return false;
      if (row.current_node_index !== options.nodeIndex) return false;
      const claimed = this.runClaimPark(id, clock().now(), options);
      return claimed.changes === 1;
    });
    return tx.immediate();
  }

  private runClaimPark(id: string, now: number, options?: ParkOptions): { changes: number } {
    const steps = options?.steps;
    const nodeIndex = options?.nodeIndex;
    if (steps !== undefined) {
      const packedSteps = pack(steps);
      return (
        nodeIndex !== undefined
          ? this.claimParkAtNodeWithSteps.run(packedSteps, now, id, nodeIndex)
          : this.claimParkWithSteps.run(packedSteps, now, id)
      ) as { changes: number };
    }
    return (
      nodeIndex !== undefined
        ? this.claimParkAtNode.run(now, id, nodeIndex)
        : this.claimPark.run(now, id)
    ) as { changes: number };
  }

  private decode(row: Record<string, unknown> | null): Record<string, unknown> {
    return (unpack(row?.signals as Uint8Array | null) as Record<string, unknown> | null) ?? {};
  }
}
