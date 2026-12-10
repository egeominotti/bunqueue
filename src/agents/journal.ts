import type { Database } from 'bun:sqlite';
import { openJournalDatabase } from './journal-database';
import { encodeEffectResult } from './effect-result';
import { boundedInteger, identity, progressPayload } from './progress';
import type { AgentEvent, AgentReplay, AgentRunIdentity, StoredAgentEvent } from './types';

export interface AgentJournalOptions {
  maxEventsPerRun?: number;
  maxEventBytes?: number;
}

export interface EffectRecord {
  token: string;
  status: 'pending' | 'completed';
  result: string | null;
}

/** Independent durable journal. No queue/workflow database or engine internals are used. */
export class AgentJournal {
  private readonly db: Database;
  private readonly maxEvents: number;
  private readonly maxBytes: number;
  private readonly stmts: {
    upsertSession: ReturnType<Database['prepare']>;
    selectSession: ReturnType<Database['prepare']>;
    insertEvent: ReturnType<Database['prepare']>;
    selectOverflow: ReturnType<Database['prepare']>;
    upsertRetention: ReturnType<Database['prepare']>;
    deleteOverflow: ReturnType<Database['prepare']>;
    selectRetention: ReturnType<Database['prepare']>;
    selectReplayEvents: ReturnType<Database['prepare']>;
    insertEffect: ReturnType<Database['prepare']>;
    selectEffect: ReturnType<Database['prepare']>;
    replacePendingEffect: ReturnType<Database['prepare']>;
    completePendingEffect: ReturnType<Database['prepare']>;
  };
  private readonly appendTx: {
    immediate: (executionId: string, stepId: string, event: AgentEvent, payload: string) => number;
  };
  private readonly replayTx: (executionId: string, after: number, limit: number) => AgentReplay;
  private closed = false;

  constructor(path: string, options: AgentJournalOptions = {}) {
    this.maxEvents = boundedInteger(options.maxEventsPerRun ?? 1000, 'maxEventsPerRun', 100000);
    this.maxBytes = boundedInteger(options.maxEventBytes ?? 16384, 'maxEventBytes', 1048576);
    this.db = openJournalDatabase(path);
    const prepared: ReturnType<Database['prepare']>[] = [];
    const prepare = (sql: string) => {
      const stmt = this.db.prepare(sql);
      prepared.push(stmt);
      return stmt;
    };
    try {
      this.stmts = {
        upsertSession: prepare(
          `INSERT INTO sessions VALUES (?, ?, ?)
          ON CONFLICT(execution_id,step_id) DO UPDATE SET session_id=excluded.session_id`
        ),
        selectSession: prepare(
          'SELECT session_id FROM sessions WHERE execution_id=? AND step_id=?'
        ),
        insertEvent: prepare('INSERT INTO events(execution_id,step_id,payload) VALUES (?,?,?)'),
        selectOverflow: prepare(
          `SELECT cursor FROM events WHERE execution_id=?
          ORDER BY cursor DESC LIMIT 1 OFFSET ?`
        ),
        upsertRetention: prepare(
          `INSERT INTO retention VALUES (?,?) ON CONFLICT(execution_id)
          DO UPDATE SET dropped_through=MAX(dropped_through, excluded.dropped_through)`
        ),
        deleteOverflow: prepare('DELETE FROM events WHERE execution_id=? AND cursor<=?'),
        selectRetention: prepare('SELECT dropped_through FROM retention WHERE execution_id=?'),
        selectReplayEvents: prepare(
          `SELECT cursor, step_id, payload FROM events
          WHERE execution_id=? AND cursor>? ORDER BY cursor ASC LIMIT ?`
        ),
        insertEffect: prepare(
          `INSERT INTO effects VALUES (?,?,?,?, 'pending', NULL)
          ON CONFLICT(execution_id,step_id,call_id) DO NOTHING`
        ),
        selectEffect: prepare(
          `SELECT token,status,result FROM effects
          WHERE execution_id=? AND step_id=? AND call_id=?`
        ),
        replacePendingEffect: prepare(
          `UPDATE effects SET token=? WHERE execution_id=? AND step_id=? AND call_id=?
          AND status='pending' AND token=?`
        ),
        completePendingEffect: prepare(
          `UPDATE effects SET status='completed',result=? WHERE execution_id=?
          AND step_id=? AND call_id=? AND token=? AND status='pending'`
        ),
      };

      this.appendTx = this.db.transaction(
        (executionId: string, stepId: string, event: AgentEvent, payload: string): number => {
          if (event.type === 'session') {
            this.checkpointSession(executionId, stepId, event.sessionId);
          }
          const inserted = this.stmts.insertEvent.run(executionId, stepId, payload);
          const overflow = this.stmts.selectOverflow.get(executionId, this.maxEvents) as {
            cursor: number;
          } | null;
          if (overflow) {
            this.stmts.upsertRetention.run(executionId, overflow.cursor);
            this.stmts.deleteOverflow.run(executionId, overflow.cursor);
          }
          return Number(inserted.lastInsertRowid);
        }
      ) as unknown as typeof this.appendTx;

      this.replayTx = this.db.transaction(
        (executionId: string, after: number, limit: number): AgentReplay => {
          const marker = this.stmts.selectRetention.get(executionId) as {
            dropped_through: number;
          } | null;
          const rows = this.stmts.selectReplayEvents.all(executionId, after, limit) as {
            cursor: number;
            step_id: string;
            payload: string;
          }[];
          const events = rows.map((row) => ({
            executionId,
            stepId: row.step_id,
            cursor: row.cursor,
            event: JSON.parse(row.payload) as StoredAgentEvent,
          }));
          return {
            events,
            nextCursor: events.at(-1)?.cursor ?? after,
            gap:
              marker && after < marker.dropped_through
                ? { droppedThrough: marker.dropped_through }
                : null,
          };
        }
      );
    } catch (error) {
      try {
        for (const stmt of prepared) {
          try {
            stmt.finalize();
          } catch {
            // Preserve the original constructor error.
          }
        }
      } finally {
        try {
          this.db.close();
        } catch {
          // Preserve the original constructor error.
        }
      }
      throw error;
    }
  }

  checkpointSession(executionId: string, stepId: string, sessionId: string): void {
    progressPayload({ type: 'session', sessionId }, this.maxBytes);
    this.stmts.upsertSession.run(identity(executionId), identity(stepId), identity(sessionId));
  }

  getSession(executionId: string, stepId: string): string | null {
    const row = this.stmts.selectSession.get(identity(executionId), identity(stepId)) as {
      session_id: string;
    } | null;
    return row?.session_id ?? null;
  }

  append(executionId: string, stepId: string, event: AgentEvent): number {
    identity(executionId);
    identity(stepId);
    const payload = progressPayload(event, this.maxBytes);
    return this.appendTx.immediate(executionId, stepId, event, payload);
  }

  replay(executionId: string, options: { after?: number; limit?: number } = {}): AgentReplay {
    identity(executionId);
    const after = boundedInteger(options.after ?? 0, 'after', Number.MAX_SAFE_INTEGER, 0);
    const limit = boundedInteger(options.limit ?? 100, 'limit', 1000);
    // The retention marker and page must come from the same SQLite snapshot.
    return this.replayTx(executionId, after, limit);
  }

  /** Atomic durable pending claim. The callback is always invoked outside SQLite transactions. */
  claimEffect(run: AgentRunIdentity, callId: string, token: string): boolean {
    return (
      this.stmts.insertEffect.run(
        identity(run.executionId),
        identity(run.stepId),
        identity(callId),
        token
      ).changes === 1
    );
  }

  getEffect(run: AgentRunIdentity, callId: string): EffectRecord | null {
    return this.stmts.selectEffect.get(
      identity(run.executionId),
      identity(run.stepId),
      identity(callId)
    ) as EffectRecord | null;
  }

  replacePending(
    run: AgentRunIdentity,
    callId: string,
    priorToken: string,
    nextToken: string
  ): boolean {
    return (
      this.stmts.replacePendingEffect.run(
        nextToken,
        run.executionId,
        run.stepId,
        callId,
        priorToken
      ).changes === 1
    );
  }

  completeEffect(run: AgentRunIdentity, callId: string, token: string, result: unknown): boolean {
    const encoded = encodeEffectResult(result);
    if (Buffer.byteLength(encoded) > this.maxBytes)
      throw new Error('Agent effect result exceeds maximum bytes');
    return (
      this.stmts.completePendingEffect.run(encoded, run.executionId, run.stepId, callId, token)
        .changes === 1
    );
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    let firstError: unknown;
    try {
      for (const stmt of Object.values(this.stmts)) {
        try {
          stmt.finalize();
        } catch (error) {
          firstError ??= error;
        }
      }
    } finally {
      try {
        this.db.close();
      } catch (error) {
        firstError ??= error;
      }
    }
    if (firstError !== undefined) throw firstError;
  }
}
