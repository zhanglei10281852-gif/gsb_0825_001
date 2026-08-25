import type Database from 'better-sqlite3';
import type { Branch, EventInput, RawEvent } from './types.js';

interface EventRow {
  id: number;
  task_id: string;
  step_key: string;
  event_type: string;
  source_service: string;
  source_seq: number;
  event_time: number;
  idempotency_key: string;
  causal_deps: string;
  payload: string;
  received_at: number;
}

interface BranchRow {
  id: string;
  task_id: string;
  parent_branch_id: string;
  fork_step_key: string | null;
  label: string;
  overrides: string;
  created_at: number;
}

function rowToEvent(r: EventRow): RawEvent {
  return {
    id: r.id,
    taskId: r.task_id,
    stepKey: r.step_key,
    eventType: r.event_type as RawEvent['eventType'],
    sourceService: r.source_service,
    sourceSeq: r.source_seq,
    eventTime: r.event_time,
    idempotencyKey: r.idempotency_key,
    causalDeps: JSON.parse(r.causal_deps),
    payload: JSON.parse(r.payload),
    receivedAt: r.received_at,
  };
}

function rowToBranch(r: BranchRow): Branch {
  return {
    id: r.id,
    taskId: r.task_id,
    parentBranchId: r.parent_branch_id,
    forkStepKey: r.fork_step_key,
    label: r.label,
    overrides: JSON.parse(r.overrides),
    createdAt: r.created_at,
  };
}

export interface AppendResult {
  event: RawEvent;
  /** False when the idempotency key already existed (report was a no-op). */
  inserted: boolean;
}

/**
 * Data access for the immutable event log and replay branches.
 *
 * All writes are small and synchronous (better-sqlite3), and idempotent
 * appends are handled by catching the UNIQUE constraint. Nothing here mutates
 * an existing event row — the log is strictly append-only.
 */
export class Repository {
  constructor(private readonly db: Database.Database) {}

  /**
   * Appends an event unless its idempotency key was already stored. Returns the
   * stored event (existing one on duplicate) and whether an insert happened.
   * This is safe under concurrency and across restarts.
   */
  appendEvent(input: EventInput): AppendResult {
    const receivedAt = Date.now();
    const insert = this.db.prepare(`
      INSERT INTO events
        (task_id, step_key, event_type, source_service, source_seq,
         event_time, idempotency_key, causal_deps, payload, received_at)
      VALUES
        (@task_id, @step_key, @event_type, @source_service, @source_seq,
         @event_time, @idempotency_key, @causal_deps, @payload, @received_at)
    `);
    try {
      const info = insert.run({
        task_id: input.taskId,
        step_key: input.stepKey,
        event_type: input.eventType,
        source_service: input.sourceService,
        source_seq: input.sourceSeq,
        event_time: input.eventTime,
        idempotency_key: input.idempotencyKey,
        causal_deps: JSON.stringify(input.causalDeps ?? []),
        payload: JSON.stringify(input.payload ?? {}),
        received_at: receivedAt,
      });
      const event = this.getEventById(Number(info.lastInsertRowid))!;
      return { event, inserted: true };
    } catch (err: unknown) {
      if (isUniqueViolation(err)) {
        const existing = this.getEventByIdempotencyKey(input.idempotencyKey)!;
        return { event: existing, inserted: false };
      }
      throw err;
    }
  }

  getEventById(id: number): RawEvent | undefined {
    const row = this.db.prepare(`SELECT * FROM events WHERE id = ?`).get(id) as
      | EventRow
      | undefined;
    return row ? rowToEvent(row) : undefined;
  }

  getEventByIdempotencyKey(key: string): RawEvent | undefined {
    const row = this.db
      .prepare(`SELECT * FROM events WHERE idempotency_key = ?`)
      .get(key) as EventRow | undefined;
    return row ? rowToEvent(row) : undefined;
  }

  /** Raw events for a task, in stable ingest order (id ascending). */
  listEvents(taskId: string): RawEvent[] {
    const rows = this.db
      .prepare(`SELECT * FROM events WHERE task_id = ? ORDER BY id ASC`)
      .all(taskId) as EventRow[];
    return rows.map(rowToEvent);
  }

  listTaskIds(): string[] {
    const rows = this.db
      .prepare(`SELECT DISTINCT task_id FROM events ORDER BY task_id ASC`)
      .all() as Array<{ task_id: string }>;
    return rows.map((r) => r.task_id);
  }

  createBranch(branch: Branch): void {
    this.db
      .prepare(
        `INSERT INTO branches
          (id, task_id, parent_branch_id, fork_step_key, label, overrides, created_at)
         VALUES (@id, @task_id, @parent_branch_id, @fork_step_key, @label, @overrides, @created_at)`,
      )
      .run({
        id: branch.id,
        task_id: branch.taskId,
        parent_branch_id: branch.parentBranchId,
        fork_step_key: branch.forkStepKey,
        label: branch.label,
        overrides: JSON.stringify(branch.overrides),
        created_at: branch.createdAt,
      });
  }

  getBranch(id: string): Branch | undefined {
    const row = this.db.prepare(`SELECT * FROM branches WHERE id = ?`).get(id) as
      | BranchRow
      | undefined;
    return row ? rowToBranch(row) : undefined;
  }

  listBranches(taskId: string): Branch[] {
    const rows = this.db
      .prepare(`SELECT * FROM branches WHERE task_id = ? ORDER BY created_at ASC`)
      .all(taskId) as BranchRow[];
    return rows.map(rowToBranch);
  }

  /** Runs a function inside a single write transaction. */
  transaction<T>(fn: () => T): T {
    return this.db.transaction(fn)();
  }
}

function isUniqueViolation(err: unknown): boolean {
  return (
    typeof err === 'object' &&
    err !== null &&
    'code' in err &&
    (err as { code: string }).code === 'SQLITE_CONSTRAINT_UNIQUE'
  );
}
