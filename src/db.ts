import Database from "better-sqlite3";
import { existsSync, mkdirSync } from "node:fs";
import { dirname } from "node:path";

/**
 * Opens (and migrates) the SQLite database.
 *
 * We rely on SQLite for local, dependency-free ACID durability:
 *  - WAL mode + synchronous=NORMAL gives crash-safe, concurrent-friendly writes.
 *  - busy_timeout lets a connection wait for the single writer lock instead of
 *    failing with SQLITE_BUSY, which matters when several independent
 *    connections (processes/threads) write the same file at once.
 *  - A UNIQUE index on idempotency_key makes duplicate reports a no-op at the
 *    storage layer, which is the backbone of idempotency and safe restart.
 */
export function openDatabase(file: string): Database.Database {
  if (file !== ":memory:") {
    const dir = dirname(file);
    if (dir && !existsSync(dir)) mkdirSync(dir, { recursive: true });
  }
  const db = new Database(file);
  db.pragma("journal_mode = WAL");
  db.pragma("synchronous = NORMAL");
  db.pragma("busy_timeout = 5000");
  db.pragma("foreign_keys = ON");
  migrate(db);
  return db;
}

function migrate(db: Database.Database): void {
  db.exec(`
    CREATE TABLE IF NOT EXISTS events (
      id              INTEGER PRIMARY KEY AUTOINCREMENT,
      task_id         TEXT    NOT NULL,
      step_key        TEXT    NOT NULL,
      event_type      TEXT    NOT NULL,
      source_service  TEXT    NOT NULL,
      source_seq      INTEGER NOT NULL,
      event_time      INTEGER NOT NULL,
      idempotency_key TEXT    NOT NULL,
      causal_deps     TEXT    NOT NULL,   -- JSON string[]
      payload         TEXT    NOT NULL,   -- JSON EventPayload
      received_at     INTEGER NOT NULL
    );

    -- Idempotency backbone: a repeated report is silently ignored.
    CREATE UNIQUE INDEX IF NOT EXISTS idx_events_idem
      ON events (idempotency_key);

    CREATE INDEX IF NOT EXISTS idx_events_task
      ON events (task_id, id);

    CREATE TABLE IF NOT EXISTS branches (
      id                TEXT    PRIMARY KEY,
      task_id           TEXT    NOT NULL,
      parent_branch_id  TEXT    NOT NULL,
      fork_step_key     TEXT,
      label             TEXT    NOT NULL,
      overrides         TEXT    NOT NULL, -- JSON Record<string, number>
      created_at        INTEGER NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_branches_task
      ON branches (task_id);
  `);
}
