import { parentPort, workerData } from 'node:worker_threads';
import { openDatabase } from '../src/db.js';
import { Repository } from '../src/repository.js';
import type { EventInput } from '../src/types.js';

/**
 * A single independent execution unit for the real-concurrency regression.
 *
 * Each worker runs on its own OS thread with its OWN SQLite connection to the
 * same file-backed database. A SharedArrayBuffer barrier releases every worker
 * at the same instant so they genuinely race to append the same idempotency
 * key — exercising the UNIQUE-index dedup under true parallel writers rather
 * than the fake microtask "concurrency" of Promise.resolve().
 */
interface WorkerInput {
  dbFile: string;
  event: EventInput;
  sab: SharedArrayBuffer;
}

const { dbFile, event, sab } = workerData as WorkerInput;

// flags[0] = start gate (0 = wait, 1 = go); flags[1] = ready counter.
const flags = new Int32Array(sab);

const db = openDatabase(dbFile);
const repo = new Repository(db);

// Announce readiness, then block until the main thread opens the start gate.
Atomics.add(flags, 1, 1);
Atomics.notify(flags, 1);
Atomics.wait(flags, 0, 0);

let inserted = false;
let error: string | null = null;
try {
  const result = repo.appendEvent(event);
  inserted = result.inserted;
} catch (err) {
  error = (err as Error).message;
} finally {
  db.close();
}

parentPort!.postMessage({ inserted, error });
