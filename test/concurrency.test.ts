import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Worker } from 'node:worker_threads';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { rmSync } from 'node:fs';
import { openDatabase } from '../src/db.js';
import { Repository } from '../src/repository.js';
import { ReplayService } from '../src/service.js';
import type { EventInput } from '../src/types.js';

const __dirname = dirname(fileURLToPath(import.meta.url));
// Workers start from a plain-JS bootstrap that installs tsx's loader, then
// imports the TypeScript worker entry (worker_threads cannot inherit tsx's
// loader via execArgv reliably across platforms).
const workerPath = join(__dirname, 'worker-bootstrap.mjs');

interface WorkerResult {
  inserted: boolean;
  error: string | null;
}

/**
 * Spawns N worker threads that each open their own SQLite connection to the
 * same file and race — released simultaneously by a SharedArrayBuffer gate — to
 * append the SAME idempotency key. Returns each worker's outcome.
 *
 * Unlike wrapping a synchronous call in Promise.resolve() (which stays serial
 * on Node's single thread), these are genuinely parallel OS threads, so the
 * UNIQUE-index dedup is exercised under real write contention.
 */
function raceAppend(
  dbFile: string,
  event: EventInput,
  workerCount: number,
): Promise<WorkerResult[]> {
  // flags[0] = start gate; flags[1] = count of workers that are ready.
  const sab = new SharedArrayBuffer(8);
  const flags = new Int32Array(sab);

  const results: WorkerResult[] = [];
  const workers: Worker[] = [];

  const done = new Promise<WorkerResult[]>((resolve, reject) => {
    let finished = 0;
    for (let i = 0; i < workerCount; i++) {
      const worker = new Worker(workerPath, {
        workerData: { dbFile, event, sab },
      });
      workers.push(worker);
      worker.once('message', (msg: WorkerResult) => {
        results.push(msg);
        if (++finished === workerCount) resolve(results);
      });
      worker.once('error', reject);
    }
  });

  // Wait until every worker has signalled readiness, then open the gate so they
  // all attempt the write at (as close as possible to) the same instant.
  const waitReady = (async () => {
    while (Atomics.load(flags, 1) < workerCount) {
      await new Promise((r) => setTimeout(r, 2));
    }
    Atomics.store(flags, 0, 1);
    Atomics.notify(flags, 0);
  })();

  return Promise.all([done, waitReady]).then(async ([res]) => {
    await Promise.all(workers.map((w) => w.terminate()));
    return res;
  });
}

test('real parallel workers racing the same idempotency key persist exactly one event', async () => {
  const file = join('data', `test-concurrency-${process.pid}-${Date.now()}.db`);
  const t = 'task-race';
  const workerCount = 16;

  // Initialise the schema before the race so workers only contend on the write.
  openDatabase(file).close();

  const event: EventInput = {
    taskId: t,
    stepKey: 'x',
    eventType: 'STEP_RESULT',
    sourceService: 'svc',
    sourceSeq: 1,
    eventTime: 1_700_000_001_000,
    idempotencyKey: `${t}:x`,
    causalDeps: [],
    payload: { compute: { kind: 'value', value: 77 } },
  };

  const results = await raceAppend(file, event, workerCount);

  try {
    // No worker crashed (busy_timeout absorbs the writer-lock contention).
    assert.equal(results.length, workerCount);
    assert.equal(
      results.every((r) => r.error === null),
      true,
      `workers reported errors: ${results.map((r) => r.error).filter(Boolean).join('; ')}`,
    );

    // Exactly one worker actually inserted; every other saw it as a duplicate.
    const insertedCount = results.filter((r) => r.inserted).length;
    assert.equal(insertedCount, 1);
    assert.equal(results.filter((r) => !r.inserted).length, workerCount - 1);

    // Reopen and verify durable state: one event, stable value, no contradiction.
    const db = openDatabase(file);
    const service = new ReplayService(new Repository(db));
    assert.equal(new Repository(db).listEvents(t).length, 1);
    const state = service.getState(t, 'main');
    assert.equal(state.eventCount, 1);
    assert.equal(stepValue(state, 'x'), 77);
    assert.equal(state.steps.find((s) => s.stepKey === 'x')!.status, 'completed');
    assert.equal(state.contradictions.length, 0);
    db.close();
  } finally {
    for (const suffix of ['', '-shm', '-wal']) {
      try {
        rmSync(file + suffix, { force: true });
      } catch {
        /* ignore */
      }
    }
  }
});

function stepValue(state: { steps: Array<{ stepKey: string; value: number | null }> }, key: string) {
  return state.steps.find((s) => s.stepKey === key)!.value;
}
