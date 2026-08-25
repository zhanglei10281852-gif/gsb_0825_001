import { test } from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { openDatabase } from '../src/db.js';
import { Repository } from '../src/repository.js';
import { ReplayService } from '../src/service.js';
import { newService, value } from './helpers.js';
import type { EventInput } from '../src/types.js';

/**
 * Concurrency & idempotency: the same event reported many times (retries,
 * duplicate delivery, concurrent reporters) must produce exactly one stored
 * event and one consistent state.
 */
test('duplicate idempotency keys are stored once', () => {
  const { service, repo, close } = newService();
  const t = 'task-idem';
  const ev = value(t, 'a', 42, { idempotencyKey: 'fixed-key' });

  const r1 = service.ingest(ev);
  const r2 = service.ingest(ev);
  const r3 = service.ingest({ ...ev, sourceSeq: 999 }); // same key, different body

  assert.equal(r1.duplicate, false);
  assert.equal(r2.duplicate, true);
  assert.equal(r3.duplicate, true);
  assert.equal(r1.event.id, r2.event.id);
  assert.equal(r1.event.id, r3.event.id);

  // Exactly one event persisted.
  assert.equal(repo.listEvents(t).length, 1);
  close();
});

test('many concurrent-style repeats collapse to a single event and stable state', () => {
  const { service, repo, close } = newService();
  const t = 'task-concurrent';

  const events: EventInput[] = [];
  for (let i = 0; i < 50; i++) {
    // 5 distinct events, each reported 10 times with the same idempotency key.
    const stepIdx = i % 5;
    events.push(value(t, `s${stepIdx}`, stepIdx * 10, { idempotencyKey: `${t}:s${stepIdx}` }));
  }
  // Shuffle to simulate arbitrary interleaving.
  for (let i = events.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [events[i], events[j]] = [events[j], events[i]];
  }
  for (const e of events) service.ingest(e);

  assert.equal(repo.listEvents(t).length, 5);
  const state = service.getState(t, 'main');
  assert.equal(state.status, 'completed');
  assert.equal(state.steps.length, 5);
  close();
});

/**
 * State recovery: after a "crash" (closing the DB handle) a new process opens
 * the same file-backed DB and recomputes identical state from the log — no
 * duplicated state, no lost events.
 */
test('state survives restart and recomputes identically from the log', () => {
  const file = `data/test-recovery-${process.pid}-${Date.now()}.db`;
  const t = 'task-recover';

  // First "process".
  {
    const db = openDatabase(file);
    const service = new ReplayService(new Repository(db));
    service.ingest(value(t, 'a', 7, { idempotencyKey: `${t}:a` }));
    service.ingest({
      taskId: t,
      stepKey: 'b',
      eventType: 'STEP_RESULT',
      sourceService: 'svc',
      sourceSeq: 2,
      eventTime: 1_700_000_002_000,
      idempotencyKey: `${t}:b`,
      causalDeps: ['a'],
      payload: { compute: { kind: 'scale', of: 'a', factor: 3 } },
    });
    db.close();
  }

  // Second "process" reopens the same file.
  {
    const db = openDatabase(file);
    const service = new ReplayService(new Repository(db));
    const state = service.getState(t, 'main');
    assert.equal(state.eventCount, 2);
    assert.equal(state.status, 'completed');
    assert.equal(state.steps.find((s) => s.stepKey === 'b')!.value, 21);

    // Re-ingesting the same events after restart stays idempotent.
    const dup = service.ingest(value(t, 'a', 7, { idempotencyKey: `${t}:a` }));
    assert.equal(dup.duplicate, true);
    assert.equal(new Repository(db).listEvents(t).length, 2);
    db.close();
  }

  // Cleanup.
  for (const suffix of ['', '-shm', '-wal']) {
    try {
      rmSync(file + suffix, { force: true });
    } catch {
      /* ignore */
    }
  }
});
