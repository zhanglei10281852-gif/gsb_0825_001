import { test } from 'node:test';
import assert from 'node:assert/strict';
import { newService, value, failed, stepOf } from './helpers.js';

/**
 * Contradictions: two services report different results for the same step. The
 * step is flagged contradictory, a deterministic canonical winner is chosen
 * (latest eventTime), and all conflicting variants are reported for inspection.
 */
test('conflicting results for one step are flagged as a contradiction', () => {
  const { service, close } = newService();
  const t = 'task-contra';

  service.ingest(
    value(t, 'x', 50, {
      sourceService: 'svc-a',
      sourceSeq: 1,
      eventTime: 1_700_000_001_000,
      idempotencyKey: `${t}:x:a`,
    }),
  );
  service.ingest(
    value(t, 'x', 30, {
      sourceService: 'svc-b',
      sourceSeq: 2,
      eventTime: 1_700_000_002_000,
      idempotencyKey: `${t}:x:b`,
    }),
  );

  const state = service.getState(t, 'main');
  assert.equal(state.status, 'contradictory');
  assert.equal(stepOf(state, 'x').status, 'contradictory');
  // Latest eventTime (svc-b, 30) wins as canonical.
  assert.equal(stepOf(state, 'x').value, 30);

  assert.equal(state.contradictions.length, 1);
  const c = state.contradictions[0];
  assert.equal(c.stepKey, 'x');
  assert.equal(c.variants.length, 2);

  close();
});

test('identical repeated results are NOT a contradiction', () => {
  const { service, close } = newService();
  const t = 'task-nocontra';

  // Same value from two different sources -> agreement, not conflict.
  service.ingest(value(t, 'y', 12, { sourceService: 'a', sourceSeq: 1, idempotencyKey: `${t}:y:a` }));
  service.ingest(value(t, 'y', 12, { sourceService: 'b', sourceSeq: 2, idempotencyKey: `${t}:y:b` }));

  const state = service.getState(t, 'main');
  assert.equal(state.contradictions.length, 0);
  assert.equal(stepOf(state, 'y').status, 'completed');
  assert.equal(stepOf(state, 'y').value, 12);

  close();
});

test('a failed step blocks its dependents with an explanatory reason', () => {
  const { service, close } = newService();
  const t = 'task-fail';

  service.ingest(failed(t, 'charge', 'card declined', { idempotencyKey: `${t}:charge` }));
  service.ingest({
    taskId: t,
    stepKey: 'ship',
    eventType: 'STEP_RESULT',
    sourceService: 'svc',
    sourceSeq: 2,
    eventTime: 1_700_000_002_000,
    idempotencyKey: `${t}:ship`,
    causalDeps: ['charge'],
    payload: { compute: { kind: 'value', value: 1 } },
  });

  const state = service.getState(t, 'main');
  assert.equal(state.status, 'failed');
  assert.equal(stepOf(state, 'charge').status, 'failed');
  assert.equal(stepOf(state, 'ship').status, 'blocked');
  assert.match(stepOf(state, 'ship').blockReason, /failed/);

  // A replay branch that overrides the failed step recovers downstream.
  const { state: branchState } = service.createBranch({
    taskId: t,
    forkStepKey: 'charge',
    overrideValue: 1,
  });
  assert.equal(stepOf(branchState, 'charge').status, 'completed');
  assert.equal(stepOf(branchState, 'ship').status, 'completed');

  close();
});

test('timeline marks superseded events', () => {
  const { service, close } = newService();
  const t = 'task-timeline';
  service.ingest(
    value(t, 'x', 50, { sourceService: 'a', sourceSeq: 1, eventTime: 1_700_000_001_000, idempotencyKey: `${t}:x:a` }),
  );
  service.ingest(
    value(t, 'x', 30, { sourceService: 'b', sourceSeq: 2, eventTime: 1_700_000_002_000, idempotencyKey: `${t}:x:b` }),
  );

  const tl = service.timeline(t);
  const older = tl.find((e) => e.idempotencyKey === `${t}:x:a`)!;
  const newer = tl.find((e) => e.idempotencyKey === `${t}:x:b`)!;
  assert.equal(older.superseded, true);
  assert.equal(newer.superseded, false);

  close();
});

/**
 * Deterministic convergence regression: two contradicting events with the SAME
 * eventTime AND SAME sourceSeq must resolve to the same canonical value no
 * matter which arrives first. This previously failed because the tie-break used
 * the storage ingest id, which depends on arrival order.
 */
test('contradiction with identical eventTime + sourceSeq converges regardless of arrival order', () => {
  const build = (order: 'ab' | 'ba') => {
    const { service, close } = newService();
    const t = 'task-tie';
    const evA = value(t, 'x', 50, {
      sourceService: 'svc-a',
      sourceSeq: 5,
      eventTime: 1_700_000_005_000,
      idempotencyKey: `${t}:x:svc-a`,
    });
    const evB = value(t, 'x', 30, {
      sourceService: 'svc-b',
      sourceSeq: 5, // identical seq
      eventTime: 1_700_000_005_000, // identical time
      idempotencyKey: `${t}:x:svc-b`,
    });
    if (order === 'ab') {
      service.ingest(evA);
      service.ingest(evB);
    } else {
      service.ingest(evB);
      service.ingest(evA);
    }
    const state = service.getState(t, 'main');
    close();
    return state;
  };

  const forward = build('ab');
  const reverse = build('ba');

  // Both orders must agree on the canonical value and on the flagged conflict.
  assert.equal(stepOf(forward, 'x').status, 'contradictory');
  assert.equal(stepOf(reverse, 'x').status, 'contradictory');
  assert.equal(stepOf(forward, 'x').value, stepOf(reverse, 'x').value);
  // Tie-break falls through to sourceService: 'svc-a' < 'svc-b' wins -> 50.
  assert.equal(stepOf(forward, 'x').value, 50);

  // The full contradiction report is still complete in both orders.
  assert.equal(forward.contradictions.length, 1);
  assert.equal(forward.contradictions[0].variants.length, 2);
  assert.equal(
    forward.contradictions[0].resolvedEventId !== undefined,
    true,
  );
  // Canonical declaration matches across orders (variants sorted deterministically).
  assert.deepEqual(
    forward.contradictions[0].variants.map((v) => v.declaration),
    reverse.contradictions[0].variants.map((v) => v.declaration),
  );
});

/**
 * Real concurrency + idempotency: the SAME idempotency key is reported by many
 * "simultaneous" callers. Storage must keep exactly one event and the resolved
 * value must be stable — duplicates never create a spurious contradiction.
 */
test('concurrent reports of the same idempotency key stay single and stable', async () => {
  const { service, repo, close } = newService();
  const t = 'task-race';

  const ev = value(t, 'x', 77, {
    sourceService: 'svc',
    sourceSeq: 1,
    eventTime: 1_700_000_001_000,
    idempotencyKey: `${t}:x`,
  });

  // Fire many ingests of the identical event "at once".
  const results = await Promise.all(
    Array.from({ length: 64 }, () => Promise.resolve().then(() => service.ingest(ev))),
  );

  // Exactly one durable event; all but the first are duplicates.
  assert.equal(repo.listEvents(t).length, 1);
  assert.equal(results.filter((r) => !r.duplicate).length, 1);

  const state = service.getState(t, 'main');
  assert.equal(stepOf(state, 'x').status, 'completed'); // NOT contradictory
  assert.equal(stepOf(state, 'x').value, 77);
  assert.equal(state.contradictions.length, 0);

  close();
});
