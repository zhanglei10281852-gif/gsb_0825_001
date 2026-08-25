import { test } from 'node:test';
import assert from 'node:assert/strict';
import { newService, value, stepOf } from './helpers.js';
import type { EventInput } from '../src/types.js';

function sumStep(taskId: string, stepKey: string, of: string[], seq: number): EventInput {
  return {
    taskId,
    stepKey,
    eventType: 'STEP_RESULT',
    sourceService: 'svc',
    sourceSeq: seq,
    eventTime: 1_700_000_000_000 + seq * 1000,
    idempotencyKey: `${taskId}:${stepKey}`,
    causalDeps: of,
    payload: { compute: { kind: 'sum', of } },
  };
}

function productStep(taskId: string, stepKey: string, of: string[], seq: number): EventInput {
  return {
    taskId,
    stepKey,
    eventType: 'STEP_RESULT',
    sourceService: 'svc',
    sourceSeq: seq,
    eventTime: 1_700_000_000_000 + seq * 1000,
    idempotencyKey: `${taskId}:${stepKey}`,
    causalDeps: of,
    payload: { compute: { kind: 'product', of } },
  };
}

/**
 * Out-of-order arrival and late backfill: downstream steps arrive before their
 * upstream dependencies, and a missing predecessor arrives last. State must
 * converge to the same consistent result without rewriting history.
 */
test('downstream event arriving before upstream converges once upstream lands', () => {
  const { service, close } = newService();
  const t = 'task-ooo';

  // total depends on a + b, but arrives FIRST (out of order).
  service.ingest(sumStep(t, 'total', ['a', 'b'], 100));

  let state = service.getState(t, 'main');
  // total cannot compute yet: a and b are missing predecessors.
  assert.equal(state.status, 'blocked');
  assert.ok(state.missingDependencies.includes('a'));
  assert.ok(state.missingDependencies.includes('b'));
  // total's predecessors are missing, so it is blocked (not yet computable).
  assert.equal(stepOf(state, 'total').status, 'blocked');

  // a arrives late.
  service.ingest(value(t, 'a', 10, { idempotencyKey: `${t}:a` }));
  state = service.getState(t, 'main');
  assert.equal(state.status, 'blocked'); // still waiting for b
  assert.ok(state.missingDependencies.includes('b'));

  // b arrives even later -> everything converges.
  service.ingest(value(t, 'b', 5, { idempotencyKey: `${t}:b` }));
  state = service.getState(t, 'main');
  assert.equal(state.status, 'completed');
  assert.equal(stepOf(state, 'total').value, 15);
  assert.equal(state.missingDependencies.length, 0);

  close();
});

test('re-computation is deterministic regardless of ingest order', () => {
  const { service: s1, close: c1 } = newService();
  const { service: s2, close: c2 } = newService();
  const t = 'task-det';

  const a = value(t, 'a', 3, { idempotencyKey: `${t}:a` });
  const b = value(t, 'b', 4, { idempotencyKey: `${t}:b` });
  const c = productStep(t, 'c', ['a', 'b'], 1);

  // Forward order.
  s1.ingest(a);
  s1.ingest(b);
  s1.ingest(c);
  // Reverse order.
  s2.ingest(c);
  s2.ingest(b);
  s2.ingest(a);

  const st1 = s1.getState(t, 'main');
  const st2 = s2.getState(t, 'main');
  // Compare the meaningful, order-independent projection (status + value).
  // contributingEventIds legitimately differ because ingest order differs.
  const project = (st: typeof st1) =>
    st.steps.map((s) => ({ stepKey: s.stepKey, status: s.status, value: s.value }));
  assert.deepEqual(project(st1), project(st2));
  assert.equal(st1.status, st2.status);
  assert.equal(stepOf(st1, 'c').value, 12);

  c1();
  c2();
});
