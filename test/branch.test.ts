import { test } from 'node:test';
import assert from 'node:assert/strict';
import { newService, value, stepOf } from './helpers.js';
import type { EventInput } from '../src/types.js';

/** Sets up a small pipeline: base(10) -> mid = base*2 -> top = mid + 5. */
function seedPipeline(service: ReturnType<typeof newService>['service'], t: string) {
  service.ingest(value(t, 'base', 10, { idempotencyKey: `${t}:base` }));
  const mid: EventInput = {
    taskId: t,
    stepKey: 'mid',
    eventType: 'STEP_RESULT',
    sourceService: 'svc',
    sourceSeq: 2,
    eventTime: 1_700_000_002_000,
    idempotencyKey: `${t}:mid`,
    causalDeps: ['base'],
    payload: { compute: { kind: 'scale', of: 'base', factor: 2 } },
  };
  const top: EventInput = {
    taskId: t,
    stepKey: 'top',
    eventType: 'STEP_RESULT',
    sourceService: 'svc',
    sourceSeq: 3,
    eventTime: 1_700_000_003_000,
    idempotencyKey: `${t}:top`,
    causalDeps: ['mid'],
    payload: { compute: { kind: 'formula', expr: 'mid + 5', vars: { mid: 'mid' } } },
  };
  service.ingest(mid);
  service.ingest(top);
}

test('replay branch overrides a step and recomputes downstream, isolating base', () => {
  const { service, close } = newService();
  const t = 'task-branch';
  seedPipeline(service, t);

  const base = service.getState(t, 'main');
  assert.equal(stepOf(base, 'base').value, 10);
  assert.equal(stepOf(base, 'mid').value, 20);
  assert.equal(stepOf(base, 'top').value, 25);

  // Fork at "base", override to 100. mid and top must recompute.
  const { branch, state } = service.createBranch({
    taskId: t,
    forkStepKey: 'base',
    overrideValue: 100,
  });
  assert.equal(stepOf(state, 'base').value, 100);
  assert.equal(stepOf(state, 'base').overridden, true);
  assert.equal(stepOf(state, 'mid').value, 200);
  assert.equal(stepOf(state, 'top').value, 205);

  // The original (main) branch is untouched.
  const baseAfter = service.getState(t, 'main');
  assert.equal(stepOf(baseAfter, 'base').value, 10);
  assert.equal(stepOf(baseAfter, 'mid').value, 20);
  assert.equal(stepOf(baseAfter, 'top').value, 25);

  // Diff highlights exactly the changed steps.
  const diff = service.diff(t, branch.id);
  assert.deepEqual(diff.changedStepKeys.sort(), ['base', 'mid', 'top']);

  close();
});

test('sibling branches are mutually isolated', () => {
  const { service, close } = newService();
  const t = 'task-siblings';
  seedPipeline(service, t);

  const b1 = service.createBranch({ taskId: t, forkStepKey: 'base', overrideValue: 30 });
  const b2 = service.createBranch({ taskId: t, forkStepKey: 'base', overrideValue: 50 });

  assert.equal(stepOf(b1.state, 'mid').value, 60);
  assert.equal(stepOf(b2.state, 'mid').value, 100);

  // Re-reading each branch is stable and independent.
  assert.equal(stepOf(service.getState(t, b1.branch.id), 'top').value, 65);
  assert.equal(stepOf(service.getState(t, b2.branch.id), 'top').value, 105);
  // Main still original.
  assert.equal(stepOf(service.getState(t, 'main'), 'top').value, 25);

  close();
});

test('branches can be derived from other branches, inheriting overrides', () => {
  const { service, close } = newService();
  const t = 'task-derive';
  seedPipeline(service, t);

  // Branch 1 overrides base -> 100.
  const b1 = service.createBranch({ taskId: t, forkStepKey: 'base', overrideValue: 100 });
  // Branch 2 derives from branch 1 and additionally overrides mid -> 7.
  const b2 = service.createBranch({
    taskId: t,
    forkStepKey: 'mid',
    overrideValue: 7,
    parentBranchId: b1.branch.id,
  });

  const s2 = service.getState(t, b2.branch.id);
  // base inherited from b1 (100), mid overridden (7), top recomputed (7 + 5 = 12).
  assert.equal(stepOf(s2, 'base').value, 100);
  assert.equal(stepOf(s2, 'mid').value, 7);
  assert.equal(stepOf(s2, 'top').value, 12);

  // Parent branch b1 is unaffected by the child's mid override.
  const s1 = service.getState(t, b1.branch.id);
  assert.equal(stepOf(s1, 'mid').value, 200);
  assert.equal(stepOf(s1, 'top').value, 205);

  // Diff b2 against b1 shows only mid + top changed (base equal on both).
  const diff = service.diff(t, b2.branch.id, b1.branch.id);
  assert.deepEqual(diff.changedStepKeys.sort(), ['mid', 'top']);

  close();
});

test('creating a branch with an existing id is idempotent', () => {
  const { service, close } = newService();
  const t = 'task-branch-idem';
  seedPipeline(service, t);

  const first = service.createBranch({
    taskId: t,
    forkStepKey: 'base',
    overrideValue: 42,
    branchId: 'fixed-branch',
  });
  const second = service.createBranch({
    taskId: t,
    forkStepKey: 'base',
    overrideValue: 999, // ignored: branch already exists
    branchId: 'fixed-branch',
  });

  assert.equal(first.branch.id, second.branch.id);
  assert.equal(service.listBranches(t).filter((b) => b.id === 'fixed-branch').length, 1);
  // Original override preserved.
  assert.equal(stepOf(service.getState(t, 'fixed-branch'), 'base').value, 42);

  close();
});
