import { test } from 'node:test';
import assert from 'node:assert/strict';
import { openDatabase } from '../src/db.js';
import { buildApp } from '../src/app.js';

/** End-to-end HTTP tests using Fastify's inject (no real socket needed). */
test('HTTP API: ingest, query state, branch and diff', async () => {
  const db = openDatabase(':memory:');
  const app = buildApp(db);
  const t = 'http-task';

  // Ingest a small pipeline out of order.
  const top = await app.inject({
    method: 'POST',
    url: '/events',
    payload: {
      taskId: t,
      stepKey: 'top',
      eventType: 'STEP_RESULT',
      sourceService: 'svc',
      sourceSeq: 3,
      eventTime: 1_700_000_003_000,
      idempotencyKey: `${t}:top`,
      causalDeps: ['mid'],
      payload: { compute: { kind: 'scale', of: 'mid', factor: 2 } },
    },
  });
  assert.equal(top.statusCode, 201);
  assert.equal(top.json().state.status, 'blocked');

  await app.inject({
    method: 'POST',
    url: '/events',
    payload: {
      taskId: t,
      stepKey: 'mid',
      eventType: 'STEP_RESULT',
      sourceService: 'svc',
      sourceSeq: 2,
      eventTime: 1_700_000_002_000,
      idempotencyKey: `${t}:mid`,
      causalDeps: ['base'],
      payload: { compute: { kind: 'value', value: 0 } },
    },
  });
  // mid overwrites value once base present? Use base pipeline instead:
  const baseRes = await app.inject({
    method: 'POST',
    url: '/events',
    payload: {
      taskId: t,
      stepKey: 'base',
      eventType: 'STEP_RESULT',
      sourceService: 'svc',
      sourceSeq: 1,
      eventTime: 1_700_000_001_000,
      idempotencyKey: `${t}:base`,
      payload: { compute: { kind: 'value', value: 5 } },
    },
  });
  assert.equal(baseRes.statusCode, 201);

  // Duplicate ingest -> 200 + duplicate flag.
  const dup = await app.inject({
    method: 'POST',
    url: '/events',
    payload: {
      taskId: t,
      stepKey: 'base',
      eventType: 'STEP_RESULT',
      sourceService: 'svc',
      sourceSeq: 1,
      eventTime: 1_700_000_001_000,
      idempotencyKey: `${t}:base`,
      payload: { compute: { kind: 'value', value: 5 } },
    },
  });
  assert.equal(dup.statusCode, 200);
  assert.equal(dup.json().duplicate, true);

  // State query. mid was defined as value 0 above (its own compute), so top = 0.
  const state = await app.inject({ method: 'GET', url: `/tasks/${t}/state` });
  assert.equal(state.statusCode, 200);
  assert.equal(state.json().status, 'completed');

  // Timeline + blocked + contradictions endpoints respond.
  assert.equal((await app.inject({ method: 'GET', url: `/tasks/${t}/timeline` })).statusCode, 200);
  assert.equal((await app.inject({ method: 'GET', url: `/tasks/${t}/blocked` })).statusCode, 200);
  assert.equal(
    (await app.inject({ method: 'GET', url: `/tasks/${t}/contradictions` })).statusCode,
    200,
  );

  // Create a replay branch overriding base -> 100.
  const branchRes = await app.inject({
    method: 'POST',
    url: `/tasks/${t}/branches`,
    payload: { forkStepKey: 'base', overrideValue: 100, branchId: 'b-http' },
  });
  assert.equal(branchRes.statusCode, 201);
  const branchId = branchRes.json().branch.id;

  // Branch state reflects override; main untouched.
  const branchState = await app.inject({
    method: 'GET',
    url: `/tasks/${t}/branches/${branchId}/state`,
  });
  const baseStep = branchState.json().steps.find((s: any) => s.stepKey === 'base');
  assert.equal(baseStep.value, 100);
  assert.equal(baseStep.overridden, true);

  const mainState = await app.inject({ method: 'GET', url: `/tasks/${t}/state` });
  assert.equal(mainState.json().steps.find((s: any) => s.stepKey === 'base').value, 5);

  // Diff endpoint.
  const diff = await app.inject({ method: 'GET', url: `/tasks/${t}/branches/${branchId}/diff` });
  assert.equal(diff.statusCode, 200);
  assert.ok(diff.json().changedStepKeys.includes('base'));

  await app.close();
  db.close();
});

test('HTTP API: invalid event is rejected with 400', async () => {
  const db = openDatabase(':memory:');
  const app = buildApp(db);
  const res = await app.inject({
    method: 'POST',
    url: '/events',
    payload: { taskId: 'x', stepKey: 'a', eventType: 'BOGUS', sourceService: 's', sourceSeq: 1, eventTime: 1, idempotencyKey: 'k' },
  });
  assert.equal(res.statusCode, 400);
  await app.close();
  db.close();
});
