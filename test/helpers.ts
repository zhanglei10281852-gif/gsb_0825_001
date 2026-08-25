import { openDatabase } from '../src/db.js';
import { Repository } from '../src/repository.js';
import { ReplayService } from '../src/service.js';
import type { EventInput } from '../src/types.js';

/** Builds a fresh in-memory service for isolated tests. */
export function newService(): { service: ReplayService; repo: Repository; close: () => void } {
  const db = openDatabase(':memory:');
  const repo = new Repository(db);
  const service = new ReplayService(repo);
  return { service, repo, close: () => db.close() };
}

let seq = 0;

/** Convenience builder for a STEP_RESULT event with sensible defaults. */
export function result(
  taskId: string,
  stepKey: string,
  compute: EventInput['payload'] extends undefined ? never : NonNullable<EventInput['payload']>['compute'],
  opts: Partial<EventInput> = {},
): EventInput {
  const s = opts.sourceSeq ?? ++seq;
  return {
    taskId,
    stepKey,
    eventType: 'STEP_RESULT',
    sourceService: opts.sourceService ?? 'svc',
    sourceSeq: s,
    eventTime: opts.eventTime ?? 1_700_000_000_000 + s * 1000,
    idempotencyKey: opts.idempotencyKey ?? `${taskId}:${stepKey}:${opts.sourceService ?? 'svc'}:${s}`,
    causalDeps: opts.causalDeps ?? [],
    payload: { compute },
  };
}

export function value(
  taskId: string,
  stepKey: string,
  v: number,
  opts: Partial<EventInput> = {},
): EventInput {
  return result(taskId, stepKey, { kind: 'value', value: v }, opts);
}

export function failed(
  taskId: string,
  stepKey: string,
  reason: string,
  opts: Partial<EventInput> = {},
): EventInput {
  const s = opts.sourceSeq ?? ++seq;
  return {
    taskId,
    stepKey,
    eventType: 'STEP_FAILED',
    sourceService: opts.sourceService ?? 'svc',
    sourceSeq: s,
    eventTime: opts.eventTime ?? 1_700_000_000_000 + s * 1000,
    idempotencyKey: opts.idempotencyKey ?? `${taskId}:${stepKey}:${opts.sourceService ?? 'svc'}:${s}`,
    causalDeps: opts.causalDeps ?? [],
    payload: { reason },
  };
}

export function stepOf(state: { steps: Array<{ stepKey: string }> }, key: string) {
  return (state.steps as any[]).find((s) => s.stepKey === key);
}
