import { randomUUID } from 'node:crypto';
import type { Repository, AppendResult } from './repository.js';
import { reduce } from './reducer.js';
import {
  MAIN_BRANCH,
  type Branch,
  type EventInput,
  type RawEvent,
  type StepState,
  type TaskState,
} from './types.js';

export interface IngestResult {
  event: RawEvent;
  duplicate: boolean;
  /** Recomputed main-branch state after ingest (convergent view). */
  state: TaskState;
}

export interface TimelineEntry {
  id: number;
  stepKey: string;
  eventType: RawEvent['eventType'];
  sourceService: string;
  sourceSeq: number;
  eventTime: number;
  receivedAt: number;
  idempotencyKey: string;
  causalDeps: string[];
  /** True if this event's declaration was NOT chosen as canonical. */
  superseded: boolean;
}

export interface StepDiff {
  stepKey: string;
  baseStatus: string | null;
  branchStatus: string | null;
  baseValue: number | null;
  branchValue: number | null;
  changed: boolean;
  overridden: boolean;
}

export interface BranchDiff {
  taskId: string;
  baseBranchId: string;
  branchId: string;
  overrides: Record<string, number>;
  steps: StepDiff[];
  changedStepKeys: string[];
}

/**
 * Application service: the only place that coordinates the immutable log, the
 * deterministic reducer, and replay branches. It holds no derived state of its
 * own — every state read recomputes from the log so results always converge.
 */
export class ReplayService {
  constructor(private readonly repo: Repository) {}

  /** Idempotently records an event and returns the converged main-branch state. */
  ingest(input: EventInput): IngestResult {
    validateEventInput(input);
    const result: AppendResult = this.repo.appendEvent(input);
    const state = this.getState(input.taskId, MAIN_BRANCH);
    return { event: result.event, duplicate: !result.inserted, state };
  }

  /** Ingests a batch atomically; each event is still individually idempotent. */
  ingestBatch(inputs: EventInput[]): IngestResult[] {
    for (const input of inputs) validateEventInput(input);
    return this.repo.transaction(() =>
      inputs.map((input) => {
        const result = this.repo.appendEvent(input);
        return { event: result.event, duplicate: !result.inserted };
      }),
    ).map((r) => ({
      ...r,
      state: this.getState(r.event.taskId, MAIN_BRANCH),
    }));
  }

  listTasks(): string[] {
    return this.repo.listTaskIds();
  }

  /** Raw immutable events for a task, ingest order. */
  rawEvents(taskId: string): RawEvent[] {
    return this.repo.listEvents(taskId);
  }

  /**
   * Recomputes the full task state for a branch. For non-main branches, all
   * overrides from the branch chain are layered on top of the base log.
   */
  getState(taskId: string, branchId: string): TaskState {
    const events = this.repo.listEvents(taskId);
    if (branchId === MAIN_BRANCH) {
      return reduce(taskId, events, { branchId: MAIN_BRANCH });
    }
    const overrides = this.resolveBranchOverrides(taskId, branchId);
    return reduce(taskId, events, { branchId, overrides });
  }

  /** Ordered execution timeline, annotated with which events were superseded. */
  timeline(taskId: string): TimelineEntry[] {
    const events = this.repo.listEvents(taskId);
    const state = reduce(taskId, events, { branchId: MAIN_BRANCH });

    // A resolving event is "canonical" if it was chosen for its step. Compute
    // the winning event id per step from the contradiction records + values.
    const canonicalByStep = new Map<string, number | null>();
    for (const c of state.contradictions) {
      canonicalByStep.set(c.stepKey, c.resolvedEventId);
    }

    return events
      .slice()
      .sort((a, b) => a.eventTime - b.eventTime || a.id - b.id)
      .map((ev) => {
        let superseded = false;
        if (
          (ev.eventType === 'STEP_RESULT' || ev.eventType === 'STEP_FAILED') &&
          canonicalByStep.has(ev.stepKey)
        ) {
          superseded = canonicalByStep.get(ev.stepKey) !== ev.id;
        }
        return {
          id: ev.id,
          stepKey: ev.stepKey,
          eventType: ev.eventType,
          sourceService: ev.sourceService,
          sourceSeq: ev.sourceSeq,
          eventTime: ev.eventTime,
          receivedAt: ev.receivedAt,
          idempotencyKey: ev.idempotencyKey,
          causalDeps: ev.causalDeps,
          superseded,
        };
      });
  }

  // -------------------------------------------------------------------------
  // Replay branches
  // -------------------------------------------------------------------------

  listBranches(taskId: string): Branch[] {
    const main: Branch = {
      id: MAIN_BRANCH,
      taskId,
      parentBranchId: '',
      forkStepKey: null,
      label: 'Original execution',
      overrides: {},
      createdAt: 0,
    };
    return [main, ...this.repo.listBranches(taskId)];
  }

  getBranch(branchId: string): Branch | undefined {
    if (branchId === MAIN_BRANCH) return undefined;
    return this.repo.getBranch(branchId);
  }

  /**
   * Creates an isolated replay branch that overrides a step's result value and
   * recomputes downstream. The branch may derive from main or from another
   * branch (inheriting that branch's overrides). Nothing in the base log or in
   * sibling branches is mutated — a branch is purely an override overlay.
   */
  createBranch(params: {
    taskId: string;
    forkStepKey: string;
    overrideValue: number;
    label?: string;
    parentBranchId?: string;
    branchId?: string;
  }): { branch: Branch; state: TaskState } {
    const parentBranchId = params.parentBranchId ?? MAIN_BRANCH;

    if (parentBranchId !== MAIN_BRANCH && !this.repo.getBranch(parentBranchId)) {
      throw new ServiceError(404, `parent branch "${parentBranchId}" not found`);
    }

    // Verify the fork step actually exists in the parent branch's state.
    const parentState = this.getState(params.taskId, parentBranchId);
    const forkStep = parentState.steps.find((s) => s.stepKey === params.forkStepKey);
    if (!forkStep) {
      throw new ServiceError(
        400,
        `step "${params.forkStepKey}" does not exist in branch "${parentBranchId}"`,
      );
    }

    // Inherit parent overrides, then apply this branch's override on top.
    const inherited = this.resolveBranchOverrides(params.taskId, parentBranchId);
    const overrides = { ...inherited, [params.forkStepKey]: params.overrideValue };

    const branch: Branch = {
      id: params.branchId ?? `br_${randomUUID()}`,
      taskId: params.taskId,
      parentBranchId,
      forkStepKey: params.forkStepKey,
      label: params.label ?? `Replay of ${params.forkStepKey}`,
      overrides,
      createdAt: Date.now(),
    };

    // Idempotent branch creation: if a caller-provided id already exists, reuse.
    const existing = branch.id ? this.repo.getBranch(branch.id) : undefined;
    if (!existing) this.repo.createBranch(branch);
    const stored = existing ?? branch;

    return { branch: stored, state: this.getState(params.taskId, stored.id) };
  }

  /** Diffs a branch against a base (defaults to main): status + value changes. */
  diff(taskId: string, branchId: string, baseBranchId = MAIN_BRANCH): BranchDiff {
    const branch = this.getState(taskId, branchId);
    const base = this.getState(taskId, baseBranchId);
    const branchObj = this.getBranch(branchId);

    const byKey = (steps: StepState[]) => new Map(steps.map((s) => [s.stepKey, s]));
    const baseMap = byKey(base.steps);
    const branchMap = byKey(branch.steps);
    const allKeys = new Set([...baseMap.keys(), ...branchMap.keys()]);

    const steps: StepDiff[] = [...allKeys]
      .sort()
      .map((stepKey) => {
        const b = baseMap.get(stepKey);
        const r = branchMap.get(stepKey);
        const changed =
          (b?.status ?? null) !== (r?.status ?? null) ||
          (b?.value ?? null) !== (r?.value ?? null);
        return {
          stepKey,
          baseStatus: b?.status ?? null,
          branchStatus: r?.status ?? null,
          baseValue: b?.value ?? null,
          branchValue: r?.value ?? null,
          changed,
          overridden: !!r?.overridden,
        };
      });

    return {
      taskId,
      baseBranchId,
      branchId,
      overrides: branchObj?.overrides ?? {},
      steps,
      changedStepKeys: steps.filter((s) => s.changed).map((s) => s.stepKey),
    };
  }

  /**
   * Walks the branch parent chain to main, merging overrides so that a child
   * branch inherits every ancestor override (child wins on conflicts).
   */
  private resolveBranchOverrides(
    taskId: string,
    branchId: string,
  ): Record<string, number> {
    if (branchId === MAIN_BRANCH) return {};
    const chain: Branch[] = [];
    let current: string | undefined = branchId;
    const seen = new Set<string>();
    while (current && current !== MAIN_BRANCH) {
      if (seen.has(current)) break; // guard against corrupt cycles
      seen.add(current);
      const b = this.repo.getBranch(current);
      if (!b) throw new ServiceError(404, `branch "${current}" not found`);
      if (b.taskId !== taskId) {
        throw new ServiceError(400, `branch "${current}" belongs to another task`);
      }
      chain.push(b);
      current = b.parentBranchId;
    }
    // Apply from root ancestor down to the target branch (target wins).
    const merged: Record<string, number> = {};
    for (const b of chain.reverse()) Object.assign(merged, b.overrides);
    return merged;
  }
}

export class ServiceError extends Error {
  constructor(
    public readonly statusCode: number,
    message: string,
  ) {
    super(message);
    this.name = 'ServiceError';
  }
}

const VALID_EVENT_TYPES = new Set(['STEP_STARTED', 'STEP_RESULT', 'STEP_FAILED']);

function validateEventInput(input: EventInput): void {
  const required: Array<[keyof EventInput, string]> = [
    ['taskId', 'string'],
    ['stepKey', 'string'],
    ['eventType', 'string'],
    ['sourceService', 'string'],
    ['sourceSeq', 'number'],
    ['eventTime', 'number'],
    ['idempotencyKey', 'string'],
  ];
  for (const [field, type] of required) {
    const v = input[field];
    if (typeof v !== type || (type === 'string' && v === '')) {
      throw new ServiceError(400, `invalid or missing field "${String(field)}"`);
    }
  }
  if (!VALID_EVENT_TYPES.has(input.eventType)) {
    throw new ServiceError(400, `unknown eventType "${input.eventType}"`);
  }
  if (input.causalDeps && !Array.isArray(input.causalDeps)) {
    throw new ServiceError(400, 'causalDeps must be an array of step keys');
  }
}
