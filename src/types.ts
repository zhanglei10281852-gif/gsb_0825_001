/**
 * Domain model for the distributed task event replay service.
 *
 * Core principle: events are an immutable, append-only fact log. Task state is
 * NEVER stored as mutable data — it is always *recomputed* deterministically
 * from the log (plus, for replay branches, a set of overrides). This is what
 * makes late/out-of-order events converge and makes restart safe.
 */

/** Event kinds understood by the reducer. */
export type EventType = 'STEP_STARTED' | 'STEP_RESULT' | 'STEP_FAILED';

/**
 * How a step's result value is derived. A `value` step reports a literal fact.
 * The other kinds derive their value from the results of *other* steps, which
 * is what allows a replay override on an upstream step to recompute downstream.
 */
export type ComputeSpec =
  | { kind: 'value'; value: number }
  | { kind: 'sum'; of: string[] }
  | { kind: 'product'; of: string[] }
  | { kind: 'scale'; of: string; factor: number }
  | { kind: 'min'; of: string[] }
  | { kind: 'max'; of: string[] }
  /** Safe arithmetic over named dependency values, e.g. expr "a + b * 0.9". */
  | { kind: 'formula'; expr: string; vars: Record<string, string> };

/** The immutable, raw event as reported by a business service. */
export interface RawEvent {
  /** Server-assigned monotonic ingest sequence (also the storage primary key). */
  id: number;
  taskId: string;
  /** Logical step this event pertains to (e.g. "validate", "charge"). */
  stepKey: string;
  eventType: EventType;
  sourceService: string;
  /** Per-source ordering number as reported by that service. */
  sourceSeq: number;
  /** Source-reported event time in epoch milliseconds. */
  eventTime: number;
  /** Globally unique key used for deduplication / idempotency. */
  idempotencyKey: string;
  /** Step keys this event causally depends on (must resolve first). */
  causalDeps: string[];
  /** Result declaration + optional failure reason. */
  payload: EventPayload;
  /** Server wall-clock time the event was durably stored. */
  receivedAt: number;
}

export interface EventPayload {
  /** Present for STEP_RESULT: how to compute this step's value. */
  compute?: ComputeSpec;
  /** Present for STEP_FAILED: human-readable failure reason. */
  reason?: string;
}

/** Input shape accepted by the ingest API (server fields are assigned). */
export interface EventInput {
  taskId: string;
  stepKey: string;
  eventType: EventType;
  sourceService: string;
  sourceSeq: number;
  eventTime: number;
  idempotencyKey: string;
  causalDeps?: string[];
  payload?: EventPayload;
}

export type StepStatus =
  | 'pending' // declared but a required event/dep has not resolved yet
  | 'blocked' // depends on a step that has no resolving event (missing predecessor)
  | 'completed'
  | 'failed'
  | 'contradictory'; // conflicting results reported for the same step

export interface StepState {
  stepKey: string;
  status: StepStatus;
  /** Effective (canonical) result value once computed, else null. */
  value: number | null;
  /** The compute spec that was treated as canonical. */
  compute: ComputeSpec | null;
  causalDeps: string[];
  /** Ids of events that contributed to this step. */
  contributingEventIds: number[];
  /** Why the step is blocked/pending, if applicable. */
  blockReason?: string;
  /** True if this step's value came from a branch override. */
  overridden?: boolean;
}

export interface Contradiction {
  stepKey: string;
  /** Distinct conflicting declarations reported for the step. */
  variants: Array<{
    eventId: number;
    sourceService: string;
    sourceSeq: number;
    eventTime: number;
    eventType: EventType;
    declaration: string; // stable JSON of the compute spec / failure
  }>;
  /** Which event id was chosen as canonical, and why. */
  resolvedEventId: number;
  resolution: string;
}

export type TaskStatus =
  | 'empty'
  | 'in_progress'
  | 'blocked'
  | 'contradictory'
  | 'failed'
  | 'completed';

/** A fully recomputed view of a task on a given branch. */
export interface TaskState {
  taskId: string;
  branchId: string;
  status: TaskStatus;
  steps: StepState[];
  contradictions: Contradiction[];
  /** Missing step keys that are blocking progress. */
  missingDependencies: string[];
  /** Number of raw events considered. */
  eventCount: number;
}

export interface Branch {
  id: string;
  taskId: string;
  /** Branch this one derives from ("main" for the base execution). */
  parentBranchId: string;
  /** The step the branch was forked from (informational). */
  forkStepKey: string | null;
  label: string;
  /** stepKey -> overridden result value applied on this branch only. */
  overrides: Record<string, number>;
  createdAt: number;
}

export const MAIN_BRANCH = 'main';
