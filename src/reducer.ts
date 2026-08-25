import type {
  Contradiction,
  ComputeSpec,
  RawEvent,
  StepState,
  StepStatus,
  TaskState,
  TaskStatus,
} from './types.js';

/**
 * The deterministic reducer: given the immutable event log for one task (plus
 * optional per-branch overrides), it rebuilds the full task state from scratch.
 *
 * Determinism is essential: the same log always yields the same state, which is
 * why late/out-of-order events converge (they just change the input set) and
 * why a crash + restart cannot produce duplicate or divergent state — we never
 * persist derived state, we recompute it.
 */
export interface ReduceOptions {
  branchId: string;
  /** stepKey -> value that replaces the computed/declared result for a step. */
  overrides?: Record<string, number>;
}

export function reduce(
  taskId: string,
  events: RawEvent[],
  options: ReduceOptions,
): TaskState {
  const overrides = options.overrides ?? {};

  // 1. Collect the universe of steps: those with events, those referenced as a
  //    dependency, and those targeted by an override.
  const stepEvents = new Map<string, RawEvent[]>();
  for (const ev of events) {
    if (!stepEvents.has(ev.stepKey)) stepEvents.set(ev.stepKey, []);
    stepEvents.get(ev.stepKey)!.push(ev);
  }

  const allStepKeys = new Set<string>(stepEvents.keys());
  for (const ev of events) {
    for (const dep of ev.causalDeps) allStepKeys.add(dep);
    const cs = canonicalCompute(ev);
    if (cs) for (const dep of computeDeps(cs)) allStepKeys.add(dep);
  }
  for (const key of Object.keys(overrides)) allStepKeys.add(key);

  // 2. Resolve each step's canonical declaration + detect contradictions.
  const declarations = new Map<string, StepDeclaration>();
  const contradictions: Contradiction[] = [];
  for (const stepKey of allStepKeys) {
    const evs = stepEvents.get(stepKey) ?? [];
    const decl = resolveDeclaration(stepKey, evs);
    declarations.set(stepKey, decl);
    if (decl.contradiction) contradictions.push(decl.contradiction);
  }

  // 3. Compute dependency edges (causal deps + compute-spec references).
  const deps = new Map<string, Set<string>>();
  for (const stepKey of allStepKeys) {
    const set = new Set<string>();
    const decl = declarations.get(stepKey)!;
    for (const d of decl.causalDeps) set.add(d);
    if (decl.canonicalCompute) {
      for (const d of computeDeps(decl.canonicalCompute)) set.add(d);
    }
    set.delete(stepKey); // ignore accidental self-reference
    deps.set(stepKey, set);
  }

  // 4. Topological order (Kahn); nodes in a cycle are reported separately.
  const { order, cyclic } = topoSort(allStepKeys, deps);

  // 5. Evaluate steps in dependency order.
  const states = new Map<string, StepState>();

  const evalStep = (stepKey: string): StepState => {
    const decl = declarations.get(stepKey)!;
    const depKeys = [...(deps.get(stepKey) ?? [])];

    const base: StepState = {
      stepKey,
      status: 'pending',
      value: null,
      compute: decl.canonicalCompute,
      causalDeps: decl.causalDeps,
      contributingEventIds: decl.contributingEventIds,
    };

    // Overrides win outright — this is the replay lever. The step becomes a
    // completed fact regardless of its own (possibly missing) events, which is
    // what lets downstream steps recompute against the replaced value.
    if (Object.prototype.hasOwnProperty.call(overrides, stepKey)) {
      return {
        ...base,
        status: 'completed',
        value: overrides[stepKey],
        overridden: true,
      };
    }

    if (cyclic.has(stepKey)) {
      return { ...base, status: 'blocked', blockReason: 'cyclic dependency' };
    }

    // A step referenced only as a dependency, with no events at all, is a
    // missing predecessor that blocks whatever needs it.
    if (decl.kind === 'missing') {
      return {
        ...base,
        status: 'blocked',
        blockReason: 'no events reported for this step yet',
      };
    }

    // Inspect the resolved status of dependencies to propagate blocking.
    for (const dk of depKeys) {
      const ds = states.get(dk);
      if (!ds) continue; // should not happen given topo order
      if (ds.status === 'blocked') {
        return {
          ...base,
          status: 'blocked',
          blockReason: `dependency "${dk}" is blocked`,
        };
      }
      if (ds.status === 'failed') {
        return {
          ...base,
          status: 'blocked',
          blockReason: `dependency "${dk}" failed`,
        };
      }
      if (ds.status === 'pending') {
        return {
          ...base,
          status: 'pending',
          blockReason: `waiting for dependency "${dk}"`,
        };
      }
    }

    if (decl.kind === 'failed') {
      return {
        ...base,
        status: 'failed',
        blockReason: decl.failureReason,
      };
    }

    if (decl.kind === 'started') {
      return {
        ...base,
        status: 'pending',
        blockReason: 'step started but no result reported yet',
      };
    }

    // decl.kind === 'result' — compute the value from dependency values.
    const spec = decl.canonicalCompute!;
    const depValues: Record<string, number> = {};
    for (const dk of computeDeps(spec)) {
      const ds = states.get(dk);
      if (!ds || ds.value === null) {
        return {
          ...base,
          status: 'pending',
          blockReason: `cannot compute: value of "${dk}" is unavailable`,
        };
      }
      depValues[dk] = ds.value;
    }

    let value: number;
    try {
      value = evaluateCompute(spec, depValues);
    } catch (err) {
      return {
        ...base,
        status: 'blocked',
        blockReason: `compute error: ${(err as Error).message}`,
      };
    }

    const status: StepStatus = decl.contradiction ? 'contradictory' : 'completed';
    return { ...base, status, value };
  };

  for (const stepKey of order) states.set(stepKey, evalStep(stepKey));
  // Any node dropped by the cycle detector still needs a state entry.
  for (const stepKey of allStepKeys) {
    if (!states.has(stepKey)) states.set(stepKey, evalStep(stepKey));
  }

  const steps = [...states.values()].sort((a, b) =>
    a.stepKey < b.stepKey ? -1 : a.stepKey > b.stepKey ? 1 : 0,
  );

  const missingDependencies = steps
    .filter((s) => s.status === 'blocked' && declarations.get(s.stepKey)!.kind === 'missing')
    .map((s) => s.stepKey);

  return {
    taskId,
    branchId: options.branchId,
    status: deriveTaskStatus(steps, events.length),
    steps,
    contradictions,
    missingDependencies,
    eventCount: events.length,
  };
}

// ---------------------------------------------------------------------------
// Declaration resolution
// ---------------------------------------------------------------------------

interface StepDeclaration {
  kind: 'result' | 'failed' | 'started' | 'missing';
  canonicalCompute: ComputeSpec | null;
  failureReason?: string;
  causalDeps: string[];
  contributingEventIds: number[];
  contradiction?: Contradiction;
}

/**
 * Chooses the canonical declaration for a step and flags contradictions.
 *
 * Multiple *distinct* resolving declarations (different compute specs, or a
 * result competing with a failure) are a contradiction. We still pick one
 * canonical winner deterministically so downstream steps remain explainable:
 * latest eventTime wins, tie-broken by higher sourceSeq, then higher ingest id.
 */
function resolveDeclaration(stepKey: string, evs: RawEvent[]): StepDeclaration {
  if (evs.length === 0) {
    return { kind: 'missing', canonicalCompute: null, causalDeps: [], contributingEventIds: [] };
  }

  const causalDeps = unionCausalDeps(evs);
  const contributingEventIds = evs.map((e) => e.id).sort((a, b) => a - b);

  const resolving = evs.filter(
    (e) => e.eventType === 'STEP_RESULT' || e.eventType === 'STEP_FAILED',
  );

  if (resolving.length === 0) {
    // Only STEP_STARTED events so far.
    return { kind: 'started', canonicalCompute: null, causalDeps, contributingEventIds };
  }

  // Group by distinct declaration content to detect genuine disagreement.
  const distinct = new Map<string, RawEvent[]>();
  for (const e of resolving) {
    const key = declarationString(e);
    if (!distinct.has(key)) distinct.set(key, []);
    distinct.get(key)!.push(e);
  }

  const canonical = [...resolving].sort(compareEventPriority)[0];

  let contradiction: Contradiction | undefined;
  if (distinct.size > 1) {
    contradiction = {
      stepKey,
      variants: resolving
        .slice()
        .sort(compareEventPriority)
        .map((e) => ({
          eventId: e.id,
          sourceService: e.sourceService,
          sourceSeq: e.sourceSeq,
          eventTime: e.eventTime,
          eventType: e.eventType,
          declaration: declarationString(e),
        })),
      resolvedEventId: canonical.id,
      resolution:
        'latest eventTime wins (order-independent tie-break: higher sourceSeq, then sourceService, then idempotencyKey)',
    };
  }

  if (canonical.eventType === 'STEP_FAILED') {
    return {
      kind: 'failed',
      canonicalCompute: null,
      failureReason: canonical.payload.reason ?? 'step failed',
      causalDeps,
      contributingEventIds,
      contradiction,
    };
  }

  return {
    kind: 'result',
    canonicalCompute: canonical.payload.compute ?? { kind: 'value', value: 0 },
    causalDeps,
    contributingEventIds,
    contradiction,
  };
}

function unionCausalDeps(evs: RawEvent[]): string[] {
  const set = new Set<string>();
  for (const e of evs) for (const d of e.causalDeps) set.add(d);
  return [...set].sort();
}

/** Stable content signature of a resolving event's declaration. */
function declarationString(e: RawEvent): string {
  if (e.eventType === 'STEP_FAILED') {
    return JSON.stringify({ t: 'FAILED', reason: e.payload.reason ?? '' });
  }
  return JSON.stringify({ t: 'RESULT', compute: stableCompute(e.payload.compute) });
}

function stableCompute(cs: ComputeSpec | undefined): unknown {
  if (!cs) return { kind: 'value', value: 0 };
  switch (cs.kind) {
    case 'value':
      return { kind: 'value', value: cs.value };
    case 'scale':
      return { kind: 'scale', of: cs.of, factor: cs.factor };
    case 'formula':
      return { kind: 'formula', expr: cs.expr, vars: sortedRecord(cs.vars) };
    default:
      return { kind: cs.kind, of: [...cs.of].sort() };
  }
}

function sortedRecord(r: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const k of Object.keys(r).sort()) out[k] = r[k];
  return out;
}

/**
 * Sort so the canonical (winning) event is first.
 *
 * The tie-breakers MUST be order-independent so the same set of events
 * converges to the same canonical value regardless of arrival order. We
 * therefore never use the storage ingest id (which depends on arrival order);
 * we fall back to the event's own intrinsic fields, ending on idempotencyKey,
 * which is globally unique and thus guarantees a total order.
 */
function compareEventPriority(a: RawEvent, b: RawEvent): number {
  if (a.eventTime !== b.eventTime) return b.eventTime - a.eventTime;
  if (a.sourceSeq !== b.sourceSeq) return b.sourceSeq - a.sourceSeq;
  if (a.sourceService !== b.sourceService) {
    return a.sourceService < b.sourceService ? -1 : 1;
  }
  if (a.idempotencyKey !== b.idempotencyKey) {
    return a.idempotencyKey < b.idempotencyKey ? -1 : 1;
  }
  return 0;
}

function canonicalCompute(ev: RawEvent): ComputeSpec | null {
  return ev.eventType === 'STEP_RESULT' ? ev.payload.compute ?? null : null;
}

// ---------------------------------------------------------------------------
// Compute spec evaluation
// ---------------------------------------------------------------------------

export function computeDeps(cs: ComputeSpec): string[] {
  switch (cs.kind) {
    case 'value':
      return [];
    case 'scale':
      return [cs.of];
    case 'formula':
      return [...new Set(Object.values(cs.vars))];
    default:
      return [...new Set(cs.of)];
  }
}

function evaluateCompute(cs: ComputeSpec, vals: Record<string, number>): number {
  switch (cs.kind) {
    case 'value':
      return cs.value;
    case 'sum':
      return cs.of.reduce((acc, k) => acc + vals[k], 0);
    case 'product':
      return cs.of.reduce((acc, k) => acc * vals[k], 1);
    case 'scale':
      return vals[cs.of] * cs.factor;
    case 'min':
      return Math.min(...cs.of.map((k) => vals[k]));
    case 'max':
      return Math.max(...cs.of.map((k) => vals[k]));
    case 'formula': {
      const scope: Record<string, number> = {};
      for (const [name, stepKey] of Object.entries(cs.vars)) scope[name] = vals[stepKey];
      return evaluateExpression(cs.expr, scope);
    }
  }
}

// ---------------------------------------------------------------------------
// Safe arithmetic expression evaluator (no eval): + - * / and parentheses.
// ---------------------------------------------------------------------------

export function evaluateExpression(expr: string, scope: Record<string, number>): number {
  const tokens = tokenize(expr);
  const parser = new ExprParser(tokens, scope);
  const value = parser.parseExpression();
  parser.expectEnd();
  return value;
}

type Token =
  | { t: 'num'; v: number }
  | { t: 'id'; v: string }
  | { t: 'op'; v: '+' | '-' | '*' | '/' }
  | { t: 'lparen' }
  | { t: 'rparen' };

function tokenize(expr: string): Token[] {
  const tokens: Token[] = [];
  let i = 0;
  while (i < expr.length) {
    const c = expr[i];
    if (c === ' ' || c === '\t') {
      i++;
      continue;
    }
    if (c === '+' || c === '-' || c === '*' || c === '/') {
      tokens.push({ t: 'op', v: c });
      i++;
      continue;
    }
    if (c === '(') {
      tokens.push({ t: 'lparen' });
      i++;
      continue;
    }
    if (c === ')') {
      tokens.push({ t: 'rparen' });
      i++;
      continue;
    }
    if (/[0-9.]/.test(c)) {
      let num = '';
      while (i < expr.length && /[0-9.]/.test(expr[i])) num += expr[i++];
      tokens.push({ t: 'num', v: Number(num) });
      continue;
    }
    if (/[a-zA-Z_]/.test(c)) {
      let id = '';
      while (i < expr.length && /[a-zA-Z0-9_]/.test(expr[i])) id += expr[i++];
      tokens.push({ t: 'id', v: id });
      continue;
    }
    throw new Error(`unexpected character "${c}" in expression`);
  }
  return tokens;
}

class ExprParser {
  private pos = 0;
  constructor(
    private readonly tokens: Token[],
    private readonly scope: Record<string, number>,
  ) {}

  // expression := term (('+' | '-') term)*
  parseExpression(): number {
    let value = this.parseTerm();
    while (this.peekOp('+') || this.peekOp('-')) {
      const op = (this.tokens[this.pos] as { v: '+' | '-' }).v;
      this.pos++;
      const rhs = this.parseTerm();
      value = op === '+' ? value + rhs : value - rhs;
    }
    return value;
  }

  // term := factor (('*' | '/') factor)*
  private parseTerm(): number {
    let value = this.parseFactor();
    while (this.peekOp('*') || this.peekOp('/')) {
      const op = (this.tokens[this.pos] as { v: '*' | '/' }).v;
      this.pos++;
      const rhs = this.parseFactor();
      value = op === '*' ? value * rhs : value / rhs;
    }
    return value;
  }

  // factor := number | identifier | '(' expression ')' | '-' factor
  private parseFactor(): number {
    const tok = this.tokens[this.pos];
    if (!tok) throw new Error('unexpected end of expression');
    if (tok.t === 'op' && tok.v === '-') {
      this.pos++;
      return -this.parseFactor();
    }
    if (tok.t === 'num') {
      this.pos++;
      return tok.v;
    }
    if (tok.t === 'id') {
      this.pos++;
      if (!(tok.v in this.scope)) throw new Error(`unknown variable "${tok.v}"`);
      return this.scope[tok.v];
    }
    if (tok.t === 'lparen') {
      this.pos++;
      const value = this.parseExpression();
      const close = this.tokens[this.pos];
      if (!close || close.t !== 'rparen') throw new Error('missing ")"');
      this.pos++;
      return value;
    }
    throw new Error('invalid expression');
  }

  private peekOp(op: '+' | '-' | '*' | '/'): boolean {
    const tok = this.tokens[this.pos];
    return !!tok && tok.t === 'op' && tok.v === op;
  }

  expectEnd(): void {
    if (this.pos !== this.tokens.length) throw new Error('trailing tokens in expression');
  }
}

// ---------------------------------------------------------------------------
// Topological sort (Kahn's algorithm) with cycle detection
// ---------------------------------------------------------------------------

function topoSort(
  nodes: Set<string>,
  deps: Map<string, Set<string>>,
): { order: string[]; cyclic: Set<string> } {
  const indegree = new Map<string, number>();
  const dependents = new Map<string, string[]>();
  for (const n of nodes) {
    indegree.set(n, 0);
    dependents.set(n, []);
  }
  for (const [node, ds] of deps) {
    for (const d of ds) {
      if (!nodes.has(d)) continue;
      indegree.set(node, (indegree.get(node) ?? 0) + 1);
      dependents.get(d)!.push(node);
    }
  }

  // Process in a stable (sorted) order for deterministic output.
  const queue = [...nodes].filter((n) => (indegree.get(n) ?? 0) === 0).sort();
  const order: string[] = [];
  while (queue.length) {
    const n = queue.shift()!;
    order.push(n);
    for (const dep of dependents.get(n)!.sort()) {
      indegree.set(dep, (indegree.get(dep) ?? 0) - 1);
      if (indegree.get(dep) === 0) {
        queue.push(dep);
        queue.sort();
      }
    }
  }

  const cyclic = new Set<string>();
  for (const n of nodes) if (!order.includes(n)) cyclic.add(n);
  return { order, cyclic };
}

// ---------------------------------------------------------------------------
// Task-level status
// ---------------------------------------------------------------------------

function deriveTaskStatus(steps: StepState[], eventCount: number): TaskStatus {
  if (eventCount === 0 && steps.length === 0) return 'empty';
  if (steps.some((s) => s.status === 'contradictory')) return 'contradictory';
  if (steps.some((s) => s.status === 'failed')) return 'failed';
  if (steps.some((s) => s.status === 'blocked')) return 'blocked';
  if (steps.some((s) => s.status === 'pending')) return 'in_progress';
  return 'completed';
}
