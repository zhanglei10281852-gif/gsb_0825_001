import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { openDatabase } from './db.js';
import { Repository } from './repository.js';
import { ReplayService } from './service.js';
import type { EventInput } from './types.js';

/**
 * Loads examples/sample-events.json into the configured database and prints the
 * converged state plus a demo replay branch. Safe to run repeatedly — ingest is
 * idempotent, so re-seeding never duplicates events or state.
 */
const __dirname = dirname(fileURLToPath(import.meta.url));
const DB_FILE = process.env.DB_FILE ?? 'data/events.db';
const samplePath = join(__dirname, '..', 'examples', 'sample-events.json');

const events = JSON.parse(readFileSync(samplePath, 'utf8')) as EventInput[];

const db = openDatabase(DB_FILE);
const service = new ReplayService(new Repository(db));

const results = service.ingestBatch(events);
const duplicates = results.filter((r) => r.duplicate).length;

// eslint-disable-next-line no-console
console.log(`Seeded ${events.length} events (${duplicates} were duplicates / no-ops).`);

const taskId = events[0].taskId;
const state = service.getState(taskId, 'main');

// eslint-disable-next-line no-console
console.log(`\nConverged state for "${taskId}": status=${state.status}`);
for (const s of state.steps) {
  // eslint-disable-next-line no-console
  console.log(
    `  ${s.stepKey.padEnd(12)} ${s.status.padEnd(14)} value=${s.value ?? '-'}` +
      (s.blockReason ? `  (${s.blockReason})` : ''),
  );
}
if (state.contradictions.length) {
  // eslint-disable-next-line no-console
  console.log(`\nContradictions: ${state.contradictions.map((c) => c.stepKey).join(', ')}`);
}

// Demonstrate an isolated replay branch: what if the discount had been 80?
const { branch, state: branchState } = service.createBranch({
  taskId,
  forkStepKey: 'discount',
  overrideValue: 80,
  label: 'What if discount were 80?',
  branchId: 'br_demo_discount_80',
});
const diff = service.diff(taskId, branch.id);

// eslint-disable-next-line no-console
console.log(`\nReplay branch "${branch.id}" (${branch.label}) changed steps:`);
for (const d of diff.steps.filter((s) => s.changed)) {
  // eslint-disable-next-line no-console
  console.log(`  ${d.stepKey.padEnd(12)} ${d.baseValue} -> ${d.branchValue}`);
}
// eslint-disable-next-line no-console
console.log(`\nBranch task status: ${branchState.status}`);

db.close();
