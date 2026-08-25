import Fastify, { type FastifyInstance } from 'fastify';
import type Database from 'better-sqlite3';
import { Repository } from './repository.js';
import { ReplayService, ServiceError } from './service.js';
import type { EventInput } from './types.js';

/**
 * Builds the Fastify app around a given database handle. Kept separate from the
 * process entrypoint so tests can spin up an in-memory instance.
 */
export function buildApp(db: Database.Database): FastifyInstance {
  const repo = new Repository(db);
  const service = new ReplayService(repo);
  const app = Fastify({ logger: false });

  app.setErrorHandler((err, _req, reply) => {
    if (err instanceof ServiceError) {
      reply.status(err.statusCode).send({ error: err.message });
      return;
    }
    reply.status(500).send({ error: err.message });
  });

  app.get('/health', async () => ({ status: 'ok' }));

  // --- Ingest -------------------------------------------------------------

  // Accepts a single event or an array of events. Idempotent by design.
  app.post('/events', async (req, reply) => {
    const body = req.body as EventInput | EventInput[];
    if (Array.isArray(body)) {
      const results = service.ingestBatch(body);
      reply.status(201).send({
        ingested: results.length,
        duplicates: results.filter((r) => r.duplicate).length,
        results: results.map((r) => ({ id: r.event.id, duplicate: r.duplicate })),
      });
      return;
    }
    const result = service.ingest(body);
    reply.status(result.duplicate ? 200 : 201).send({
      event: result.event,
      duplicate: result.duplicate,
      state: result.state,
    });
  });

  // --- Task queries -------------------------------------------------------

  app.get('/tasks', async () => ({ tasks: service.listTasks() }));

  app.get('/tasks/:taskId/events', async (req) => {
    const { taskId } = req.params as { taskId: string };
    return { taskId, events: service.rawEvents(taskId) };
  });

  app.get('/tasks/:taskId/timeline', async (req) => {
    const { taskId } = req.params as { taskId: string };
    return { taskId, timeline: service.timeline(taskId) };
  });

  // Current state / blocking reasons / contradictions. `?branch=` selects a
  // replay branch (defaults to the original execution, "main").
  app.get('/tasks/:taskId/state', async (req) => {
    const { taskId } = req.params as { taskId: string };
    const { branch } = req.query as { branch?: string };
    return service.getState(taskId, branch ?? 'main');
  });

  app.get('/tasks/:taskId/blocked', async (req) => {
    const { taskId } = req.params as { taskId: string };
    const { branch } = req.query as { branch?: string };
    const state = service.getState(taskId, branch ?? 'main');
    return {
      taskId,
      branchId: state.branchId,
      status: state.status,
      missingDependencies: state.missingDependencies,
      blockedSteps: state.steps
        .filter((s) => s.status === 'blocked' || s.status === 'pending')
        .map((s) => ({ stepKey: s.stepKey, status: s.status, reason: s.blockReason })),
    };
  });

  app.get('/tasks/:taskId/contradictions', async (req) => {
    const { taskId } = req.params as { taskId: string };
    const state = service.getState(taskId, 'main');
    return { taskId, contradictions: state.contradictions };
  });

  // --- Replay branches ----------------------------------------------------

  app.get('/tasks/:taskId/branches', async (req) => {
    const { taskId } = req.params as { taskId: string };
    return { taskId, branches: service.listBranches(taskId) };
  });

  // Create an isolated what-if branch overriding one step's result.
  app.post('/tasks/:taskId/branches', async (req, reply) => {
    const { taskId } = req.params as { taskId: string };
    const body = req.body as {
      forkStepKey: string;
      overrideValue: number;
      label?: string;
      parentBranchId?: string;
      branchId?: string;
    };
    if (typeof body?.forkStepKey !== 'string' || typeof body?.overrideValue !== 'number') {
      throw new ServiceError(400, 'forkStepKey (string) and overrideValue (number) are required');
    }
    const { branch, state } = service.createBranch({ taskId, ...body });
    reply.status(201).send({ branch, state });
  });

  app.get('/tasks/:taskId/branches/:branchId/state', async (req) => {
    const { taskId, branchId } = req.params as { taskId: string; branchId: string };
    return service.getState(taskId, branchId);
  });

  // Diff a branch against a base branch (defaults to main).
  app.get('/tasks/:taskId/branches/:branchId/diff', async (req) => {
    const { taskId, branchId } = req.params as { taskId: string; branchId: string };
    const { base } = req.query as { base?: string };
    return service.diff(taskId, branchId, base ?? 'main');
  });

  return app;
}
