import { openDatabase } from './db.js';
import { buildApp } from './app.js';

/**
 * Process entrypoint. Uses a file-backed SQLite database so state survives
 * restarts; state is always recomputed from the persisted event log on read.
 */
const PORT = Number(process.env.PORT ?? 3000);
const HOST = process.env.HOST ?? '127.0.0.1';
const DB_FILE = process.env.DB_FILE ?? 'data/events.db';

const db = openDatabase(DB_FILE);
const app = buildApp(db);

app
  .listen({ port: PORT, host: HOST })
  .then(() => {
    // eslint-disable-next-line no-console
    console.log(`task-event-replay listening on http://${HOST}:${PORT} (db: ${DB_FILE})`);
  })
  .catch((err) => {
    // eslint-disable-next-line no-console
    console.error(err);
    process.exit(1);
  });

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => {
    app.close().finally(() => {
      db.close();
      process.exit(0);
    });
  });
}
