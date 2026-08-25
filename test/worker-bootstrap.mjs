// Plain-JS bootstrap so worker_threads can start without a TypeScript loader
// already installed. It registers tsx's ESM loader, then hands off to the
// TypeScript worker entry. This is the tsx-supported way to run .ts in workers.
import { register } from 'tsx/esm/api';

register();

// Import via the file:// URL (Windows dynamic import rejects bare drive paths).
await import(new URL('./append-worker.ts', import.meta.url).href);
