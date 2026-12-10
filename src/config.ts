/**
 * Postgres settings tuned for a 128MB isolate and chunked, replicated storage.
 * - small buffers: the isolate cap covers WASM heap + JS heap + chunk cache
 * - small WAL footprint, no recycling/zero-fill: less storage and less to replicate
 */
export const DEFAULT_POSTGRESQL_CONF = [
  "shared_buffers=8MB",
  "work_mem=2MB",
  "maintenance_work_mem=16MB",
  "wal_buffers=1MB",
  "temp_buffers=1MB",
  "max_wal_size=64MB",
  "min_wal_size=32MB",
  "wal_recycle=off",
  "wal_init_zero=off",
  "checkpoint_timeout=5min",
];

/** PGlite's main module minimum memory after build/build-wasm.mjs patching. */
export const INITIAL_MEMORY = 32 * 1024 * 1024;
