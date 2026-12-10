/**
 * Postgres settings tuned for a 128MB isolate and chunked, replicated storage.
 * - small buffers: the isolate cap covers WASM heap + JS heap + chunk cache
 * - small WAL footprint, no recycling/zero-fill: less storage and less to replicate
 * - no full-page images: they exist to repair torn pages, and pages here are never torn (a page
 *   never spans a 64KB chunk, every chunk is written whole in a transaction, and replication,
 *   journal replay and restores all move whole chunks of one consistent version). Without them a
 *   random-row update writes ~10% fewer rows and later reads of its pages ~70% fewer.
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
  "full_page_writes=off",
];

/** PGlite's main module minimum memory after build/build-wasm.mjs patching. */
export const INITIAL_MEMORY = 32 * 1024 * 1024;
