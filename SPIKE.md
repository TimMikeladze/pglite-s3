# Spike: stock PGlite inside a Cloudflare Durable Object

Date: 2026-12-09 · PGlite 0.6.3 (PostgreSQL 19.0) · Wrangler/workerd local

## Result: works, with two build-time patches and no fork

| Check | Result |
|---|---|
| Boot in DO (workerd) | ✅ ~1.0–1.6s cold boot |
| Bundle | 19.1 MB raw / **6.9 MB gzip** (paid limit 10 MB) |
| WASM heap, stock | 128 MB at boot (191 MB with default shared_buffers) ❌ over DO cap |
| WASM heap, patched | **32 MB boot, ~46 MB** after 100k rows + index (79 MB DB) ✅ |

## Blocker 1: runtime WASM compilation
Workers disallow `new WebAssembly.Module(bytes)`. PGlite hits it in two places:
- Emscripten `addFunction` thunks (signatures used: `pi`, `ipi`, `ppi`, `ppp`)
- Postgres shared libraries (`*.so` side modules, 26 inside `pglite.data`, plus extension tarballs)

Fix: `spike/build-wasm.mjs` precompiles every such blob at build time (Wrangler `CompiledWasm`),
and `spike/src/wasm-shim.ts` swaps `WebAssembly.Module/compile/instantiate` to return the
precompiled module by content hash (FNV-1a + length). Unknown blobs throw a clear error.

## Blocker 2: 128 MB memory floor
`pglite.wasm` declares its imported memory with `min=2048` pages (128 MB). `initialMemory` below
that fails with a LinkError. `tools/patch-wasm-memory.mjs` rewrites the import's minimum (we use
512 pages = 32 MB); memory still grows on demand up to 2 GB. Plus tuned conf:
`shared_buffers=8MB, work_mem=2MB, maintenance_work_mem=8MB, wal_buffers=1MB`.

## Consequence for the design
The default in-memory filesystem keeps the whole data dir in the isolate (79 MB DB → 79 MB of
JS memory). With a ~46 MB WASM heap, the 128 MB cap leaves room for only tens of MB of data.
Large DBs therefore require the DO-storage-backed filesystem (`BaseFilesystem` is a sync,
Node-style fd API: open/read/write at offset → maps directly to DO SQLite `storage.sql`).

## Not yet verified
- Real Cloudflare deploy (local workerd does not enforce the 128 MB cap)
- Extensions (pgvector etc.) through the shim
- DO SQLite storage throughput for 8 KB page reads/writes
