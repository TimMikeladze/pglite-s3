# pglite-s3

Multi-tenant Postgres on Cloudflare: one [PGlite](https://pglite.dev) database per Durable Object, data
paged from Durable Object storage, continuously replicated to R2 or any S3-compatible bucket.
Apps on Vercel (or anywhere) talk to it over HTTP, with a Drizzle adapter.

```
Vercel / any app ──HTTP──▶ Worker (auth, routing) ──RPC──▶ Durable Object "tenant:acme"
                                                              PGlite (Postgres 19, WASM)
                                                              DOStorageFS ── DO SQLite (primary, durable)
                                                                   │  alarms, short slices
                                                                   ▼
                                                              R2 / S3: base + delta packs, fenced HEAD
```

## What you get

- **Real Postgres per tenant.** PGlite 0.6.3 (PostgreSQL 19) with pgvector, pg_trgm, uuid-ossp, citext, hstore,
  ltree, fuzzystrmatch, btree_gin/gist, unaccent, tablefunc, intarray, cube, earthdistance.
- **Large databases.** PGDATA is stored as 64KB chunks in the object's SQLite storage and paged through a
  16MB cache, so the WASM heap stays around 40MB regardless of database size (tested: 500MB database →
  38MB heap; idle index lookups ~20ms, full scan of 1.8M rows ~1.8s in local workerd). Chunks are
  zstd-compressed at rest (~4× on typical row data, no measurable query cost), so the 10GB Durable
  Object limit holds roughly 40GB of that kind of data. See `STORAGE-EXPERIMENTS.md`.
- **Durable commits.** A query's response is released only after its writes are persisted to Durable Object
  storage (all dirty chunks are flushed in one transaction, so storage always holds a crash-consistent image).
- **Continuous backup to R2/S3.** Changes ship ~2s after commit as compressed, immutable packs; periodic base
  snapshots compact the chain. If an object's local storage is lost, the next request restores it from the
  bucket automatically (tested: wipe → restore → identical checksum).
- **Branching.** Fork any tenant, now or at any version still in its history, in a few object writes
  regardless of size: the fork points at the parent's packs instead of copying them. Use it for preview
  environments, risky migrations, or recovering from a bad write.
- **Fencing.** HEAD is written with conditional writes (`If-Match`). A new owner bumps the epoch; a stale or
  zombie writer can never commit, and its objects are namespaced so it cannot overwrite live data.
- **Stock PGlite, no fork.** A build step precompiles every WASM blob PGlite would compile at runtime (Workers
  forbid that) and lowers the 128MB memory floor baked into `pglite.wasm` to 32MB.

## Setup

```bash
npm install
npm run build:wasm                 # generates src/wasm/generated (re-run after upgrading PGlite)
cd example
npx wrangler r2 bucket create pglite-s3
npx wrangler secret put PGLITE_TOKEN
npx wrangler deploy
```

Requires Workers Paid (bundle is ~7.3MB gzipped; free plan limit is 3MB). Local dev: `npm run dev`
(uses `example/.dev.vars`, token `dev-token`).

Pick extensions at build time to trim the bundle:
`node build/build-wasm.mjs --extensions=vector,pg_trgm` (pgcrypto works too but adds ~1MB).

### Configuration (`example/wrangler.jsonc` vars / secrets)

| Var | Default | |
|---|---|---|
| `PGLITE_TOKEN` | — | Bearer token for the HTTP API (secret) |
| `BUCKET` (R2 binding) | — | Replication target. Or set `S3_ENDPOINT`, `S3_BUCKET`, `S3_REGION`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` |
| `PGLITE_PREFIX` | `tenants` | Object key prefix; each tenant lives under `<prefix>/<tenant>/` |
| `PGLITE_REPLICATION_DELAY_MS` | `2000` | Batch window before shipping. Each ship costs ~2–3 R2/S3 writes, so a tenant writing nonstop costs ~1–1.5 writes/s |
| `PGLITE_REPLICATION_SLICE_MS` | `300` | Max time per replication alarm (queries wait while an alarm runs) |
| `PGLITE_EXTENSIONS` | all bundled | Extensions to load at boot |
| `PGLITE_CACHE_MB` | `16` | Chunk cache |
| `PGLITE_COMPRESSION` | `zstd` | Chunk compression at rest: `zstd` or `none`. Safe to change any time; each chunk records its encoding |
| `PGLITE_POSTGRESQL_CONF` | — | Extra `postgresql.conf` lines, comma-separated |

Without a bucket configured, databases live only in Durable Object storage (still durable, no off-site copy).

## Using it from Vercel

```ts
import { createClient } from "pglite-s3/client";
import { drizzleTenant, migrateTenant } from "pglite-s3/client/drizzle";
import * as schema from "./schema";

const client = createClient({ url: process.env.PGLITE_URL!, token: process.env.PGLITE_TOKEN! });

export function dbFor(tenantId: string) {
  return drizzleTenant(client.tenant(tenantId), { schema });
}

// per-tenant migrations (drizzle-kit output), applied atomically
await migrateTenant(dbFor("acme"), client.tenant("acme"), { migrationsFolder: "./drizzle" });

const rows = await dbFor("acme").select().from(schema.users);
```

Plain SQL: `client.tenant("acme").query("select * from t where id = $1", [1])`, `.exec(sql)`,
`.transaction([{ sql, params }, ...])` (atomic, one round trip), `.status()`, `.replicate({ base })`,
`.destroy()`, `.fork(to, { at })`, `.history()`, `.detach()`. Requests time out after 60s by default
(`createClient({ timeoutMs })`).

The client is published as compiled ESM (`npm run build:client`, run automatically on install from git), so
Next.js on Vercel can import it without `transpilePackages`.

Values come back the way node-postgres + Drizzle expect: ints/floats/bools/JSON/arrays parsed; timestamps,
dates, `int8`, `numeric` and `bytea` as Postgres text.

### HTTP API

All routes need `Authorization: Bearer <token>`; tenant ids match `[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}`.

Two kinds of token:

- `PGLITE_TOKEN` can call every route for every tenant.
- A tenant token, `await tenantToken(PGLITE_TOKEN, "acme")` from `pglite-s3/client`, can call only `query`,
  `exec`, `transaction`, `status` and `history`, and only for `acme` (401 for other tenants, 403 for other
  routes). It is an HMAC of the tenant id, so nothing is stored, and rotating `PGLITE_TOKEN` revokes all of
  them. Use it for code you trust less than your backend, such as an edge function or a per-customer job.

| Route | Body | Returns |
|---|---|---|
| `POST /v1/tenants/:t/query` | `{ sql, params?, rowMode? }` | `{ rows, fields, affectedRows }` |
| `POST /v1/tenants/:t/exec` | `{ sql }` (multi-statement) | `QueryResult[]` |
| `POST /v1/tenants/:t/transaction` | `{ statements: [{ sql, params? }], rowMode? }` | `QueryResult[]` |
| `GET /v1/tenants/:t/status` | | sizes, heap, cache stats, replication state |
| `POST /v1/tenants/:t/replicate` | `{ base? }` | ship now (optionally a full base) |
| `POST /v1/tenants/:t/gc` | `{ minAgeMs? }` | delete unreferenced objects |
| `POST /v1/tenants/:t/reset-from-remote` | | discard local state, restore from bucket |
| `POST /v1/tenants/:t/destroy` | `{ confirm: "<tenant>" }` | delete the tenant locally and in the bucket (409 while forks depend on it) |
| `POST /v1/tenants/:t/fork` | `{ to, at? }` | `{ tenant, from, version }`; 409 if `to` exists |
| `GET /v1/tenants/:t/history` | | versions you can fork from, and live forks |

Errors: `{ error: { message, code?, detail?, hint?, position?, fenced? } }` — 400 SQL error, 401, 404,
409 fenced, 500.

Other Workers can skip HTTP and call the Durable Object over RPC: `tenantStub(env, id).query(id, sql, params)`.

## How it works

**Filesystem** (`src/fs/do-storage-fs.ts`). PGlite's `BaseFilesystem` hook is a synchronous Node-style fd
API; Durable Object SQLite is synchronous too. Files are `fs_node` rows; content is `fs_chunk(fid, idx, ver,
data)` with 64KB chunks keyed by a stable file id (renames are free; truncation either re-keys or writes
tombstones so restores can't resurrect data). All-zero chunks are stored empty. Writes go to an LRU cache and
are flushed in a single transaction after each query (and mid-query past 8MB dirty), which keeps on-disk state
crash-consistent and preserves Postgres's WAL-before-data ordering.

**Robustness details.** Open file handles follow renames and writes to unlinked files are discarded (no
orphaned chunks). A first `initdb` that was interrupted is detected and redone. If the bucket is unreachable
at startup the tenant keeps serving from local storage and replication retries; only an *empty* object
(which must restore) fails. A conditional HEAD write whose response was lost is re-checked, so client
retries never cause a false fence. A fenced writer closes its open cut so it stops paying copy-on-write.

**Branching** (`forkDatabase` in `src/replication/replicator.ts`).

```ts
const main = client.tenant("acme");
const preview = await main.fork("acme-pr-142");              // current state
const { versions } = await main.history();                   // [{ hi, kind, at }, ...]
const before = await main.fork("acme-before-import", { at: versions[3].hi });
```

A fork is a new HEAD under its own prefix that lists the parent's base and delta packs up to the chosen
version. Nothing is copied; the fork's Durable Object restores from those packs on its first query and
writes its own changes under its own prefix. To keep the shared packs alive, the fork writes a pin into
every database it borrows from (`<parent>/pins/<fork>.json`, grandparents included for a fork of a fork),
and every deletion path honors pins. A fork detaches on its first full snapshot (`detach()`, or automatically
when its deltas outgrow the base), which drops its pins. Pins whose fork no longer needs them (it detached or
was destroyed, but cleanup failed; or it died while being created) are pruned automatically, so a failed
cleanup never blocks garbage collection or destroy for good.

Forking "now" waits only for writes acknowledged before the call, so it finishes under constant write load.
Forking a cold tenant, or at an earlier version, reads HEAD only and does not load the database. Destroying a fork releases its
pins; destroying a tenant that still has forks is refused.

Point-in-time forks can use any version in `history()`: the base and every delta since. History is trimmed
when a new base is taken (when deltas grow past the base's size), so how far back you can go depends on
write volume.

**Replication** (`src/replication/`). Each flush stamps chunks with a version counter. A *cut* freezes
`(lo, hi]`; chunks overwritten while a cut is being shipped are first copied aside (copy-on-write), so a cut is
a consistent image even though it streams out over many alarms. Layout per tenant:

```
<prefix>/<tenant>/HEAD                     commit point, conditional writes, epoch
<prefix>/<tenant>/b/<hi>-<writer>/*.pack   base snapshot
<prefix>/<tenant>/d/<hi>-<writer>/*.pack   deltas
<prefix>/<tenant>/n/<hi>-<writer>.json.gz  node table
```

Restore = base + deltas keeping the highest version per chunk (order-independent, so packs download in
parallel) + newest node table, then Postgres crash recovery. The node table is re-uploaded only when file
structure changes, not on every delta. A new base is taken when deltas outgrow the base; superseded objects are deleted after commit.

**Workers compatibility** (`build/build-wasm.mjs`, `src/wasm/shim.ts`). Emscripten builds tiny thunk
modules at runtime and Postgres `dlopen`s `.so` side modules; both are precompiled at build time and served by
content hash through a `WebAssembly.Module/compile/instantiate` shim. Extension bundles are unpacked into
PGlite's filesystem during startup. `pglite.wasm`'s imported memory minimum is patched from 2048 to 512 pages.

## Limits and caveats

- One writer per tenant (by design: the Durable Object). Many tenants scale out independently.
- 10GB of *compressed* data per tenant (the Durable Object limit). Typical row data compresses ~4×;
  vectors and already-compressed blobs barely compress. Going past it needs tiering to R2, which is
  designed and proven feasible but not built (`STORAGE-EXPERIMENTS.md`).
- No interactive transactions over HTTP (Drizzle's `pg-proxy` has none either); use `transaction([...])`.
- A Durable Object does not serve requests while an alarm runs, so replication runs in short slices; while a
  large base snapshot ships, queries can wait up to ~one slice (~0.3–1s locally). Writes are slower while a
  cut is open because overwritten chunks are copied aside.
- Replication lag is ~2s by default. Losing Durable Object storage *and* the last second of changes is the
  worst case; committed data is durable in Durable Object storage before the response is sent.
- Restore time grows with database size (500MB-class databases: seconds to tens of seconds). That
  includes a fork's first query, which restores the shared data into the new object.
- Point-in-time history only reaches back to the last full snapshot.
- Cold boot ~1–2s per tenant (WASM instantiate + Postgres startup); objects stay warm between requests.
- Verified in local workerd (wrangler dev), Bun, and against an S3 emulator (moto). Not yet verified on a
  real Cloudflare deploy — in particular, local workerd does not enforce the 128MB isolate limit.

## Tests

```bash
bun test test/fs-model.test.ts test/fs.test.ts test/replication.test.ts   # unit + PGlite integration
moto_server -p 5055 & bun test test/s3.test.ts                            # S3 path (skips if no emulator)
npm run dev & bun test test/e2e-client.test.ts                            # full stack in workerd (skips if not running)
```
