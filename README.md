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
  zstd-compressed at rest (~4× on typical row data, no measurable query cost).
- **Past 10GB.** With a bucket configured, R2/S3 holds every chunk and the Durable Object holds only the
  working set. Past a local watermark (8GB by default) the coldest data is dropped locally; a read that
  needs it fails inside Postgres, the chunks are fetched with range requests, and the statement runs
  again. The size of a tenant is bounded by the bucket, not by the 10GB Durable Object limit.
- **Durable commits.** A query's response is released only after its WAL is persisted to Durable Object
  storage, in one SQLite transaction, so storage always holds a crash-consistent image.
- **Continuous backup to R2/S3.** Changes ship ~2s after commit as compressed, immutable packs; periodic base
  snapshots compact the chain. If an object's local storage is lost, the next request restores it from the
  bucket automatically (tested: wipe → restore → identical checksum).
- **Branching.** Fork any tenant, now or at any version still in its history, in a few object writes
  regardless of size: the fork points at the parent's packs instead of copying them, and its first query
  pulls only the data it reads. Use it for preview environments, risky migrations, or recovering from a
  bad write.
- **Fencing.** HEAD is written with conditional writes (`If-Match`). A new owner bumps the epoch; a stale or
  zombie writer can never commit, and its objects are namespaced so it cannot overwrite live data.
- **Cloudflare or AWS.** On Cloudflare each tenant is a Durable Object. On AWS each tenant gets a
  Lambda MicroVM (or shares a Bun process on ECS/EC2); commits are durable in an S3 Express One Zone
  journal before they are acknowledged, so hosts need no durable disk. Same API, same client.
- **Stock PGlite, no fork.** A build step precompiles every WASM blob PGlite would compile at runtime (Workers
  forbid that) and lowers the 128MB memory floor baked into `pglite.wasm` to 32MB.

## Setup

```bash
bun install
bun run deploy
```

`bun run deploy` (`scripts/deploy-cloudflare.sh`) builds the WASM (`src/wasm/generated`), logs in to
wrangler if needed, creates the R2 bucket from `example/wrangler.jsonc` if it is missing, and deploys.
On the first deploy it generates `PGLITE_TOKEN`, uploads it as a secret and prints it once; later
deploys keep the existing one. `PGLITE_TOKEN=... bun run deploy` sets or rotates it. Extra args go to
`wrangler deploy`, e.g. `bun run deploy --dry-run` to check the bundle without uploading.

Requires Workers Paid (bundle is ~7.3MB gzipped; free plan limit is 3MB).

### Running locally

In workerd (same runtime as the deploy, Durable Objects and R2 emulated under `example/.wrangler/`):

```bash
bun install
cp example/.dev.vars.example example/.dev.vars   # PGLITE_TOKEN=dev-token
bun run dev                                      # build:wasm, then wrangler dev on :8787
```

Pass a port if 8787 is taken: `bun run build:wasm && cd example && bunx wrangler dev --port 8790`.

Or as a plain Bun process (the AWS host), no Cloudflare tooling:

```bash
bun run build:wasm
PORT=8080 PGLITE_TOKEN=dev-token PGLITE_DATA_DIR=./.data bun src/node/main.ts host
```

Without `PGLITE_DATA_DIR` tenants live in memory and are gone on exit. Add the `S3_*` vars to
replicate to a bucket ([RustFS](https://github.com/rustfs/rustfs) works locally).

Or in Docker. `docker-compose.yml` runs the Bun host with [RustFS](https://github.com/rustfs/rustfs) as
the bucket, so you get replication and restore locally:

```bash
docker compose up --build             # API on :8080, RustFS console on :9001 (rustfsadmin / rustfsadmin)
PORT=8793 docker compose up --build   # if 8080 is taken
```

`PGLITE_TOKEN` defaults to `dev-token`. Tenants are kept in the `pglite-data` volume and shipped to the
`pglite-s3` bucket; delete the volume and the next request restores them from RustFS.

Just the host, no bucket:

```bash
docker build -t pglite-s3 .
docker run -p 8080:8080 -e PGLITE_TOKEN=dev-token -v pglite-data:/data pglite-s3
```

Then, on 8787 for `wrangler dev` or 8080 for the Bun host and Docker:

```bash
curl -X POST localhost:8787/v1/tenants/acme/query \
  -H 'authorization: Bearer dev-token' -H 'content-type: application/json' \
  -d '{"sql":"select 1 as one"}'
# {"rows":[{"one":1}],"fields":[{"name":"one","dataTypeID":23}],"affectedRows":0}
```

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
| `PGLITE_TIERING` | on with zstd | `on`/`off`. Range-readable packs + location indexes: lazy restores and forks, eviction past the watermark. Default follows compression (tiered packs skip gzip, so uncompressed chunks would ship ~8× larger) |
| `PGLITE_LOCAL_MAX_MB` | `8192` | Local storage high watermark; eviction brings it down to 75%. Keep it under the 10GB Durable Object limit |
| `PGLITE_LAZY_RESTORE` | `on` | Restore from location indexes and fetch data on first read. `off` downloads everything up front |
| `PGLITE_PREFETCH` | `off` | After a lazy restore or fork, keep pulling data in the background while idle and under half the watermark |

Without a bucket configured, databases live only in Durable Object storage (still durable, no off-site copy).

## Running on AWS

The tenant logic lives in a runtime-neutral engine (`src/engine/tenant-engine.ts`); the Durable
Object and a Bun host (`src/node/`) are thin adapters around it. What AWS lacks is a disk that is
durable *and* attached to exactly one instance, so the AWS host adds a **commit journal**: after
each flush, the changes are appended to `<prefix>/<tenant>/j/` in S3 before the response goes out.

- *Append mode* (S3 Express One Zone): records are appended with `WriteOffsetBytes`, which only
  succeeds when the offset equals the object's size, a compare-and-swap. A new host reads the
  log to its end and appends a seal; any older host's next append fails, so it can never
  acknowledge another write. *Objects mode* does the same on any S3 with one object per record
  and `If-None-Match`.
- Concurrent requests share appends (group commit). Snapshots still ship in the background; the
  journal is trimmed behind them. Taking a tenant over is: claim HEAD (so the old host can no
  longer publish snapshots), lazy restore of the last snapshot, replay of the journal tail one
  segment at a time, seal. An append whose response was lost is recognized on retry (frames
  carry the writer id), so it never fences the host that made it.
- A **router** (`bun src/node/main.ts router`) keeps a tenant → host registry in S3 and starts one
  host per tenant on demand: a Lambda MicroVM on AWS (idle VMs suspend and cost storage only), or
  a local process. Dead, expired (MicroVMs live 8 hours) or fenced hosts are replaced.

Setup, IAM and the MicroVM image: `deploy/aws/README.md`.

For a single host without MicroVMs, `bun run deploy:aws` builds the root `Dockerfile` for ARM and runs it on
one EC2 instance (t4g.small) with Caddy in front for HTTPS, about $18/month, or $6.50–8 on a spot t4g.micro. `bun run deploy:aws:fargate` runs
it as one Fargate task behind a load balancer instead, about $65–70/month. Both keep the journal in S3
(`PGLITE_JOURNAL=objects`), create what they need on first run and roll out a new image when re-run. Details
and prices: `deploy/aws/README.md`.

On Fly.io, `bun run deploy:fly` runs the same host on one Machine that suspends when idle, with a volume and a
Tigris bucket for the journal. You pay for the Machine only while it runs ($3.69/month if it never sleeps):
`deploy/fly/README.md`.

| Var (host) | Default | |
|---|---|---|
| `PGLITE_JOURNAL` | — | `append` (S3 Express One Zone) or `objects` (any S3). Unset: local storage must be durable |
| `S3_BUCKET` / `S3_JOURNAL_BUCKET` | — | Snapshots bucket / journal bucket (defaults to the first). With `S3_ENDPOINT`, any S3-compatible API |
| `PGLITE_DATA_DIR` | in memory | Local SQLite files. Optional with a journal |
| `PGLITE_HOST_TENANT` | — | Serve one tenant only (set by the router per MicroVM) |
| `PGLITE_IDLE_EXIT_MS` | — | Exit when idle; the router starts a new host on the next request |
| `S3_VIRTUAL_HOSTED` | on for `*.tigris.dev` | `1`: bucket as a subdomain, `0`: as a path. Without `S3_ENDPOINT`, `AWS_ENDPOINT_URL_S3` and `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` are used (what `fly storage create` sets) |
| `PGLITE_TENANT_IDLE_MS` | `60000` | Close a tenant's Postgres after this long without requests (`0`: never). Ships pending changes first. Needs `PGLITE_DATA_DIR` or a journal to reopen from; in-memory tenants without one, and one-tenant hosts (MicroVMs), stay open |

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

### Vectors (pgvector)

pgvector 0.8.7 is bundled on every host: `vector`, `halfvec`, `sparsevec`, `bit`, HNSW and IVFFlat indexes.
Indexes are ordinary relation files, so they replicate, restore, fork and tier like the rest of the database.

```ts
import { pgTable, integer, text, vector, index } from "drizzle-orm/pg-core";
import { cosineDistance } from "drizzle-orm";

export const docs = pgTable("docs", {
  id: integer("id").primaryKey(),
  body: text("body").notNull(),
  emb: vector("emb", { dimensions: 384 }),
}, (t) => [index("docs_emb").using("hnsw", t.emb.op("vector_cosine_ops"))]);

// the migration needs `create extension if not exists vector;` before the table
const near = await db.select({ id: docs.id, d: cosineDistance(docs.emb, q) })
  .from(docs).orderBy(cosineDistance(docs.emb, q)).limit(10);
```

Plain SQL takes a JS array (or `Float32Array`) for a `vector` or `halfvec` parameter:
`t.query("select id from docs order by emb <=> $1 limit 10", [q])`. A `sparsevec` parameter goes as text,
`'{1:0.5,7:1}/1000'`. Results come back as pgvector text (`"[1,0,0]"`), the same as node-postgres; Drizzle's
`vector` column turns it into `number[]`.

Size the index against memory. Defaults are tuned for the 128MB Durable Object: `maintenance_work_mem=16MB`,
`shared_buffers=8MB`, a 16MB chunk cache. Two things happen when a tenant outgrows them:

- **Index builds.** An HNSW graph that doesn't fit `maintenance_work_mem` is built on disk: 20,000 rows
  took 346s instead of 12s. pgvector logs `hnsw graph no longer fits into maintenance_work_mem after 7980 tuples`
  for 384-d vectors at 16MB. Raise it for the one statement in a batch; `set local` reverts at commit:

  ```ts
  await t.transaction([
    { sql: "set local maintenance_work_mem = '64MB'" },
    { sql: "create index docs_emb on docs using hnsw (emb vector_cosine_ops)" },
  ]);
  ```

  A plain `set` sticks: a tenant is one long-lived session.
- **Queries and inserts.** Once the index is bigger than `shared_buffers` plus the chunk cache, every
  search pages it through the cache. On the Bun host raise `PGLITE_CACHE_MB` or
  `PGLITE_POSTGRESQL_CONF=shared_buffers=64MB` (both are per tenant, so multiply by open tenants).

Measured with random 384-d vectors, cosine HNSW (m=16, ef_construction=64), in-process on an M-series Mac
(`DOStorageFS` + `bun:sqlite`). Build time:

| Rows | `maintenance_work_mem` | Build |
|---|---|---|
| 5,000 | 16MB (default) | 2.2s |
| 10,000 | 16MB | 23.6s |
| 20,000 | 16MB | 346s |
| 20,000 | 64MB | 11–13s |
| 50,000 | 128MB | 31.4s |

Search and insert at 20,000 rows (39MB index, 32MB table):

| Caches | KNN (k=10) | Insert one row |
|---|---|---|
| defaults | 33ms | 47ms |
| `PGLITE_CACHE_MB=96` | 3.0ms | 7.8ms |
| `shared_buffers=64MB` | 1.1ms | 4.2ms |

At 5,000 rows with defaults: 1.5ms KNN, 4.8ms insert.

In local workerd over HTTP: 5,000 rows build in 2.8s and search in 7ms; 20,000 rows with `set local
maintenance_work_mem = '64MB'` build in 14.6s and search in 180ms with default caches. Local workerd doesn't
enforce the 128MB isolate limit, so I haven't verified how far past ~10k rows × 384-d a deployed Durable
Object gets before it runs out of memory. `halfvec` stores 2 bytes per dimension instead of 4. Builds are also bounded by the
5-minute `cpu_ms` limit in `example/wrangler.jsonc`.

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
| `POST /v1/tenants/:t/replicate` | `{ base?, detach? }` | ship now; `base` takes a new base snapshot, `detach` also copies data still owned by the parent (forks) |
| `POST /v1/tenants/:t/evict` | `{ bytes? }` | drop cold data locally now (default: all that is eligible); the server also does this on its own |
| `POST /v1/tenants/:t/gc` | `{ minAgeMs? }` | delete unreferenced objects |
| `POST /v1/tenants/:t/reset-from-remote` | | discard local state, restore from bucket |
| `POST /v1/tenants/:t/destroy` | `{ confirm: "<tenant>" }` | delete the tenant locally and in the bucket (409 while forks depend on it) |
| `POST /v1/tenants/:t/fork` | `{ to, at? }` | `{ tenant, from, version }`; 409 if `to` exists |
| `GET /v1/tenants/:t/history` | | versions you can fork from, and live forks |

Errors: `{ error: { message, code?, detail?, hint?, position?, fenced? } }` — 400 SQL error, 401, 404,
409 fenced, 500.

Other Workers can skip HTTP and call the Durable Object over RPC: `tenantStub(env, id).query(id, sql, params)`.

## How it works, in pictures

Six short animations, each stepping through one part of the system in plain language. They are
generated by `bun docs/diagrams/build.ts`.

![Your app sends a query through a front door to each customer's own database server, which saves it and backs it up to cloud storage](docs/diagrams/1-overview.svg)

![How a change is saved: the change log is stored before your app hears done; table blocks are saved together later](docs/diagrams/2-commit-path.svg)

![How backups work: recent changes are gathered, uploaded as one new file, and the file list is updated](docs/diagrams/3-replication.svg)

![Databases bigger than the server: unused blocks live only in cloud storage and are downloaded when a query needs them](docs/diagrams/4-tiering.svg)

![How it runs on AWS: every change goes into a log in S3 first, so a crashed server is replaced without losing anything](docs/diagrams/5-aws.svg)

![Copying a database instantly: the copy points at the original's backup files instead of duplicating them](docs/diagrams/6-branching.svg)

## How it works

**Filesystem** (`src/fs/do-storage-fs.ts`). PGlite's `BaseFilesystem` hook is a synchronous Node-style fd
API; Durable Object SQLite is synchronous too. Files are `fs_node` rows; content is `fs_chunk(fid, idx, ver,
data)` with 64KB chunks keyed by a stable file id (renames are free; truncation either re-keys or writes
tombstones so restores can't resurrect data). All-zero chunks are stored empty. Writes go to an LRU cache and
are flushed in single transactions, which keeps on-disk state crash-consistent. The sync after each query
persists the WAL; data pages Postgres writes back wait in the cache (coalescing) until a checkpoint, 8MB of
dirty data, a metadata operation or a replication cut, which is safe because Postgres writes WAL before the
pages it covers and redoes them after a crash. A commit therefore costs one SQLite row, the unit Cloudflare
bills writes in (see [COSTS.md](COSTS.md)). Pages can't tear (a page never spans a chunk and chunks are
written whole), so full-page images are off. There is no index on `ver` (it would double every write);
an incremental cut reads the chunks written since the last one, tracked in memory, and only the first
cut after a restart or restore scans the table.

**Tiering** (`src/tiering/fetcher.ts`, location tables in the filesystem). Packs are written uncompressed
(the chunks inside are already zstd), so each chunk is a byte range, and every commit uploads a location
index: chunk → pack, offset, length. Locally, `fs_loc` records where every committed chunk lives.

- *Eviction.* Past `PGLITE_LOCAL_MAX_MB`, after a commit, Postgres is shut down (its shared buffers could
  otherwise write back a page into a chunk we dropped) and the coldest 4MB windows of committed chunks are
  deleted locally, down to 75%. Only data files of user relations of 1MB or more are eligible, never a
  file's last chunk (relations grow into it), never anything not yet in the bucket.
- *Faults.* Reading a chunk that is only remote fails with `EIO`; Postgres reports `could not read block`,
  the statement aborts cleanly, the Durable Object fetches the chunk plus readahead (16 chunks, doubling on
  sequential faults up to 16MB; small files whole) with coalesced range GETs, and runs the statement
  again. Postgres has no way to wait on I/O from WASM here (JSPI can't cross PGlite's setjmp trampolines),
  so retrying is the mechanism. A cold full scan converges in a handful of rounds.
- *Never fails where Postgres can't take it.* Truncation runs inside a critical section in Postgres, so
  truncating a file with remote chunks moves their locations instead of reading them. Whole-chunk
  overwrites never read.
- *Bases by reference.* A new base lists the packs that already hold unchanged chunks instead of
  uploading them again, so taking a base of a 40GB tenant costs an index, not 40GB. Packs that are mostly
  garbage get their live local chunks re-shipped so they can be deleted.
- *Lazy restore.* An empty object downloads the indexes and the file table, fetches the small non-relation
  files Postgres needs to boot, and starts. Crash recovery may read cold pages; boot faults are fetched
  (whole file, bounded) and boot is retried.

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
version. Nothing is copied; the fork's Durable Object restores lazily from the location indexes on its first
query and writes its own changes under its own prefix. To keep the shared packs alive, the fork writes a pin
into every database it borrows from (`<parent>/pins/<fork>.json`, grandparents included for a fork of a
fork), and every deletion path honors pins. The fork's own bases keep referring to parent data it never
rewrote, so pins stay (narrowed to what is still referenced) until `detach()`, which copies the parent-owned
packs under the fork's prefix and drops the pins. Pins whose fork no longer needs them (it detached or was
destroyed, but cleanup failed; or it died while being created) are pruned automatically, so a failed cleanup
never blocks garbage collection or destroy for good.

Forking "now" checkpoints, then waits only for writes acknowledged before the call, so it finishes under
constant write load and the fork starts with almost no crash recovery to run.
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
<prefix>/<tenant>/i/<hi>-<writer>.idx      location index of the cut (tiering)
<prefix>/<tenant>/c/<hi>-<writer>/*.pack   packs copied from the parent when a fork detaches
```

Restore = the indexes of base + deltas, keeping the highest version per chunk (order-independent, so they
download in parallel) + newest node table, then Postgres crash recovery; chunk data follows on demand (or
up front with `PGLITE_LAZY_RESTORE=off`). Chains written without tiering restore from whole packs. The node table is re-uploaded only when file
structure changes, not on every delta. A new base is taken when deltas outgrow the base; superseded objects are deleted after commit.

**Workers compatibility** (`build/build-wasm.mjs`, `src/wasm/shim.ts`). Emscripten builds tiny thunk
modules at runtime and Postgres `dlopen`s `.so` side modules; both are precompiled at build time and served by
content hash through a `WebAssembly.Module/compile/instantiate` shim. Extension bundles are unpacked into
PGlite's filesystem during startup. `pglite.wasm`'s imported memory minimum is patched from 2048 to 512 pages.

## Limits and caveats

- One writer per tenant (by design: the Durable Object). Many tenants scale out independently.
- Without a bucket (or with `PGLITE_TIERING=off`), a tenant holds at most 10GB of *compressed* data (the
  Durable Object limit; typical row data compresses ~4×, vectors barely).
- Vector indexes should fit the tenant's caches. Past that, searches page through them; see
  [Vectors](#vectors-pgvector) for measured sizes.
- With tiering, the working set must fit the watermark. A query whose cold data is large pays network
  fetches: a point lookup on cold data adds roughly one or two R2 round trips per faulting page, and a
  cold scan retries a handful of times while readahead widens. Every fetch is an R2 class B operation.
- Eviction shuts Postgres down; the next request boots it again (~1–2s). With an 8GB watermark and
  eviction down to 6GB, that happens once per ~2GB of new local data.
- Statements that hit cold data are re-run by the server: single statements, `transaction([...])`,
  `exec` without transaction control, and `exec` that is one `BEGIN ... COMMIT` block. An `exec` that
  mixes committed and uncommitted parts (`...; COMMIT; ...`) is not re-run, since that could apply its
  committed part twice; it fails with a message saying so.
- No interactive transactions over HTTP (Drizzle's `pg-proxy` has none either); use `transaction([...])`.
- A Durable Object does not serve requests while an alarm runs, so replication runs in short slices; while a
  large base snapshot ships, queries can wait up to ~one slice (~0.3–1s locally). Writes are slower while a
  cut is open because overwritten chunks are copied aside.
- Replication lag is ~2s by default. Losing Durable Object storage *and* the last second of changes is the
  worst case; committed data is durable in Durable Object storage before the response is sent.
- Lazy restore and fork time grows with the number of chunks (the indexes: ~28 bytes per 64KB chunk), not
  with data size; the data then arrives on first read. Chains written without tiering restore eagerly
  (500MB-class databases: seconds to tens of seconds).
- Point-in-time history only reaches back to the last full snapshot.
- Cold boot ~1–2s per tenant (WASM instantiate + Postgres startup); objects stay warm between requests.
- AWS: the journal, host and router are tested with real host processes against an S3
  emulator; S3 Express appends are tested against an emulation of their semantics, and the
  MicroVM spawner follows the documented API but has not run against AWS yet. Each commit costs
  one journal append (an S3 PUT) and its latency.
- Verified in local workerd (wrangler dev), Bun, and against an S3 emulator (moto). Not yet verified on a
  real Cloudflare deploy — in particular, local workerd does not enforce the 128MB isolate limit.

## Tests

```bash
bun test test/fs-model.test.ts test/fs.test.ts test/replication.test.ts   # unit + PGlite integration
bun test test/tiering.test.ts                                              # eviction, faults, lazy restore/fork, detach
moto_server -p 5055 & bun test test/s3.test.ts                            # S3 path (skips if no emulator)
bun test test/journal.test.ts                                              # commit journal: crash, fencing, trim, rebuild
bun test test/deferred-writes.test.ts                                      # crashes while data pages lag the WAL
bun test test/cut-tracking.test.ts                                         # tracked cuts read exactly what a scan reads
bun test test/vector.test.ts                                               # pgvector params, HNSW, replicate + restore
moto_server -p 5055 & bun test test/aws-local.test.ts                     # router + host processes + S3: kill -9, takeover, idle
npm run dev & bun test test/e2e-client.test.ts                            # full stack in workerd (skips if not running)
```

## Costs

`bun bench/cost-model.ts` estimates the monthly bill on Cloudflare and AWS for a scenario (built-ins or
your own JSON). `bun bench/billed-rows.ts` measures the SQLite rows Cloudflare bills per operation against
a running worker. [COSTS.md](COSTS.md) has where the money goes and the redesign that cuts it.
