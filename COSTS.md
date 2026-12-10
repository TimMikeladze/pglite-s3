# Cost redesign

Where the money goes, what changes, and what it does to the monthly bill. Numbers come from
`bench/cost-model.ts` (list prices, us-east-1, Dec 2026). The per-operation inputs are measured:
Cloudflare rows with workerd's own billing counters (`bench/billed-rows.ts`, now also in
`status().billedRows`), memory per tenant on a Bun host, uploads per ship.

## Result

Monthly cost per scenario (scenarios as in the model: hobby = 10 tenants, long tail = 1,000 small
tenants, busy = 50 tenants at 1M queries/day, big = one tenant at 20M queries/day).

| | Hobby | Long tail | Busy | Big |
|---|---|---|---|---|
| Cloudflare today | $5 | $321 | $2,026 | $606 |
| Cloudflare redesign, HTTP | $5 | $86 | $911 | $327 |
| … app on Workers (service binding) | $5 | $44 | $464 | $150 |
| … WebSocket client | $5 | $20 | $221 | $53 |
| AWS today, cheapest option | $67 | $619 | $832 | $193 |
| AWS redesign | $28 | $137 | $216 | $74 |

The Cloudflare "today" figures are higher than the first estimate ($258, $1,753, $468). That
estimate counted SQLite row changes. Cloudflare also bills each index entry, and every write also
updated the file's row. Measured in workerd, a commit was billed 3.1 rows, not 2.

## Where the money went

**Cloudflare** (busy scenario, today: $2,026)
- Rows written, $1,070. Measured per commit: the WAL chunk, the same chunk's entry in the `ver`
  index, and the file's row (rewritten for its mtime). That is 3.1 rows for an insert. An update of a
  random row in a large table costs 5.4, and later reads of the pages it touched cost 4.2 more.
  Each ship costs 13 rows plus 3 per chunk shipped, and ships ran every 1 to 10 seconds.
- Requests, $674. Every query is one Worker request ($0.30/M) and one Durable Object request ($0.15/M).
- R2 writes. Each ship makes 3 to 4 PUTs.

**AWS**
- Compute. A MicroVM per tenant pays a 5-minute idle tail and a memory snapshot on every resume,
  which costs $2,837 + $1,043 for the long tail. Shared hosts were on-demand Fargate, sized at 300 MB
  per tenant, plus a separate router service.
- Egress and snapshot uploads. In the busy scenario these were $270 and $252: uncompressed
  responses, and a snapshot every 10 seconds.

## Changes

### Cloudflare

1. **One row per commit** — *built (branch `cost-redesign`)*
   - Drop the `ver` index on `fs_chunk`. An incremental cut reads exactly the chunks written
     since the last one, tracked in memory. Only the first cut after a restart, the first after
     a restore, and bases scan the table. Without the tracking, every ship would scan the table,
     and Cloudflare bills every row a scan reads: about 160k rows per ship for a 10 GB tenant.
     Measured on a 30 MB database, rows read per op fall from 17–36 to 11–21.
   - Keep mtime in memory. A file's row is written only when its size changes.
   - The sync after each query persists the WAL. Data pages Postgres writes back stay in the cache,
     coalescing, until a checkpoint, the dirty limit, a metadata operation or a cut.
     This is safe because Postgres writes WAL before the pages it covers and redoes them after a
     crash. `pg_control` is itself deferred, so a checkpoint never persists ahead of its pages.
   - `full_page_writes=off`. Pages here can't tear: a page never spans a chunk, chunks are written
     whole in a transaction, and replication, journal replay and restores move whole chunks of one
     version.
   - Measured in workerd (all-in, rows per op):

     | | Today | Redesign |
     |---|---|---|
     | Insert | 3.11 | 1.05 |
     | Hot update | 3.12 | 1.06 |
     | Transaction of 10 inserts | 3.42 | 1.18 |
     | Random-row update | 5.41 | 1.80 |
     | Read of pages a random update touched | 4.21 | 0.58 |

   - Tests: `test/deferred-writes.test.ts` crashes at random points, including right after
     checkpoints, and checks that every acknowledged transfer survives. A mutant that persists
     `pg_control` ahead of the data fails it. `test/cut-tracking.test.ts` checks that tracked
     cuts read exactly what a scan reads, through appends, updates, truncation, dropped tables
     and rewrites during an open cut. Mutants that skip tracking in flushes or truncation fail it.
2. **Ship every 5 minutes, not every 1–2 seconds** — *config + small change*
   - Durable Object storage is already durable and replicated. R2 serves restores, forks, tiering
     and recovery if a Durable Object's storage is lost. A fork or explicit backup ships first, as
     today.
   - Add a checkpoint about 5 s after the last request (one alarm per burst). A woken object then
     has no WAL to replay. Without it, a single-user Postgres checkpoints only on WAL volume, so a
     woken object can replay up to 64 MB of WAL.
   - Trade-offs: history points are 5 minutes apart, and losing a Durable Object's storage loses
     up to 5 minutes.
3. **Ship bookkeeping in one row** — *to build*
   - Today each shipped chunk costs 3 rows (`fs_ship_loc` insert and delete, `fs_loc` upsert).
     For random-row updates in a large table that is up to about 6 rows per update, even at a
     5-minute cadence (two chunks each, little overlap).
   - Store each ship's location index as one blob row (the same `.idx` that is uploaded). Look up
     locations in memory, and write `fs_loc` rows only for chunks actually evicted.
4. **Two R2 writes per ship** — *to build*
   - Fold the location index and file table into the pack, leaving the pack plus HEAD.
5. **WebSocket client transport** — *to build*
   - One hibernatable WebSocket per client connection. Incoming messages are billed 20:1 as
     requests, there is no Worker request per query, and no duration is billed while idle.
   - This needs a long-lived client: a server, or a warm serverless instance reusing a
     module-level socket. Otherwise apps on Workers use a service binding, where requests through
     it carry no extra request fee and only the Durable Object request remains. Everyone else
     benefits from batching several statements per request (`transaction([...])` today; a
     non-transactional batch call is small to add).

### AWS

1. **Many tenants per host on Fargate Spot (ARM)**, at up to 70% off (65% assumed).
   - An interruption is a takeover the journal already handles. On SIGTERM the host drains:
     appends, releases OWNER, exits.
   - Budget 100 MB per active tenant (measured 83 MB) instead of 300 MB.
   - Close idle tenants after 60 s.
   - Small 1 vCPU / 2 GB tasks while the fleet is small, at least 2 of them.
2. **Routing inside every host.** There is no router service. A host that doesn't own a tenant
   forwards to the owner, and DNS points at the hosts.
3. **Snapshot every 15 minutes or 64 MB of journal.** The journal is the durability; snapshots
   only bound recovery time. Two PUTs per snapshot (as on Cloudflare).
4. **gzip responses** (about 4×). Run the app in the same region and internet egress disappears.
5. **MicroVM per tenant only as a dedicated tier.** Per tenant, it is the most expensive way to
   serve many small tenants.

## Not changed / risks

- The journal stays at one S3 Express PUT per commit, $1.13 per million commits. It is the largest
  AWS item in the busy scenario ($90). A shared journal per host only helps at high aggregate
  commit rates.
- Rows read are 10–20 per op (chunk lookups on cache misses, ship bookkeeping). At $0.001/M,
  with 25 billion included each month, they don't register.
- Spot capacity can disappear for minutes, and ECS does not fall back to on-demand by itself.
  For guaranteed capacity, make one task the on-demand base of the capacity-provider strategy
  (about +$19/month at the small size).
- Large-table random-update workloads stay the most expensive per commit (1.8 rows). Bigger shared
  buffers would cut that further on AWS, where memory is cheap. They don't fit Cloudflare's 128 MB
  isolate.

## Found along the way

PGlite does not sync after the COMMIT of `pg.transaction()`. On Cloudflare, a `transaction([...])`
request was acknowledged while its commit was still only in memory. It became durable at the next
query, and was lost if the object was evicted first. The engine now flushes before acknowledging
(`test/deferred-writes.test.ts`, which fails without the fix). On AWS the journal append already
covered it.
