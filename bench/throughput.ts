/**
 * Throughput + cost drivers per operation, in-process (no HTTP): Bun + stock PGlite + TenantEngine.
 *   bun bench/throughput.ts [journal: none|fast|express|standard] [concurrency]
 * "fast" = journal with zero-latency store (CPU cost only); "express"/"standard" add simulated
 * append latency (6ms / 30ms) to model S3 Express One Zone vs S3 Standard PUTs.
 */
import { Database } from "bun:sqlite";
import { PGlite } from "@electric-sql/pglite";
import { TenantEngine } from "../src/engine/tenant-engine";
import { MemoryStore } from "../src/replication/blobstore";
import { DEFAULT_POSTGRESQL_CONF } from "../src/config";
import type { SyncStorage } from "../src/fs/storage";

const mode = process.argv[2] ?? "none";
const conc = Number(process.argv[3] ?? 1);
const delay = mode === "express" ? 6 : mode === "standard" ? 30 : 0;

const counters = { rowsWritten: 0, rowsRead: 0 };
function countingStorage(): SyncStorage {
  const db = new Database(":memory:");
  let depth = 0;
  return {
    sql: {
      exec(q: string, ...b: unknown[]) {
        const stmt = db.query(q);
        if (/^\s*(SELECT|WITH|PRAGMA)/i.test(q)) {
          const rows = stmt.all(...(b as any[])) as any[];
          counters.rowsRead += Math.max(1, rows.length);
          return { toArray: () => rows };
        }
        const r = stmt.run(...(b as any[]));
        counters.rowsWritten += r.changes;
        return { toArray: () => [] };
      },
    } as any,
    transactionSync<T>(fn: () => T): T {
      if (depth > 0) { depth++; try { return fn(); } finally { depth--; } }
      depth++; db.exec("BEGIN");
      try { const r = fn(); db.exec("COMMIT"); return r; } catch (e) { db.exec("ROLLBACK"); throw e; } finally { depth--; }
    },
  };
}

const store = new MemoryStore();
store.appendable = true;
let appends = 0, appendBytes = 0;
if (mode !== "none") {
  const realAppend = store.append!;
  Object.defineProperty(store, "append", {
    get: () => async (k: string, o: number, b: Uint8Array) => {
      appends++; appendBytes += b.length;
      if (delay) await new Promise((r) => setTimeout(r, delay));
      return realAppend(k, o, b);
    },
  });
  const realPut = store.put.bind(store);
  store.put = async (k, b, c) => {
    if (k.includes("/j/")) { appends++; appendBytes += b.length; if (delay) await new Promise((r) => setTimeout(r, delay)); }
    return realPut(k, b, c);
  };
}
let gate: Promise<void> | null = null;
const engine = new TenantEngine(
  {
    storage: countingStorage(),
    store,
    exclusive: async (fn) => { while (gate) await gate; const p = fn(); gate = p.then(() => {}, () => {}); try { return await p; } finally { gate = null; } },
    schedule: () => {}, // replication measured separately
    wipe: async () => {},
    createPg: (fs, extra) => PGlite.create({ fs, postgresqlconf: [...DEFAULT_POSTGRESQL_CONF, ...extra] }),
  },
  { PGLITE_JOURNAL: mode === "none" ? undefined : "append", PGLITE_REPLICATION_DELAY_MS: "999999999" },
);
const T = "bench";
const must = async <X,>(p: Promise<any>): Promise<X> => { const r = await p; if (!r.ok) throw new Error(JSON.stringify(r.error)); return r.result; };
await must(engine.exec(T, `create table t(id int primary key, v text, n int);
  insert into t select g, md5(g::text), g % 100 from generate_series(1, 100000) g; checkpoint;`));

async function run(name: string, ms: number, op: (i: number) => Promise<unknown>) {
  const s0 = { ...counters }, a0 = appends, b0 = appendBytes;
  let n = 0;
  const lat: number[] = [];
  const end = Date.now() + ms;
  const worker = async () => {
    while (Date.now() < end) {
      const t0 = performance.now();
      await op(n++);
      lat.push(performance.now() - t0);
    }
  };
  await Promise.all(Array.from({ length: conc }, worker));
  lat.sort((x, y) => x - y);
  const secs = ms / 1000;
  const ops = lat.length;
  console.log(JSON.stringify({
    mode, conc, name, opsPerSec: Math.round(ops / secs),
    p50ms: +lat[Math.floor(ops * 0.5)].toFixed(2), p99ms: +lat[Math.floor(ops * 0.99)].toFixed(2),
    rowsWrittenPerOp: +((counters.rowsWritten - s0.rowsWritten) / ops).toFixed(2),
    rowsReadPerOp: +((counters.rowsRead - s0.rowsRead) / ops).toFixed(2),
    journalAppendsPerOp: +((appends - a0) / ops).toFixed(3),
    journalBytesPerOp: Math.round((appendBytes - b0) / ops),
  }));
}

let next = 200000;
await run("point select", 4000, (i) => must(engine.query(T, `select v from t where id = $1`, [1 + ((i * 7919) % 100000)])));
await run("insert 1 row", 4000, () => must(engine.query(T, `insert into t values ($1, 'x', 1)`, [next++])));
await run("update by pk", 4000, (i) => must(engine.query(T, `update t set n = n + 1 where id = $1`, [1 + ((i * 7919) % 100000)])));
await run("txn of 10 inserts", 4000, () => must(engine.transaction(T, Array.from({ length: 10 }, () => ({ sql: `insert into t values ($1, 'y', 2)`, params: [next++] })))));
await run("aggregate 100k rows", 4000, () => must(engine.query(T, `select n, count(*) from t group by n`)));
process.exit(0);
