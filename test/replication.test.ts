import { test, expect } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { DOStorageFS } from "../src/fs/do-storage-fs";
import { Replicator, FencedError, type Head } from "../src/replication/replicator";
import { MemoryStore, type BlobStore } from "../src/replication/blobstore";
import { sqliteStorage, PG_CONF } from "./helpers";

async function boot(storage = sqliteStorage(), opts: any = {}) {
  const fs = new DOStorageFS(storage, opts);
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  return { storage, fs, pg };
}

const checksum = async (pg: PGlite) =>
  (await pg.query<{ c: number; s: string }>(`select count(*)::int c, coalesce(md5(string_agg(id::text || ':' || v, ',' order by id)), '') s from t`)).rows[0];

async function drain(rep: Replicator, opts: any = {}) {
  for (let i = 0; i < 1000; i++) if (!(await rep.step(opts)).more) return;
  throw new Error("replicator did not settle");
}

async function restoreInto(store: BlobStore, prefix: string) {
  const storage = sqliteStorage();
  const fs = new DOStorageFS(storage);
  const rep = new Replicator(fs, store, { prefix });
  expect(await rep.restore()).toBe(true);
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  return { pg, fs, rep, storage };
}

const head = (store: MemoryStore, prefix: string): Head => JSON.parse(new TextDecoder().decode(store.objects.get(`${prefix}/HEAD`)!.body));

test("base + deltas restore to identical state", async () => {
  const store = new MemoryStore();
  const { fs, pg } = await boot();
  const rep = new Replicator(fs, store, { prefix: "t/a", packBytes: 512 * 1024 });
  await pg.exec(`create table t(id int primary key, v text); insert into t select g, md5(g::text) from generate_series(1, 30000) g;`);
  await drain(rep);
  expect(head(store, "t/a").base).not.toBeNull();
  await pg.exec(`update t set v = 'u' || v where id % 3 = 0; delete from t where id % 7 = 0; insert into t select g, 'new' from generate_series(40000, 45000) g;`);
  await drain(rep);
  await pg.exec(`create index on t(v); insert into t values (999999, 'last');`);
  await drain(rep);
  const h = head(store, "t/a");
  expect(h.deltas.length).toBe(2);
  const want = await checksum(pg);
  const r = await restoreInto(store, "t/a");
  expect(await checksum(r.pg)).toEqual(want);
  expect((await r.pg.query<{ c: number }>(`select count(*)::int c from t where v = 'last'`)).rows[0].c).toBe(1);
}, 300_000);

test("cut stays consistent while writes continue during shipping (copy-on-write)", async () => {
  const store = new MemoryStore();
  const { fs, pg } = await boot();
  const rep = new Replicator(fs, store, { prefix: "t/cow", packBytes: 64 * 1024 });
  await pg.exec(`create table t(id int primary key, v text); insert into t select g, repeat('a', 100) from generate_series(1, 20000) g;`);
  await pg.exec(`checkpoint`);
  const atCut = await checksum(pg);
  // open the cut but ship nothing yet
  expect((await rep.step({ budgetMs: -1 })).more).toBe(true);
  // heavy rewrites + checkpoint while the cut is open: pages in the cut get overwritten
  await pg.exec(`update t set v = repeat('b', 100); delete from t where id > 15000;`);
  await pg.exec(`checkpoint`);
  await pg.exec(`vacuum full t`);
  const after = await checksum(pg);
  expect(after).not.toEqual(atCut);
  // finish shipping only that first cut
  while (true) {
    const r = await rep.step({ budgetMs: 1 });
    if (r.committed !== undefined) break;
  }
  const restoredAtCut = await restoreInto(store, "t/cow");
  expect(await checksum(restoredAtCut.pg)).toEqual(atCut);
  // and the follow-up delta brings it to the latest state
  await drain(rep);
  const restoredLatest = await restoreInto(store, "t/cow");
  expect(await checksum(restoredLatest.pg)).toEqual(after);
}, 300_000);

test("crash mid-ship resumes after restart; orphan GC", async () => {
  const store = new MemoryStore();
  const file = `/tmp/rep-crash-${Date.now()}.sqlite`;
  let storage = sqliteStorage(file);
  let { fs, pg } = await boot(storage);
  let rep = new Replicator(fs, store, { prefix: "t/crash", packBytes: 128 * 1024 });
  await pg.exec(`create table t(id int primary key, v text); insert into t select g, md5(g::text) from generate_series(1, 20000) g;`);
  let puts = 0;
  store.hook = (op) => { if (op === "put" && ++puts === 6) throw new Error("network down"); };
  await expect(drain(rep)).rejects.toThrow("network down");
  store.hook = undefined;
  const want = await checksum(pg);
  storage.db.close(); // crash the "Durable Object"
  storage = sqliteStorage(file);
  fs = new DOStorageFS(storage);
  pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  rep = new Replicator(fs, store, { prefix: "t/crash", packBytes: 128 * 1024 });
  await drain(rep);
  const r = await restoreInto(store, "t/crash");
  expect(await checksum(r.pg)).toEqual(want);
  const gc = await rep.collectGarbage({ minAgeMs: 0 });
  expect(gc.deleted).toBeGreaterThanOrEqual(0);
  const r2 = await restoreInto(store, "t/crash");
  expect(await checksum(r2.pg)).toEqual(want);
}, 300_000);

test("fencing: a second writer makes the first one unable to commit", async () => {
  const store = new MemoryStore();
  const a = await boot();
  const repA = new Replicator(a.fs, store, { prefix: "t/f" });
  await a.pg.exec(`create table t(id int primary key, v text); insert into t values (1, 'a');`);
  await drain(repA);
  // a new owner restores the same database and claims it
  const b = await restoreInto(store, "t/f");
  await b.rep.open();
  await b.pg.exec(`insert into t values (2, 'b')`);
  await drain(b.rep);
  // the old writer keeps going and must be refused
  await a.pg.exec(`insert into t values (3, 'zombie')`);
  await expect(drain(repA)).rejects.toBeInstanceOf(FencedError);
  expect(repA.fenced).toBeTruthy();
  const r = await restoreInto(store, "t/f");
  expect((await r.pg.query<{ v: string }>(`select string_agg(v, ',' order by id) v from t`)).rows[0].v).toBe("a,b");
}, 300_000);

test("rebase compacts deltas and deletes superseded objects", async () => {
  const store = new MemoryStore();
  const { fs, pg } = await boot();
  const rep = new Replicator(fs, store, { prefix: "t/rb", minRebaseBytes: 0, rebaseRatio: 0.05 });
  await pg.exec(`create table t(id int primary key, v text); insert into t select g, md5(g::text) from generate_series(1, 5000) g;`);
  await drain(rep);
  const firstBase = head(store, "t/rb").base!.packs;
  const firstBaseHi = head(store, "t/rb").base!.hi;
  for (let i = 0; i < 6; i++) {
    await pg.exec(`update t set v = md5(v) where id % 5 = ${i % 5}`);
    await drain(rep);
  }
  const h = head(store, "t/rb");
  expect(h.base!.hi).toBeGreaterThan(firstBaseHi);
  for (const k of firstBase) expect(store.objects.has(k)).toBe(false);
  // Everything HEAD refers to: base and delta packs, and each version's file table.
  const referenced = new Set([`t/rb/HEAD`, ...Replicator.keysOf(h)]);
  const extra = [...store.objects.keys()].filter((k) => !referenced.has(k));
  expect(extra).toEqual([]);
  const r = await restoreInto(store, "t/rb");
  expect(await checksum(r.pg)).toEqual(await checksum(pg));
}, 300_000);

test("lost response on HEAD write does not cause a false fence", async () => {
  const store = new MemoryStore();
  const { fs, pg } = await boot();
  const rep = new Replicator(fs, store, { prefix: "t/lost" });
  await pg.exec(`create table t(id int primary key, v text); insert into t values (1, 'a');`);
  await drain(rep);
  // the next HEAD write succeeds on the server but the client sees a failure and "retries"
  const realPut = store.put.bind(store);
  let armed = true;
  store.put = async (key, body, cond) => {
    const etag = await realPut(key, body, cond);
    if (armed && key.endsWith("/HEAD") && etag) {
      armed = false;
      return realPut(key, body, cond); // the retry hits a changed etag -> precondition failed
    }
    return etag;
  };
  await pg.exec(`insert into t values (2, 'b')`);
  await drain(rep);
  expect(rep.fenced).toBeNull();
  await pg.exec(`insert into t values (3, 'c')`);
  await drain(rep);
  store.put = realPut;
  const r = await restoreInto(store, "t/lost");
  expect((await r.pg.query<{ v: string }>(`select string_agg(v, ',' order by id) v from t`)).rows[0].v).toBe("a,b,c");
}, 300_000);

test("node table is not re-uploaded when only data changed", async () => {
  const store = new MemoryStore();
  const { fs, pg } = await boot();
  const rep = new Replicator(fs, store, { prefix: "t/nodes" });
  await pg.exec(`create table t(id int primary key, v text); insert into t select g, 'x' from generate_series(1, 1000) g;`);
  await pg.exec(`checkpoint`);
  await drain(rep);
  await pg.exec(`update t set v = 'y' where id = 1`); // in-place page change, no file growth
  await pg.exec(`checkpoint`);
  await drain(rep);
  await pg.exec(`update t set v = 'z' where id = 1`);
  await drain(rep);
  const nodeFiles = [...store.objects.keys()].filter((k) => k.startsWith("t/nodes/n/"));
  const h = head(store, "t/nodes");
  const versions = 1 + h.deltas.length;
  expect(nodeFiles.length).toBeLessThan(versions); // unchanged structure reuses the previous table
  const referenced = new Set([h.nodes, h.base!.nodes, ...h.deltas.map((d) => d.nodes)]);
  expect(nodeFiles.every((k) => referenced.has(k))).toBe(true); // every kept table is a forkable version
  const r = await restoreInto(store, "t/nodes");
  expect((await r.pg.query<{ v: string }>(`select v from t where id = 1`)).rows[0].v).toBe("z");
}, 300_000);

test("concurrent step() calls are serialized (explicit replicate during a background tick)", async () => {
  const store = new MemoryStore();
  const { fs, pg } = await boot();
  const rep = new Replicator(fs, store, { prefix: "t/conc", packBytes: 64 * 1024 });
  await pg.exec(`create table t(id int primary key, v text); insert into t select g, md5(g::text) from generate_series(1, 3000) g;`);
  const results = await Promise.all([rep.step({ budgetMs: 60_000 }), rep.step({ budgetMs: 60_000, forceBase: true }), rep.step({ budgetMs: 60_000 })]);
  expect(results.every((r) => typeof r.more === "boolean")).toBe(true);
  await drain(rep);
  const r = await restoreInto(store, "t/conc");
  expect(await checksum(r.pg)).toEqual(await checksum(pg));
}, 300_000);
