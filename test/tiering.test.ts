import { test, expect } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { DOStorageFS } from "../src/fs/do-storage-fs";
import { createZstdCodec } from "../src/fs/codec";
import { Replicator, forkDatabase, livePins, ownerOf, type Head } from "../src/replication/replicator";
import { MemoryStore } from "../src/replication/blobstore";
import { decodeIndex } from "../src/replication/pack";
import { Fetcher } from "../src/tiering/fetcher";
import { sqliteStorage, PG_CONF } from "./helpers";

const codec = await createZstdCodec(1);

/** Run fn; on faults fetch what was missed and run it again (what TenantDatabase does). */
async function faulting<T>(fs: DOStorageFS, f: Fetcher, fn: () => Promise<T>): Promise<{ value: T; rounds: number }> {
  fs.takeMisses();
  for (let rounds = 0; rounds < 300; rounds++) {
    try {
      return { value: await fn(), rounds };
    } catch (e) {
      const misses = fs.takeMisses();
      if (!misses.length) throw e;
      await f.fetchMisses(misses);
    }
  }
  throw new Error("did not converge");
}

const bootPg = (fs: DOStorageFS, f: Fetcher) => faulting(fs, f, () => PGlite.create({ fs, postgresqlconf: PG_CONF })).then((r) => r.value);

async function drain(rep: Replicator, opts: any = {}) {
  for (let i = 0; i < 2000; i++) if (!(await rep.step(opts)).more) return;
  throw new Error("replicator did not settle");
}

const checksum = async (pg: PGlite, table = "t") =>
  (await pg.query<{ c: number; s: string }>(`select count(*)::int c, coalesce(md5(string_agg(id::text || ':' || v, ',' order by id)), '') s from ${table}`)).rows[0];

const head = (store: MemoryStore, prefix: string): Head => JSON.parse(new TextDecoder().decode(store.objects.get(`${prefix}/HEAD`)!.body));

async function fresh(store: MemoryStore, prefix: string) {
  const fs = new DOStorageFS(sqliteStorage(), { codec, cacheBytes: 2 * 2 ** 20 });
  const rep = new Replicator(fs, store, { prefix, packBytes: 512 * 1024 });
  return { fs, rep, f: new Fetcher(fs, store) };
}

async function restored(store: MemoryStore, prefix: string, lazy: boolean) {
  const fs = new DOStorageFS(sqliteStorage(), { codec, cacheBytes: 2 * 2 ** 20 });
  const rep = new Replicator(fs, store, { prefix, packBytes: 512 * 1024 });
  const f = new Fetcher(fs, store);
  expect(await rep.restore({ lazy })).toBe(true);
  if (lazy) await f.fetchAll({ filter: (x) => !x.evictable });
  const pg = await bootPg(fs, f);
  return { fs, rep, f, pg };
}

/** Big enough that the table spans many evictable windows. */
const SEED = `create table t(id int primary key, v text);
  insert into t select g, md5(g::text) || repeat(md5((g*7)::text), 6) from generate_series(1, 60000) g;
  create table small(id int primary key, v text); insert into small values (1, 'one'), (2, 'two');`;

test("evict, fault back in, write to cold data, restore lazily and eagerly", async () => {
  const store = new MemoryStore();
  const { fs, rep, f } = await fresh(store, "t/a");
  let pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  await pg.exec(SEED);
  await drain(rep);
  const want = await checksum(pg);
  const before = fs.storedBytes();

  // Evict with Postgres closed (its shared buffers could otherwise write back evicted pages).
  // Closing checkpoints; ship that too, since only committed chunks can be evicted.
  await pg.close();
  await drain(rep);
  const ev = fs.evict(Number.MAX_SAFE_INTEGER);
  expect(ev.chunks).toBeGreaterThan(20);
  expect(fs.storedBytes()).toBeLessThan(before / 2);
  expect(fs.remoteChunkCount()).toBe(ev.chunks);

  pg = await bootPg(fs, f);
  // A point lookup faults on a few chunks; a full scan converges in a few rounds.
  const one = await faulting(fs, f, () => pg.query<{ v: string }>(`select v from t where id = 31337`));
  expect(one.value.rows[0].v.startsWith("")).toBe(true);
  const all = await faulting(fs, f, () => checksum(pg));
  expect(all.value).toEqual(want);
  expect(all.rounds).toBeLessThan(40);
  expect(f.stats.requests).toBeGreaterThan(0);

  // Writes to data that was cold, then a delta, then evict again and keep going.
  await faulting(fs, f, () => pg.exec(`update t set v = 'w' || v where id % 5 = 0; delete from t where id between 100 and 300;`));
  await drain(rep);
  await pg.close();
  await drain(rep);
  fs.evict(Number.MAX_SAFE_INTEGER);
  pg = await bootPg(fs, f);
  await faulting(fs, f, () => pg.exec(`insert into t values (1000000, 'tail')`));
  await drain(rep);
  const want2 = (await faulting(fs, f, () => checksum(pg))).value;

  for (const lazy of [true, false]) {
    const r = await restored(store, "t/a", lazy);
    if (!lazy) expect(r.fs.remoteChunkCount()).toBe(0);
    expect((await faulting(r.fs, r.f, () => checksum(r.pg))).value).toEqual(want2);
    expect((await r.pg.query<{ v: string }>(`select v from small where id = 2`)).rows[0].v).toBe("two");
  }
}, 600_000);

test("a lazy restore downloads indexes, not data", async () => {
  const store = new MemoryStore();
  const { fs, rep } = await fresh(store, "t/lazy");
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  await pg.exec(SEED);
  await pg.exec(`checkpoint`); // otherwise crash recovery replays (and reads) every page
  await drain(rep);
  const want = await checksum(pg);
  const total = [...store.objects.values()].reduce((n, o) => n + o.body.length, 0);

  const r2 = new MemoryStore();
  r2.objects = store.objects;
  let downloaded = 0;
  const orig = r2.get.bind(r2);
  r2.get = async (k: string) => {
    const o = await orig(k);
    downloaded += o?.body.length ?? 0;
    return o;
  };
  const fs2 = new DOStorageFS(sqliteStorage(), { codec });
  const rep2 = new Replicator(fs2, r2, { prefix: "t/lazy" });
  await rep2.restore({ lazy: true });
  expect(downloaded).toBeLessThan(total / 10);
  const f2 = new Fetcher(fs2, r2);
  await f2.fetchAll({ filter: (x) => !x.evictable });
  const pg2 = await bootPg(fs2, f2);
  const point = await faulting(fs2, f2, () => pg2.query<{ id: number }>(`select id from t where id = 777`));
  expect(point.value.rows[0].id).toBe(777);
  expect(fs2.remoteChunkCount()).toBeGreaterThan(0); // the rest is still remote
  expect((await faulting(fs2, f2, () => checksum(pg2))).value).toEqual(want);
}, 300_000);

test("a base refers to existing packs instead of re-uploading; GC keeps what it refers to", async () => {
  const store = new MemoryStore();
  const { fs, rep, f } = await fresh(store, "t/ref");
  let pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  await pg.exec(SEED);
  await drain(rep);
  const firstBase = head(store, "t/ref").base!;
  await pg.close();
  await drain(rep);
  fs.evict(Number.MAX_SAFE_INTEGER);
  pg = await bootPg(fs, f);
  await faulting(fs, f, () => pg.exec(`insert into small values (3, 'three')`));
  await drain(rep);
  const putsBefore = store.ops.put;
  const bytesBefore = [...store.objects.values()].reduce((n, o) => n + o.body.length, 0);
  await rep.step({ forceBase: true, budgetMs: 60_000 });
  await drain(rep);
  const h = head(store, "t/ref");
  expect(h.base!.hi).toBeGreaterThan(firstBase.hi);
  expect(h.deltas.length).toBe(0);
  // The new base reuses most of the first base's packs and uploads little.
  const reused = h.base!.packs.filter((p) => firstBase.packs.includes(p));
  expect(reused.length).toBeGreaterThan(firstBase.packs.length / 2);
  expect(store.ops.put - putsBefore).toBeLessThan(firstBase.packs.length);
  for (const k of [...h.base!.packs, h.base!.index!, h.nodes]) expect(store.objects.has(k)).toBe(true);
  const bytesAfter = [...store.objects.values()].reduce((n, o) => n + o.body.length, 0);
  expect(bytesAfter).toBeLessThan(bytesBefore * 1.2);

  const want = (await faulting(fs, f, () => checksum(pg))).value;
  const r = await restored(store, "t/ref", true);
  expect((await faulting(r.fs, r.f, () => checksum(r.pg))).value).toEqual(want);
  expect((await r.pg.query<{ c: number }>(`select count(*)::int c from small`)).rows[0].c).toBe(3);
}, 600_000);

test("packs that are mostly garbage are re-shipped from local data and dropped", async () => {
  const store = new MemoryStore();
  const { fs, rep } = await fresh(store, "t/gc");
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  await pg.exec(SEED);
  await drain(rep);
  const firstPacks = head(store, "t/gc").base!.packs;
  // Rewrite everything: every chunk of the first base gets a newer version.
  await pg.exec(`vacuum full t`);
  await pg.exec(`update small set v = v || '!'; checkpoint;`);
  await drain(rep);
  await rep.step({ forceBase: true, budgetMs: 60_000 });
  await drain(rep);
  const h = head(store, "t/gc");
  const stillThere = firstPacks.filter((p) => store.objects.has(p));
  expect(stillThere.length).toBeLessThan(firstPacks.length / 2);
  for (const k of h.base!.packs) expect(store.objects.has(k)).toBe(true);
  const want = await checksum(pg);
  const r = await restored(store, "t/gc", false);
  expect(await checksum(r.pg)).toEqual(want);
}, 600_000);

test("truncating files whose chunks are remote never faults and survives restore", async () => {
  const store = new MemoryStore();
  const { fs, rep, f } = await fresh(store, "t/trunc");
  let pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  await pg.exec(SEED);
  await drain(rep);
  await pg.close();
  await drain(rep);
  fs.evict(Number.MAX_SAFE_INTEGER);
  pg = await bootPg(fs, f);
  // Deleting the tail and vacuuming truncates the heap; chunks being cut away are remote.
  await faulting(fs, f, () => pg.exec(`delete from t where id > 20000`));
  await faulting(fs, f, () => pg.exec(`vacuum t`));
  await drain(rep);
  const want = (await faulting(fs, f, () => checksum(pg))).value;
  for (const lazy of [true, false]) {
    const r = await restored(store, "t/trunc", lazy);
    expect((await faulting(r.fs, r.f, () => checksum(r.pg))).value).toEqual(want);
  }

  // Direct: re-key truncation (keep < half) of a file whose kept chunks are remote.
  const fs2 = new DOStorageFS(sqliteStorage(), { codec });
  const rep2 = new Replicator(fs2, store, { prefix: "t/trunc2", packBytes: 256 * 1024 });
  fs2.mkdir("/base", {});
  fs2.mkdir("/base/5", {});
  const data = new Uint8Array(40 * 65536);
  for (let i = 0; i < data.length; i++) data[i] = (i * 31 + (i >> 16)) & 255;
  fs2.writeFile("/base/5/16400", data);
  await drain(rep2);
  fs2.evict(Number.MAX_SAFE_INTEGER);
  expect(fs2.remoteChunkCount()).toBeGreaterThan(30);
  fs2.truncate("/base/5/16400", 10 * 65536 + 100); // keeps 11 of 40 chunks: moves locations
  await drain(rep2);
  const fd = fs2.open("/base/5/16400");
  const out = new Uint8Array(10 * 65536 + 100);
  const f2 = new Fetcher(fs2, store);
  await faulting(fs2, f2, async () => fs2.read(fd, out, 0, out.length, 0));
  expect(Buffer.compare(out, data.subarray(0, out.length))).toBe(0);
  const fs3 = new DOStorageFS(sqliteStorage(), { codec });
  await new Replicator(fs3, store, { prefix: "t/trunc2" }).restore({ lazy: true });
  const fd3 = fs3.open("/base/5/16400");
  const out3 = new Uint8Array(out.length);
  await faulting(fs3, new Fetcher(fs3, store), async () => fs3.read(fd3, out3, 0, out3.length, 0));
  expect(Buffer.compare(out3, out)).toBe(0);
  expect(fs3.lstat("/base/5/16400").size).toBe(out.length);
}, 600_000);

test("boot faults: crash recovery after a lazy restore fetches what WAL replay reads", async () => {
  const store = new MemoryStore();
  const { fs, rep } = await fresh(store, "t/boot");
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  await pg.exec(SEED);
  await pg.exec(`checkpoint`);
  // Changes after the checkpoint: replay will touch data pages.
  await pg.exec(`update t set v = 'r' || v where id % 50 = 0; insert into small values (9, 'nine');`);
  await drain(rep);
  const want = await checksum(pg);
  const r = await restored(store, "t/boot", true);
  expect((await faulting(r.fs, r.f, () => checksum(r.pg))).value).toEqual(want);
  expect((await r.pg.query<{ v: string }>(`select v from small where id = 9`)).rows[0].v).toBe("nine");
}, 300_000);

test("lazy forks: child writes, rebases by reference (keeps pins), then detaches", async () => {
  const store = new MemoryStore();
  const { fs, rep } = await fresh(store, "db/parent");
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  await pg.exec(SEED);
  await drain(rep);
  const parentWant = await checksum(pg);
  await forkDatabase(store, { fromPrefix: "db/parent", toPrefix: "db/child" });
  const pinKeys = JSON.parse(new TextDecoder().decode(store.objects.get("db/parent/pins/child.json")!.body)).keys as string[];
  expect(pinKeys.some((k) => k.endsWith(".idx"))).toBe(true);

  const c = await restored(store, "db/child", true);
  await c.rep.open();
  await faulting(c.fs, c.f, () => c.pg.exec(`update small set v = 'child' where id = 1; insert into t values (2000000, 'c');`));
  await drain(c.rep);
  // A rebase that still refers to parent data keeps (and narrows) the pin.
  await c.rep.step({ forceBase: true, budgetMs: 60_000 });
  await drain(c.rep);
  let h = head(store, "db/child");
  expect(h.parent?.pins).toEqual(["db/parent/pins/child.json"]);
  const foreign = [...h.base!.packs, h.nodes].filter((k) => ownerOf(k) === "db/parent");
  expect(foreign.length).toBeGreaterThan(0);
  const narrowed = JSON.parse(new TextDecoder().decode(store.objects.get("db/parent/pins/child.json")!.body)).keys as string[];
  for (const k of foreign) expect(narrowed).toContain(k);
  expect((await livePins(store, "db/parent")).length).toBe(1);
  // The parent's own rebase must not delete what the child refers to.
  await pg.exec(`vacuum full t`);
  await drain(rep);
  await rep.step({ forceBase: true, budgetMs: 60_000 });
  await drain(rep);
  for (const k of foreign) expect(store.objects.has(k)).toBe(true);

  // Detach: copies parent-owned packs; afterwards nothing points at the parent.
  await c.rep.step({ detach: true, budgetMs: 60_000 });
  await drain(c.rep);
  h = head(store, "db/child");
  expect(h.parent ?? null).toBeNull();
  for (const k of Replicator.keysOf(h)) expect(ownerOf(k)).toBe("db/child");
  expect(store.objects.has("db/parent/pins/child.json")).toBe(false);
  const ix = await decodeIndex(store.objects.get(h.base!.index!)!.body);
  expect(ix.packs.every((p) => p.startsWith("db/child/"))).toBe(true);
  const childWant = (await faulting(c.fs, c.f, () => checksum(c.pg))).value;

  // Delete the parent entirely: the child still restores.
  for (const k of [...store.objects.keys()]) if (k.startsWith("db/parent/")) store.objects.delete(k);
  const again = await restored(store, "db/child", false);
  expect(await checksum(again.pg)).toEqual(childWant);
  expect((await again.pg.query<{ v: string }>(`select v from small where id = 1`)).rows[0].v).toBe("child");
  expect(childWant).not.toEqual(parentWant);
}, 600_000);

test("point-in-time fork of an indexed chain", async () => {
  const store = new MemoryStore();
  const { fs, rep } = await fresh(store, "p/src");
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  await pg.exec(SEED);
  await drain(rep);
  await pg.exec(`insert into small values (5, 'five')`);
  await drain(rep);
  const at = head(store, "p/src").hi;
  const want = await checksum(pg, "small");
  await pg.exec(`delete from small; insert into small values (6, 'six')`);
  await drain(rep);
  await forkDatabase(store, { fromPrefix: "p/src", toPrefix: "p/then", at });
  const r = await restored(store, "p/then", true);
  expect(await checksum(r.pg, "small")).toEqual(want);
}, 300_000);
