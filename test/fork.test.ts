import { test, expect } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { DOStorageFS } from "../src/fs/do-storage-fs";
import { Replicator, forkDatabase, ForkError, type Head } from "../src/replication/replicator";
import { MemoryStore } from "../src/replication/blobstore";
import { sqliteStorage, PG_CONF } from "./helpers";

async function open(store: MemoryStore, prefix: string, opts: any = {}) {
  const fs = new DOStorageFS(sqliteStorage());
  const rep = new Replicator(fs, store, { prefix, ...opts });
  if (await rep.remoteExists()) await rep.restore();
  await rep.open();
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  return { fs, rep, pg };
}
const drain = async (rep: Replicator, o: any = {}) => { for (let i = 0; i < 500; i++) if (!(await rep.step(o)).more) return; throw new Error("no settle"); };
const vals = async (pg: PGlite) => (await pg.query<{ v: string }>(`select coalesce(string_agg(v, ',' order by id), '') v from t`)).rows[0].v;
const head = (store: MemoryStore, p: string): Head => JSON.parse(new TextDecoder().decode(store.objects.get(`${p}/HEAD`)!.body));

test("fork is isolated from its parent in both directions, and copies nothing", async () => {
  const store = new MemoryStore();
  const a = await open(store, "t/main");
  await a.pg.exec(`create table t(id int primary key, v text); insert into t values (1,'a'),(2,'b');`);
  await drain(a.rep);
  const before = store.objects.size;
  const f = await forkDatabase(store, { fromPrefix: "t/main", toPrefix: "t/dev" });
  expect(store.objects.size - before).toBe(2); // child HEAD + one pin, no data copied
  expect(f.pins).toEqual(["t/main/pins/dev.json"]);
  const b = await open(store, "t/dev");
  expect(await vals(b.pg)).toBe("a,b");
  await b.pg.exec(`insert into t values (3,'dev-only'); update t set v='changed' where id=1;`);
  await drain(b.rep);
  await a.pg.exec(`insert into t values (4,'main-only')`);
  await drain(a.rep);
  expect(await vals(a.pg)).toBe("a,b,main-only");
  expect(await vals(b.pg)).toBe("changed,b,dev-only");
  // fresh restores of each agree
  expect(await vals((await open(store, "t/main")).pg)).toBe("a,b,main-only");
  expect(await vals((await open(store, "t/dev")).pg)).toBe("changed,b,dev-only");
  // fork never wrote under the parent's prefix except its pin
  expect([...store.objects.keys()].filter((k) => k.startsWith("t/main/") && k.includes("dev"))).toEqual(["t/main/pins/dev.json"]);
}, 300_000);

test("point-in-time fork from an earlier version", async () => {
  const store = new MemoryStore();
  const a = await open(store, "t/pit");
  await a.pg.exec(`create table t(id int primary key, v text); insert into t values (1,'v1');`);
  await drain(a.rep);
  await a.pg.exec(`insert into t values (2,'v2')`);
  await drain(a.rep);
  const history = await a.rep.history();
  const v2 = history[history.length - 1].hi;
  await a.pg.exec(`delete from t; insert into t values (9,'oops');`);
  await drain(a.rep);
  expect(history.length).toBeGreaterThanOrEqual(2);
  expect(history.every((h) => h.at)).toBe(true);
  await forkDatabase(store, { fromPrefix: "t/pit", toPrefix: "t/pit-before-oops", at: v2 });
  expect(await vals((await open(store, "t/pit-before-oops")).pg)).toBe("v1,v2");
  await expect(forkDatabase(store, { fromPrefix: "t/pit", toPrefix: "t/x", at: 123456 })).rejects.toBeInstanceOf(ForkError);
  await expect(forkDatabase(store, { fromPrefix: "t/pit", toPrefix: "t/pit-before-oops" })).rejects.toThrow("already exists");
}, 300_000);

test("parent rebase keeps pinned packs; fork rebase detaches and frees them", async () => {
  const store = new MemoryStore();
  const a = await open(store, "t/p", { minRebaseBytes: 0, rebaseRatio: 0.01 });
  await a.pg.exec(`create table t(id int primary key, v text); insert into t select g, md5(g::text) from generate_series(1, 3000) g;`);
  await drain(a.rep);
  const parentBasePacks = head(store, "t/p").base!.packs;
  await forkDatabase(store, { fromPrefix: "t/p", toPrefix: "t/c" });
  // parent keeps writing and rebases repeatedly
  for (let i = 0; i < 3; i++) { await a.pg.exec(`update t set v = md5(v) where id % 3 = ${i}`); await drain(a.rep); }
  expect(head(store, "t/p").base!.hi).toBeGreaterThan(head(store, "t/c").base!.hi);
  for (const k of parentBasePacks) expect(store.objects.has(k)).toBe(true); // pinned
  const c = await open(store, "t/c");
  const childView = await vals(c.pg);
  expect(childView.split(",").length).toBe(3000);
  // fork detaches with a full base of its own
  await c.pg.exec(`insert into t values (999999, 'mine')`);
  await drain(c.rep, { forceBase: true });
  expect(head(store, "t/c").parent).toBeNull();
  expect(store.objects.has("t/p/pins/c.json")).toBe(false);
  // now the parent's next rebase / GC frees the old packs
  await a.pg.exec(`update t set v = 'x' where id = 1`);
  await drain(a.rep, { forceBase: true });
  await a.rep.collectGarbage({ minAgeMs: 0 });
  for (const k of parentBasePacks) expect(store.objects.has(k)).toBe(false);
  // the detached fork still restores fine
  expect((await vals((await open(store, "t/c")).pg)).endsWith(",mine")).toBe(true);
}, 300_000);

test("fork of a fork pins the grandparent too", async () => {
  const store = new MemoryStore();
  const a = await open(store, "t/g");
  await a.pg.exec(`create table t(id int primary key, v text); insert into t values (1,'g');`);
  await drain(a.rep);
  await forkDatabase(store, { fromPrefix: "t/g", toPrefix: "t/f1" });
  const f1 = await open(store, "t/f1");
  await f1.pg.exec(`insert into t values (2,'f1')`);
  await drain(f1.rep);
  const r = await forkDatabase(store, { fromPrefix: "t/f1", toPrefix: "t/f2" });
  expect(r.pins.sort()).toEqual(["t/f1/pins/f2.json", "t/g/pins/f2.json"]);
  // f1 detaches (drops its own pin on g); f2 must still be restorable from g's packs
  await drain(f1.rep, { forceBase: true });
  expect(store.objects.has("t/g/pins/f1.json")).toBe(false);
  await a.pg.exec(`insert into t values (3,'g2')`);
  await drain(a.rep, { forceBase: true });
  await a.rep.collectGarbage({ minAgeMs: 0 });
  expect(await vals((await open(store, "t/f2")).pg)).toBe("g,f1");
  expect((await a.rep.listForks()).sort()).toEqual(["f2"]);
}, 300_000);

import { ownerOf, livePins } from "../src/replication/replicator";

test("ownerOf parses from the end, so tenants named b, d or n are safe", () => {
  expect(ownerOf("tenants/acme/d/000000000003-abcd1234/000000.pack")).toBe("tenants/acme");
  expect(ownerOf("tenants/b/d/000000000003-abcd1234/000000.pack")).toBe("tenants/b");
  expect(ownerOf("tenants/d/b/000000000001-abcd1234/000002.pack")).toBe("tenants/d");
  expect(ownerOf("tenants/n/n/000000000004-abcd1234.json.gz")).toBe("tenants/n");
  expect(ownerOf("x/b/n/b/000000000001-abcd1234/000000.pack")).toBe("x/b/n");
  expect(() => ownerOf("tenants/acme/HEAD")).toThrow();
});

test("forks of tenants named like key segments work end to end", async () => {
  const store = new MemoryStore();
  const a = await open(store, "t/b");
  await a.pg.exec(`create table t(id int primary key, v text); insert into t values (1,'x');`);
  await drain(a.rep);
  const r = await forkDatabase(store, { fromPrefix: "t/b", toPrefix: "t/d" });
  expect(r.pins).toEqual(["t/b/pins/d.json"]);
  expect(await vals((await open(store, "t/d")).pg)).toBe("x");
}, 120_000);

test("stale pins are pruned; a fork that is still being created keeps its pin", async () => {
  const store = new MemoryStore();
  const a = await open(store, "t/s");
  await a.pg.exec(`create table t(id int primary key, v text); insert into t values (1,'x');`);
  await drain(a.rep);
  const put = (k: string, child: string, createdAt: string) =>
    store.put(k, new TextEncoder().encode(JSON.stringify({ child, keys: ["t/s/b/x/000000.pack"], createdAt })));
  // fork died before writing its HEAD, long ago -> stale
  await put("t/s/pins/dead.json", "t/dead", new Date(Date.now() - 3600_000).toISOString());
  // fork being created right now (no HEAD yet) -> kept
  await put("t/s/pins/creating.json", "t/creating", new Date().toISOString());
  // fork that detached but whose pin cleanup failed -> stale
  await forkDatabase(store, { fromPrefix: "t/s", toPrefix: "t/detached" });
  const c = await open(store, "t/detached");
  const realDelete = store.delete.bind(store);
  store.delete = async (keys) => realDelete(keys.filter((k) => !k.includes("/pins/"))); // cleanup "fails"
  await drain(c.rep, { forceBase: true });
  store.delete = realDelete;
  expect(store.objects.has("t/s/pins/detached.json")).toBe(true);
  const live = await livePins(store, "t/s");
  expect(live.map((p) => p.child)).toEqual(["t/creating"]);
  expect(store.objects.has("t/s/pins/dead.json")).toBe(false);
  expect(store.objects.has("t/s/pins/detached.json")).toBe(false);
}, 120_000);
