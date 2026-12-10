import { test, expect } from "bun:test";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { MemoryStore } from "../src/replication/blobstore";
import { TenantHost, type HostEnv } from "../src/node/host";
import type { RpcResult } from "../src/types";

const ok = async <T,>(p: Promise<RpcResult<T>>): Promise<T> => {
  const r = await p;
  if (!r.ok) throw new Error(`rpc failed: ${JSON.stringify(r.error)}`);
  return r.result;
};
const rows = async (h: TenantHost, t: string, sql: string) => (await ok(h.api(t).query(t, sql))).rows as any[];
const sum = async (h: TenantHost, t: string) =>
  (await rows(h, t, `select count(*)::int c, coalesce(md5(string_agg(id::text || v, ',' order by id)), '') s from t`))[0];
const segments = (s: MemoryStore, prefix: string) => [...s.objects.keys()].filter((k) => k.startsWith(`${prefix}/j/`)).sort();

function host(store: MemoryStore, env: Partial<HostEnv> = {}) {
  return new TenantHost(
    {
      PGLITE_TOKEN: "t",
      PGLITE_JOURNAL: "append",
      PGLITE_REPLICATION_DELAY_MS: "600000", // no background snapshots unless a test asks
      ...env,
    },
    { store },
  );
}

for (const mode of ["append", "objects"] as const) {
  test(`${mode}: acknowledged writes survive losing the host, with no snapshot at all`, async () => {
    const store = new MemoryStore();
    store.appendable = mode === "append";
    const a = host(store, { PGLITE_JOURNAL: mode });
    await ok(a.api("acme").exec("acme", `create table t(id int primary key, v text); insert into t select g, md5(g::text) from generate_series(1, 2000) g;`));
    for (let i = 0; i < 5; i++) await ok(a.api("acme").query("acme", `insert into t values ($1, 'x')`, [100000 + i]));
    const want = await sum(a, "acme");
    // No snapshot yet: HEAD is only the claim marker (no base).
    expect(JSON.parse(new TextDecoder().decode(store.objects.get("tenants/acme/HEAD")!.body)).base).toBeNull();
    expect(segments(store, "tenants/acme").length).toBeGreaterThan(0);

    // A new host with an empty disk: rebuilds from the journal alone.
    const b = host(store, { PGLITE_JOURNAL: mode });
    expect(await sum(b, "acme")).toEqual(want);
    await ok(b.api("acme").query("acme", `insert into t values (999999, 'b')`));

    // The old host is fenced: it can no longer acknowledge writes.
    const r = await a.api("acme").query("acme", `insert into t values (888888, 'a')`);
    expect(r.ok).toBe(false);
    expect(!r.ok && r.error.fenced).toBe(true);
    const c = host(store, { PGLITE_JOURNAL: mode });
    expect((await rows(c, "acme", `select count(*)::int c from t where id = 888888`))[0].c).toBe(0);
    expect((await rows(c, "acme", `select v from t where id = 999999`))[0].v).toBe("b");
    for (const h of [a, b, c]) await h.shutdown();
  }, 300_000);
}

test("snapshot + journal tail; the journal is trimmed behind snapshots", async () => {
  const store = new MemoryStore();
  store.appendable = true;
  const a = host(store, { PGLITE_JOURNAL: "append" });
  await ok(a.api("acme").exec("acme", `create table t(id int primary key, v text); insert into t select g, md5(g::text) from generate_series(1, 30000) g;`));
  // Many commits, tiny segments: rolls over several times.
  const small = new MemoryStore();
  small.appendable = true;
  await ok(a.api("acme").replicate("acme"));
  const head1 = JSON.parse(new TextDecoder().decode(store.objects.get("tenants/acme/HEAD")!.body));
  expect(head1.journal).toBeTruthy();
  for (let i = 0; i < 20; i++) await ok(a.api("acme").query("acme", `update t set v = 'u${i}' where id = $1`, [i + 1]));
  await ok(a.api("acme").replicate("acme"));
  // trimming happens on the replication tick; run one
  await (a as any).slots.get("acme").engine.tick();
  const head2 = JSON.parse(new TextDecoder().decode(store.objects.get("tenants/acme/HEAD")!.body));
  const segs = segments(store, "tenants/acme");
  for (const k of segs) {
    const n = Number(/(\d+)\.log$/.exec(k)![1]);
    expect(n >= head2.journal.from || k === segs[segs.length - 1]).toBe(true);
  }
  for (let i = 0; i < 3; i++) await ok(a.api("acme").query("acme", `insert into t values ($1, 'tail')`, [500000 + i]));
  const want = await sum(a, "acme");
  const b = host(store, { PGLITE_JOURNAL: "append" });
  expect(await sum(b, "acme")).toEqual(want);
  void small;
  await a.shutdown();
  await b.shutdown();
}, 300_000);

test("a restarted host keeps its disk when nobody else wrote, and rebuilds when someone did", async () => {
  const store = new MemoryStore();
  store.appendable = true;
  const dirA = mkdtempSync(join(tmpdir(), "pgs3-a-"));
  const dirB = mkdtempSync(join(tmpdir(), "pgs3-b-"));
  const a1 = host(store, { PGLITE_DATA_DIR: dirA });
  await ok(a1.api("acme").exec("acme", `create table t(id int primary key, v text); insert into t values (1, 'one');`));
  await a1.shutdown();
  const gets = store.ops.get;
  const a2 = host(store, { PGLITE_DATA_DIR: dirA });
  expect((await rows(a2, "acme", `select v from t where id = 1`))[0].v).toBe("one");
  expect(store.ops.get - gets).toBeLessThan(5); // read the journal tail, nothing else
  await ok(a2.api("acme").query("acme", `insert into t values (2, 'two')`));
  await a2.shutdown();
  // Another host takes over and writes.
  const b = host(store, { PGLITE_DATA_DIR: dirB });
  await ok(b.api("acme").query("acme", `insert into t values (3, 'three')`));
  await b.shutdown();
  // The first disk is now stale: reopening it must rebuild and see row 3.
  const a3 = host(store, { PGLITE_DATA_DIR: dirA });
  expect((await rows(a3, "acme", `select string_agg(v, ',' order by id) v from t`))[0].v).toBe("one,two,three");
  await a3.shutdown();
}, 300_000);

test("journal + tiering: evict, restart elsewhere, data intact", async () => {
  const store = new MemoryStore();
  store.appendable = true;
  const a = host(store, { PGLITE_LOCAL_MAX_MB: "1" });
  await ok(
    a.api("big").exec("big", `create table t(id int primary key, v text);
      insert into t select g, md5(g::text) || repeat(md5((g*3)::text), 5) from generate_series(1, 40000) g;`),
  );
  const ev = await ok(a.api("big").evict("big"));
  expect(ev.chunks).toBeGreaterThan(20);
  await ok(a.api("big").query("big", `update t set v = 'cold-write' where id = 777`));
  const want = await sum(a, "big");
  const b = host(store);
  expect(await sum(b, "big")).toEqual(want);
  expect((await rows(b, "big", `select v from t where id = 777`))[0].v).toBe("cold-write");
  await a.shutdown();
  await b.shutdown();
}, 300_000);

test("after a takeover the old host cannot commit a snapshot (it would carry versions from its own counter)", async () => {
  const store = new MemoryStore();
  store.appendable = true;
  const a = host(store);
  await ok(a.api("acme").exec("acme", `create table t(id int primary key, v text); insert into t values (1, 'a1');`));
  // Push A's version counter well ahead with several snapshots, then leave a change unshipped.
  for (let i = 0; i < 5; i++) {
    await ok(a.api("acme").query("acme", `update t set v = 'a${i}' where id = 1`));
    await ok(a.api("acme").replicate("acme"));
  }
  await ok(a.api("acme").query("acme", `insert into t values (2, 'a-unshipped')`));
  // B takes over (its counter starts from A's last snapshot). Its first HEAD write hits a network
  // error: it must not serve writes until it has claimed HEAD, or A could still publish.
  let armed = true;
  store.hook = (op, key) => {
    if (armed && op === "put" && key.endsWith("/HEAD")) {
      armed = false;
      throw new Error("network error");
    }
  };
  const b = host(store);
  const first = await b.api("acme").query("acme", `insert into t values (3, 'b')`);
  if (!first.ok) await ok(b.api("acme").query("acme", `insert into t values (3, 'b')`));
  store.hook = undefined;
  // A must not be able to publish a snapshot now.
  const late = await a.api("acme").replicate("acme");
  expect(late.ok).toBe(false);
  expect(!late.ok && late.error.fenced).toBe(true);
  await ok(b.api("acme").query("acme", `insert into t values (4, 'b2')`));
  const c = host(store);
  expect((await rows(c, "acme", `select string_agg(id::text, ',' order by id) v from t`))[0].v).toBe("1,2,3,4");
  for (const h of [a, b, c]) await h.shutdown();
}, 300_000);

test("an append whose response was lost does not fence the host", async () => {
  const store = new MemoryStore();
  store.appendable = true;
  const a = host(store);
  await ok(a.api("acme").exec("acme", `create table t(id int primary key, v text);`));
  // Next append lands but the caller sees a network error.
  const realAppend = store.append!;
  let armed = true;
  Object.defineProperty(store, "append", {
    get: () => async (key: string, offset: number, body: Uint8Array) => {
      const r = await realAppend(key, offset, body);
      if (armed && r) {
        armed = false;
        throw new Error("socket hang up");
      }
      return r;
    },
  });
  const first = await a.api("acme").query("acme", `insert into t values (1, 'x')`);
  expect(first.ok).toBe(false); // unknown outcome for the client...
  await ok(a.api("acme").query("acme", `insert into t values (2, 'y')`)); // ...but the host is not fenced
  const b = host(store);
  expect((await rows(b, "acme", `select count(*)::int c from t`))[0].c).toBe(2);
  await a.shutdown();
  await b.shutdown();
}, 300_000);

test("objects mode: hundreds of records replay in order", async () => {
  const store = new MemoryStore();
  const a = host(store, { PGLITE_JOURNAL: "objects" });
  await ok(a.api("acme").exec("acme", `create table t(id int primary key, v int);  insert into t values (1, 0);`));
  for (let i = 1; i <= 300; i++) await ok(a.api("acme").query("acme", `update t set v = $1 where id = 1`, [i]));
  expect(segments(store, "tenants/acme").length).toBeGreaterThan(300);
  const b = host(store, { PGLITE_JOURNAL: "objects" });
  expect((await rows(b, "acme", `select v from t where id = 1`))[0].v).toBe(300);
  await a.shutdown();
  await b.shutdown();
}, 300_000);

test("exec on cold data: one BEGIN..COMMIT block replays by itself; a partly committed one does not", async () => {
  const store = new MemoryStore();
  store.appendable = true;
  const a = host(store, { PGLITE_LOCAL_MAX_MB: "1" });
  await ok(
    a.api("acme").exec("acme", `create table t(id int primary key, v text);
      insert into t select g, md5(g::text) || repeat(md5((g*3)::text), 5) from generate_series(1, 40000) g;
      create table log(id serial primary key, note text);`),
  );
  await ok(a.api("acme").evict("acme"));
  const r = await a.api("acme").exec("acme", `BEGIN; update t set v = 'w' where id = 12345; insert into log(note) values ('one'); COMMIT;`);
  expect(r.ok).toBe(true);
  expect((await rows(a, "acme", `select count(*)::int c from log`))[0].c).toBe(1);
  await ok(a.api("acme").evict("acme"));
  const p = await a.api("acme").exec("acme", `insert into log(note) values ('two'); COMMIT; select count(*) from t where v like 'a%';`);
  if (!p.ok) expect(p.error.message).toMatch(/stay committed/);
  expect((await rows(a, "acme", `select count(*)::int c from log where note = 'two'`))[0].c).toBe(1);
  await a.shutdown();
}, 300_000);
