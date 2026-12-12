import { test, expect } from "bun:test";
import { pgTable, serial, text, integer, boolean, timestamp, jsonb, bigint, vector, index } from "drizzle-orm/pg-core";
import { eq, sql, desc, cosineDistance } from "drizzle-orm";
import { createClient, PgliteS3Error } from "../src/client/index";
import { drizzleTenant } from "../src/client/drizzle";

// Requires `wrangler dev` of example/ on :8787 (PGLITE_TOKEN=dev-token). Skipped otherwise.
const url = process.env.PGLITE_URL ?? "http://127.0.0.1:8787";
const up = await fetch(`${url}/healthz`).then((r) => r.ok, () => false);
const client = createClient({ url, token: "dev-token" });

const users = pgTable("users", {
  id: serial("id").primaryKey(),
  name: text("name").notNull(),
  age: integer("age"),
  active: boolean("active").default(true),
  meta: jsonb("meta").$type<{ tags: string[] }>(),
  createdAt: timestamp("created_at", { withTimezone: true }).defaultNow().notNull(),
  big: bigint("big", { mode: "number" }),
});

test.skipIf(!up)("drizzle over HTTP, per tenant, with migrations-style batches", async () => {
  const tenantId = `drz-${Date.now()}`;
  const t = client.tenant(tenantId);
  await t.transaction([
    { sql: `create table users(id serial primary key, name text not null, age int, active boolean default true, meta jsonb, created_at timestamptz not null default now(), big bigint)` },
    { sql: `create index on users(name)` },
  ]);
  const db = drizzleTenant(t, { schema: { users } });
  const inserted = await db.insert(users).values([
    { name: "ada", age: 36, meta: { tags: ["math"] }, big: 9007199254740991 },
    { name: "linus", age: 54, active: false, meta: { tags: ["kernel"] } },
  ]).returning();
  expect(inserted.length).toBe(2);
  expect(inserted[0].createdAt).toBeInstanceOf(Date);
  const rows = await db.select().from(users).where(eq(users.active, true));
  expect(rows).toHaveLength(1);
  expect(rows[0]).toMatchObject({ name: "ada", age: 36, active: true, meta: { tags: ["math"] }, big: 9007199254740991 });
  await db.update(users).set({ age: sql`${users.age} + 1` }).where(eq(users.name, "linus"));
  const [l] = await db.select({ age: users.age }).from(users).where(eq(users.name, "linus"));
  expect(l.age).toBe(55);
  const agg = await db.select({ n: sql<number>`count(*)::int` }).from(users);
  expect(agg[0].n).toBe(2);
  const ex = await db.execute(sql`select name from users order by id desc limit 1`);
  expect((ex as any).rows?.[0]?.name ?? (ex as any)[0]?.name).toBe("linus");
  // atomic batch: second statement fails -> nothing applied
  await expect(t.transaction([{ sql: `insert into users(name) values ('x')` }, { sql: `insert into nope values (1)` }])).rejects.toBeInstanceOf(PgliteS3Error);
  expect((await t.query<{ c: number }>(`select count(*)::int c from users`)).rows[0].c).toBe(2);
  // SQL errors come back structured
  try { await t.query(`select * from users where`); } catch (e: any) { expect(e.code).toBe("42601"); expect(e.status).toBe(400); }
}, 120_000);

const docs = pgTable("docs", {
  id: integer("id").primaryKey(),
  body: text("body").notNull(),
  emb: vector("emb", { dimensions: 3 }),
}, (t) => [index("docs_emb").using("hnsw", t.emb.op("vector_cosine_ops"))]);

test.skipIf(!up)("pgvector through drizzle and raw params", async () => {
  const t = client.tenant(`vec-${Date.now()}`);
  await t.exec(`create extension if not exists vector; create table docs(id int primary key, body text not null, emb vector(3)); create index docs_emb on docs using hnsw (emb vector_cosine_ops);`);
  const db = drizzleTenant(t, { schema: { docs } });
  await db.insert(docs).values([
    { id: 1, body: "x axis", emb: [1, 0, 0] },
    { id: 2, body: "y axis", emb: [0, 1, 0] },
  ]);
  // A plain JS array binds to a vector parameter without drizzle too.
  await t.query(`insert into docs values ($1, $2, $3)`, [3, "mostly x", [0.9, 0.1, 0]]);
  // Float32Array goes over JSON as a plain array.
  await t.query(`insert into docs values ($1, $2, $3)`, [4, "z axis", new Float32Array([0, 0, 1])]);
  const q = [1, 0.05, 0];
  const near = await db.select({ id: docs.id, emb: docs.emb, d: cosineDistance(docs.emb, q) }).from(docs).orderBy(cosineDistance(docs.emb, q)).limit(2);
  expect(near.map((r) => r.id)).toEqual([1, 3]);
  expect(near[0].emb).toEqual([1, 0, 0]);
}, 120_000);

test.skipIf(!up)("tenants are isolated and run concurrently", async () => {
  const ids = Array.from({ length: 6 }, (_, i) => `iso-${Date.now()}-${i}`);
  await Promise.all(ids.map(async (id, i) => {
    const t = client.tenant(id);
    await t.exec(`create table k(v int); insert into k select generate_series(1, ${(i + 1) * 100});`);
  }));
  const counts = await Promise.all(ids.map(async (id) => (await client.tenant(id).query<{ c: number }>(`select count(*)::int c from k`)).rows[0].c));
  expect(counts).toEqual([100, 200, 300, 400, 500, 600]);
}, 300_000);

test.skipIf(!up)("auth and validation", async () => {
  const bad = createClient({ url, token: "nope" }).tenant("x");
  await expect(bad.query("select 1")).rejects.toMatchObject({ status: 401 });
  await expect(client.tenant("../etc").query("select 1")).rejects.toMatchObject({ status: 400 });
});

import { migrateTenant } from "../src/client/drizzle";
const posts = pgTable("posts", { id: serial("id").primaryKey(), title: text("title").notNull(), publishedAt: timestamp("published_at", { withTimezone: true }), views: integer("views").notNull().default(0) });

test.skipIf(!up)("drizzle-kit migrations apply per tenant, idempotently", async () => {
  const t = client.tenant(`mig-${Date.now()}`);
  const db = drizzleTenant(t, { schema: { posts } });
  await migrateTenant(db, t, { migrationsFolder: new URL("./fixtures/drizzle", import.meta.url).pathname });
  await migrateTenant(db, t, { migrationsFolder: new URL("./fixtures/drizzle", import.meta.url).pathname }); // no-op
  await db.insert(posts).values({ title: "hello", publishedAt: new Date("2026-01-02T03:04:05Z") });
  const [p] = await db.select().from(posts);
  expect(p).toMatchObject({ title: "hello", views: 0 });
  expect(p.publishedAt?.toISOString()).toBe("2026-01-02T03:04:05.000Z");
}, 120_000);

test.skipIf(!up)("destroy removes the tenant everywhere", async () => {
  const id = `del-${Date.now()}`;
  const t = client.tenant(id);
  await t.exec(`create table x(v int); insert into x values (42);`);
  await t.replicate();
  const wrong = await fetch(`${url}/v1/tenants/${id}/destroy`, { method: "POST", headers: { authorization: "Bearer dev-token" }, body: JSON.stringify({ confirm: "wrong" }) });
  expect(wrong.status).toBe(400);
  expect((await t.query<{ v: number }>(`select v from x`)).rows[0].v).toBe(42); // still there
  const r = await t.destroy();
  expect(r.destroyed).toBe(id);
  expect(r.objectsDeleted).toBeGreaterThan(0);
  // a fresh database comes up empty (nothing restored from the bucket)
  await expect(t.query(`select * from x`)).rejects.toMatchObject({ code: "42P01" });
}, 120_000);

test.skipIf(!up)("fork over HTTP: isolation, point-in-time, destroy guards, detach", async () => {
  const id = `fk-${Date.now()}`;
  const main = client.tenant(id);
  await main.exec(`create table t(id int primary key, v text); insert into t values (1,'a');`);
  await main.replicate();
  await main.exec(`insert into t values (2,'b');`);
  // fork the current state (includes the unreplicated write)
  const dev = await main.fork(`${id}-dev`);
  expect((await dev.query<{ v: string }>(`select string_agg(v, ',' order by id) v from t`)).rows[0].v).toBe("a,b");
  await dev.exec(`insert into t values (3,'dev')`);
  expect((await main.query<{ c: number }>(`select count(*)::int c from t`)).rows[0].c).toBe(2);
  // point in time: first version had only 'a'
  const h = await main.history();
  expect(h.forks).toEqual([`${id}-dev`]);
  const old = await main.fork(`${id}-old`, { at: h.versions[0].hi });
  expect((await old.query<{ v: string }>(`select string_agg(v, ',' order by id) v from t`)).rows[0].v).toBe("a");
  // fork target must be new; bad version rejected
  await expect(main.fork(`${id}-dev`)).rejects.toMatchObject({ status: 409 });
  await expect(main.fork(`${id}-x`, { at: 987654321 })).rejects.toMatchObject({ status: 400 });
  // parent with live forks can't be destroyed
  await expect(main.destroy()).rejects.toMatchObject({ status: 409 });
  // destroying one fork releases its pin; detaching the other releases its pin
  await old.destroy();
  await dev.detach();
  expect((await main.history()).forks).toEqual([]);
  await main.destroy();
  // the detached fork is fully independent
  expect((await dev.query<{ v: string }>(`select string_agg(v, ',' order by id) v from t`)).rows[0].v).toBe("a,b,dev");
  await dev.destroy();
}, 300_000);

import { tenantToken } from "../src/client/index";

test.skipIf(!up)("tenant tokens are limited to one tenant and to data routes", async () => {
  const id = `tok-${Date.now()}`;
  await client.tenant(id).exec(`create table k(v int); insert into k values (7);`);
  const scoped = createClient({ url, token: await tenantToken("dev-token", id) });
  expect((await scoped.tenant(id).query<{ v: number }>(`select v from k`)).rows[0].v).toBe(7);
  await expect(scoped.tenant(`${id}-other`).query(`select 1`)).rejects.toMatchObject({ status: 401 });
  await expect(scoped.tenant(id).fork(`${id}-f`)).rejects.toMatchObject({ status: 403 });
  await expect(scoped.tenant(id).destroy()).rejects.toMatchObject({ status: 403 });
  expect((await scoped.tenant(id).history()).forks).toEqual([]);
  await client.tenant(id).destroy();
}, 120_000);

test.skipIf(!up)("tiering in workerd: evict to R2, fault back in, lazy fork and detach", async () => {
  const id = `tier-${Date.now()}`;
  const t = client.tenant(id);
  await t.exec(`create table t(id int primary key, v text);
    insert into t select g, md5(g::text) || repeat(md5((g*3)::text), 5) from generate_series(1, 60000) g;
    create index on t(v);`);
  const sum = `select count(*)::int c, md5(string_agg(id::text || v, ',' order by id)) s from t`;
  const want = (await t.query(sum)).rows[0];
  const ev = await t.evict();
  expect(ev.chunks).toBeGreaterThan(50);
  let st = await t.status();
  expect(st.booted).toBe(false); // eviction shut Postgres down
  expect(st.tiering!.remoteChunks).toBeGreaterThan(50);
  // Point lookup: faults in a little. Full scan: converges, same answer.
  expect((await t.query(`select id from t where id = 4242`)).rows[0]).toEqual({ id: 4242 });
  st = await t.status();
  expect(st.tiering!.remoteChunks).toBeGreaterThan(20);
  expect((await t.query(sum)).rows[0]).toEqual(want);
  st = await t.status();
  expect(st.tiering!.fetch.requests).toBeGreaterThan(0);
  // Writes after eviction, replicated.
  await t.exec(`update t set v = 'x' where id % 1000 = 0`);
  const want2 = (await t.query(sum)).rows[0];
  await t.replicate();

  // Lazy fork: the child boots from indexes and pulls data on demand.
  const child = await t.fork(`${id}-c`);
  expect((await child.query(sum)).rows[0]).toEqual(want2);
  const cs = await child.status();
  expect(cs.tiering!.fetch.chunks).toBeGreaterThan(0);
  await child.exec(`insert into t values (9999999, 'child')`);
  await expect(t.destroy()).rejects.toThrow(/forks still read/);
  await child.detach();
  await t.destroy();
  expect((await child.query(`select count(*)::int c from t`)).rows[0].c).toBe(60001);
  // A cold restart of the detached child, with the parent gone: wipe its object and restore.
  await child.resetFromRemote();
  expect((await child.query(`select v from t where id = 9999999`)).rows[0].v).toBe("child");
  await child.destroy();
}, 600_000);
