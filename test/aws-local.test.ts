import { test, expect, afterAll } from "bun:test";
import { AwsClient } from "aws4fetch";
import { join } from "node:path";
import { S3Store } from "../src/replication/blobstore";
import { Router, type HostRef } from "../src/node/router";
import { LocalProcessSpawner } from "../src/node/spawners";
import { createClient } from "../src/client/index";

// The AWS architecture, locally: a router, one host process per tenant, S3 (moto) holding the
// packs, the registry and the commit journal ("objects" mode; S3 Express appends are covered by
// test/journal.test.ts). Hosts keep nothing on disk: every restart rebuilds from S3.
const endpoint = process.env.S3_TEST_ENDPOINT ?? "http://127.0.0.1:5055";
const up = await fetch(endpoint).then(() => true, () => false);
const creds = { accessKeyId: "test", secretAccessKey: "test", region: "us-east-1" };
const bucket = `aws${Date.now()}`;

const spawners: LocalProcessSpawner[] = [];
const servers: { stop(): void }[] = [];
afterAll(() => {
  for (const s of spawners) s.stopAll();
  for (const s of servers) s.stop();
});

async function setup(hostEnv: Record<string, string> = {}) {
  const aws = new AwsClient({ ...creds, service: "s3" });
  await aws.fetch(`${endpoint}/${bucket}`, { method: "PUT" });
  const store = new S3Store({ endpoint, bucket, ...creds });
  const spawner = new LocalProcessSpawner({
    entry: join(import.meta.dir, "../src/node/main.ts"),
    env: {
      PGLITE_TOKEN: "tok",
      S3_BUCKET: bucket,
      S3_ENDPOINT: endpoint,
      S3_REGION: "us-east-1",
      S3_ACCESS_KEY_ID: "test",
      S3_SECRET_ACCESS_KEY: "test",
      PGLITE_JOURNAL: "objects",
      PGLITE_EXTENSIONS: "pg_trgm",
      PGLITE_REPLICATION_DELAY_MS: "500",
      ...hostEnv,
    },
  });
  spawners.push(spawner);
  const router = new Router({ store, spawner, secret: "tok" });
  const server = Bun.serve({ port: 0, fetch: router.fetch, idleTimeout: 255 });
  servers.push(server);
  const client = createClient({ url: `http://127.0.0.1:${server.port}`, token: "tok", timeoutMs: 120_000 });
  return { store, spawner, router, client, url: `http://127.0.0.1:${server.port}` };
}

const owner = async (store: S3Store, tenant: string): Promise<HostRef> =>
  JSON.parse(new TextDecoder().decode((await store.get(`tenants/${tenant}/OWNER`))!.body));

test.skipIf(!up)("router starts a host per tenant; kill -9 the host, no acknowledged write is lost", async () => {
  const { store, spawner, router, client } = await setup();
  const t = client.tenant("acme");
  await t.exec(`create table t(id int primary key, v text); insert into t select g, md5(g::text) from generate_series(1, 5000) g;`);
  for (let i = 0; i < 10; i++) await t.query(`insert into t values ($1, 'acked')`, [100000 + i]);
  const want = (await t.query(`select count(*)::int c, md5(string_agg(id || v, ',' order by id)) s from t`)).rows[0];
  const h1 = await owner(store, "acme");
  expect(router.stats.spawned).toBe(1);

  spawner.crash(h1); // like losing the machine: no shutdown, no flush
  await new Promise((r) => setTimeout(r, 200));
  const after = (await t.query(`select count(*)::int c, md5(string_agg(id || v, ',' order by id)) s from t`)).rows[0];
  expect(after).toEqual(want);
  const h2 = await owner(store, "acme");
  expect(h2.id).not.toBe(h1.id);
  expect(router.stats.replaced).toBe(1);

  // Other tenants get their own hosts.
  await client.tenant("globex").exec(`create table g(x int); insert into g values (1);`);
  expect((await owner(store, "globex")).id).not.toBe(h2.id);
}, 300_000);

test.skipIf(!up)("a takeover fences the old host; the router follows the registry and nothing is applied twice", async () => {
  const { store, spawner, client } = await setup();
  const t = client.tenant("fence");
  await t.exec(`create table t(id int primary key, v text); insert into t values (1, 'one');`);
  const old = await owner(store, "fence");
  // Another router replaces the host (e.g. it thought the old one was dead).
  const fresh = await spawner.spawn("fence");
  const cur = await store.get("tenants/fence/OWNER");
  await store.put("tenants/fence/OWNER", new TextEncoder().encode(JSON.stringify(fresh)), { ifMatch: cur!.etag });
  // Warm the new host so its journal seal lands now.
  await fetch(`${fresh.endpoint}/v1/tenants/fence/status`, { headers: { authorization: "Bearer tok" } });
  const r0 = await fetch(`${fresh.endpoint}/v1/tenants/fence/query`, {
    method: "POST", headers: { authorization: "Bearer tok", "content-type": "application/json" }, body: JSON.stringify({ sql: "select 1" }),
  });
  expect(r0.ok).toBe(true);
  // The old host can no longer acknowledge writes.
  const direct = await fetch(`${old.endpoint}/v1/tenants/fence/query`, {
    method: "POST", headers: { authorization: "Bearer tok", "content-type": "application/json" },
    body: JSON.stringify({ sql: "insert into t values (2, 'stale')" }),
  });
  expect(direct.status).toBe(409);
  // Through this router (which still caches the old host): fenced -> re-resolve -> new host.
  await t.query(`insert into t values (3, 'three')`);
  const rows = (await t.query<{ v: string }>(`select string_agg(v, ',' order by id) v from t`)).rows[0].v;
  expect(rows).toBe("one,three");
}, 300_000);

test.skipIf(!up)("idle hosts exit; the next request starts a host that rebuilds from S3 (snapshot + journal)", async () => {
  const { store, client } = await setup({ PGLITE_IDLE_EXIT_MS: "2500" });
  const t = client.tenant("sleepy");
  await t.exec(`create table t(id int primary key, v text); insert into t select g, 'v' || g from generate_series(1, 20000) g;`);
  await t.replicate(); // a snapshot...
  await t.query(`update t set v = 'after-snapshot' where id = 7`); // ...plus a journal tail
  const h1 = await owner(store, "sleepy");
  await new Promise((r) => setTimeout(r, 4500));
  const down = await fetch(`${h1.endpoint}/healthz`).then(() => false, () => true);
  expect(down).toBe(true);
  expect((await t.query<{ v: string }>(`select v from t where id = 7`)).rows[0].v).toBe("after-snapshot");
  expect((await t.query<{ c: number }>(`select count(*)::int c from t`)).rows[0].c).toBe(20000);
  // Fork through the router: the child gets its own host and reads the parent's data lazily.
  await t.replicate();
  const child = await t.fork("sleepy-pr");
  expect((await child.query<{ c: number }>(`select count(*)::int c from t`)).rows[0].c).toBe(20000);
  expect((await owner(store, "sleepy-pr")).id).not.toBe((await owner(store, "sleepy")).id);
}, 300_000);

test.skipIf(!up)("unauthenticated requests never start a host", async () => {
  const { router, url } = await setup();
  const r = await fetch(`${url}/v1/tenants/nobody/query`, { method: "POST", body: "{}" });
  expect(r.status).toBe(401);
  expect(router.stats.spawned).toBe(0);
});

test.skipIf(!up)("two routers race to start a host: the registered one wins even if the loser sealed last", async () => {
  const { store, spawner, client } = await setup();
  const t = client.tenant("race");
  await t.exec(`create table t(id int primary key, v text); insert into t values (1, 'one');`);
  const winner = await owner(store, "race");
  // A losing router's host: it recovers the tenant (sealing the journal after the winner) and
  // is then stopped without ever being registered.
  const loser = await spawner.spawn("race");
  await fetch(`${loser.endpoint}/v1/tenants/race/query`, {
    method: "POST", headers: { authorization: "Bearer tok", "content-type": "application/json" }, body: JSON.stringify({ sql: "select 1" }),
  });
  await spawner.stop(loser);
  // The winner is fenced by that seal, but it is still the registered owner: it reclaims.
  await t.query(`insert into t values (2, 'two')`);
  expect((await t.query<{ v: string }>(`select string_agg(v, ',' order by id) v from t`)).rows[0].v).toBe("one,two");
  expect((await owner(store, "race")).id).toBe(winner.id);
}, 300_000);
