import { test, expect } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { DOStorageFS } from "../src/fs/do-storage-fs";
import { Replicator } from "../src/replication/replicator";
import { S3Store } from "../src/replication/blobstore";
import { sqliteStorage, PG_CONF } from "./helpers";
import { AwsClient } from "aws4fetch";

// Runs against a local S3 emulator: `moto_server -p 5055` (set S3_TEST_ENDPOINT to override).
const endpoint = process.env.S3_TEST_ENDPOINT ?? "http://127.0.0.1:5055";
const creds = { accessKeyId: "test", secretAccessKey: "test", region: "us-east-1" };
const up = await fetch(endpoint).then(() => true, () => false);

test.skipIf(!up)("S3Store: conditional writes behave", async () => {
  const bucket = `b${Date.now()}`;
  const aws = new AwsClient({ ...creds, service: "s3" });
  expect((await aws.fetch(`${endpoint}/${bucket}`, { method: "PUT" })).ok).toBe(true);
  const s3 = new S3Store({ endpoint, bucket, ...creds });
  const e1 = await s3.put("k", new Uint8Array([1]), { ifNoneMatch: "*" });
  expect(e1).toBeTruthy();
  expect(await s3.put("k", new Uint8Array([2]), { ifNoneMatch: "*" })).toBeNull();
  const e2 = await s3.put("k", new Uint8Array([3]), { ifMatch: e1! });
  expect(e2).toBeTruthy();
  expect(await s3.put("k", new Uint8Array([4]), { ifMatch: e1! })).toBeNull();
  expect([...(await s3.get("k"))!.body]).toEqual([3]);
  await s3.put("p/x", new Uint8Array(1)); await s3.put("p/y", new Uint8Array(1));
  expect((await s3.list("p/")).map((o) => o.key).sort()).toEqual(["p/x", "p/y"]);
  await s3.delete(["p/x", "p/y"]);
  expect(await s3.list("p/")).toEqual([]);
});

test.skipIf(!up)("replicate to S3 and restore", async () => {
  const bucket = `r${Date.now()}`;
  const aws = new AwsClient({ ...creds, service: "s3" });
  await aws.fetch(`${endpoint}/${bucket}`, { method: "PUT" });
  const store = new S3Store({ endpoint, bucket, ...creds });
  const fs = new DOStorageFS(sqliteStorage());
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  const rep = new Replicator(fs, store, { prefix: "tenants/acme", packBytes: 1 << 20 });
  await pg.exec(`create table t(id int primary key, v text); insert into t select g, md5(g::text) from generate_series(1, 50000) g;`);
  while ((await rep.step()).more);
  await pg.exec(`update t set v = 'x' where id < 100`);
  while ((await rep.step()).more);
  const fs2 = new DOStorageFS(sqliteStorage());
  expect(await new Replicator(fs2, store, { prefix: "tenants/acme" }).restore()).toBe(true);
  const pg2 = await PGlite.create({ fs: fs2, postgresqlconf: PG_CONF });
  const q = `select count(*)::int c, md5(string_agg(v, ',' order by id)) s from t`;
  expect((await pg2.query(q)).rows).toEqual((await pg.query(q)).rows);
}, 300_000);

test.skipIf(!up)("S3: range reads, then evict and fault back in from S3", async () => {
  const bucket = `t${Date.now()}`;
  const aws = new AwsClient({ ...creds, service: "s3" });
  await aws.fetch(`${endpoint}/${bucket}`, { method: "PUT" });
  const store = new S3Store({ endpoint, bucket, ...creds });
  await store.put("r", new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]));
  expect([...(await store.getRange("r", 3, 4))!]).toEqual([3, 4, 5, 6]);
  expect(await store.getRange("missing", 0, 4)).toBeNull();

  const { Fetcher } = await import("../src/tiering/fetcher");
  const { createZstdCodec } = await import("../src/fs/codec");
  const fs = new DOStorageFS(sqliteStorage(), { codec: await createZstdCodec(1) });
  let pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  const rep = new Replicator(fs, store, { prefix: "tenants/cold", packBytes: 1 << 20 });
  await pg.exec(`create table t(id int primary key, v text); insert into t select g, md5(g::text) from generate_series(1, 50000) g;`);
  const want = (await pg.query(`select md5(string_agg(v, ',' order by id)) s from t`)).rows[0];
  await pg.close();
  for (let i = 0; i < 100 && (await rep.step()).more; i++);
  expect(fs.evict(Number.MAX_SAFE_INTEGER).chunks).toBeGreaterThan(5);
  const f = new Fetcher(fs, store);
  const retry = async <T>(fn: () => Promise<T>): Promise<T> => {
    for (let i = 0; ; i++) {
      try { return await fn(); } catch (e) {
        const m = fs.takeMisses();
        if (!m.length || i > 100) throw e;
        await f.fetchMisses(m);
      }
    }
  };
  pg = await retry(() => PGlite.create({ fs, postgresqlconf: PG_CONF }));
  expect(await retry(async () => (await pg.query(`select md5(string_agg(v, ',' order by id)) s from t`)).rows[0])).toEqual(want);
  expect(f.stats.requests).toBeGreaterThan(0);
}, 300_000);
