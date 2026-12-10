import { test, expect } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { DOStorageFS, CHUNK_SIZE } from "../src/fs/do-storage-fs";
import { createZstdCodec, encodeChunk, decodeChunkInto } from "../src/fs/codec";
import { Replicator } from "../src/replication/replicator";
import { MemoryStore } from "../src/replication/blobstore";
import { sqliteStorage, PG_CONF } from "./helpers";

const zstd = await createZstdCodec(1);

test("encode/decode round trip; incompressible data stays raw", () => {
  const text = new TextEncoder().encode("customer invoice paid ".repeat(3000)).slice(0, CHUNK_SIZE);
  const rnd = crypto.getRandomValues(new Uint8Array(CHUNK_SIZE));
  for (const raw of [text, rnd]) {
    const stored = encodeChunk(raw, zstd);
    const out = new Uint8Array(CHUNK_SIZE);
    decodeChunkInto(stored, out, zstd);
    expect(Buffer.compare(Buffer.from(out.subarray(0, raw.length)), Buffer.from(raw))).toBe(0);
  }
  expect(encodeChunk(text, zstd)[0]).toBe(1);
  expect(encodeChunk(text, zstd).length).toBeLessThan(text.length / 10);
  expect(encodeChunk(rnd, zstd)[0]).toBe(0);
});

test("PGlite on compressed chunks: write, crash, reopen, same answers, smaller storage", async () => {
  const sizes: Record<string, number> = {};
  const answers: Record<string, unknown> = {};
  for (const mode of ["raw", "zstd"] as const) {
    const file = `/tmp/codec-${mode}-${Date.now()}.sqlite`;
    let st = sqliteStorage(file);
    const codec = mode === "zstd" ? zstd : undefined;
    const pg = await PGlite.create({ fs: new DOStorageFS(st, { codec, cacheBytes: 2 * 2 ** 20, maxDirtyBytes: 2 ** 20 }), postgresqlconf: PG_CONF });
    await pg.exec(`create table e(id int primary key, kind text, props jsonb)`);
    await pg.exec(`insert into e select g, (array['view','click','buy'])[1+g%3], jsonb_build_object('path','/app/page/'||(g%500),'ms',g%900,'ua','Mozilla/5.0 (Macintosh)') from generate_series(1,100000) g`);
    await pg.exec(`create index on e(kind)`);
    await pg.exec(`checkpoint`);
    st.db.close();
    st = sqliteStorage(file);
    const fs = new DOStorageFS(st, { codec });
    const pg2 = await PGlite.create({ fs, postgresqlconf: PG_CONF });
    answers[mode] = (await pg2.query(`select count(*)::int c, md5(string_agg(props::text, ',' order by id)) s, count(*) filter (where kind='buy')::int b from e`)).rows[0];
    sizes[mode] = fs.storedBytes();
    await pg2.close();
    st.db.close();
  }
  expect(answers.zstd).toEqual(answers.raw);
  console.log("stored MB raw", (sizes.raw / 2 ** 20).toFixed(1), "zstd", (sizes.zstd / 2 ** 20).toFixed(1));
  expect(sizes.zstd).toBeLessThan(sizes.raw / 2);
}, 300_000);

test("replication with compressed chunks, and restoring legacy (format 1) packs into a compressed store", async () => {
  const store = new MemoryStore();
  // legacy writer: force format 1 by pre-seeding raw chunk data without a recorded format
  const legacy = sqliteStorage();
  legacy.sql.exec(`CREATE TABLE fs_chunk(fid INTEGER NOT NULL, idx INTEGER NOT NULL, ver INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY(fid, idx)) WITHOUT ROWID`);
  legacy.sql.exec(`INSERT INTO fs_chunk VALUES (999999, 0, 0, x'00')`);
  const fsA = new DOStorageFS(legacy);
  expect(fsA.chunkFormat).toBe(1);
  legacy.sql.exec(`DELETE FROM fs_chunk WHERE fid=999999`);
  const pgA = await PGlite.create({ fs: fsA, postgresqlconf: PG_CONF });
  await pgA.exec(`create table t(id int primary key, v text); insert into t select g, repeat('abc', 50) from generate_series(1, 20000) g;`);
  const repA = new Replicator(fsA, store, { prefix: "t/legacy" });
  while ((await repA.step()).more);
  const want = (await pgA.query(`select count(*)::int c, md5(string_agg(v, ',' order by id)) s from t`)).rows[0];
  // restore into a new, compressed store
  const fsB = new DOStorageFS(sqliteStorage(), { codec: zstd });
  expect(fsB.chunkFormat).toBe(2);
  await new Replicator(fsB, store, { prefix: "t/legacy" }).restore();
  const pgB = await PGlite.create({ fs: fsB, postgresqlconf: PG_CONF });
  expect((await pgB.query(`select count(*)::int c, md5(string_agg(v, ',' order by id)) s from t`)).rows[0]).toEqual(want);
  // and the compressed store replicates and restores itself
  await pgB.exec(`insert into t values (999999, 'zstd')`);
  const repB = new Replicator(fsB, store, { prefix: "t/z" });
  while ((await repB.step()).more);
  const fsC = new DOStorageFS(sqliteStorage(), { codec: zstd });
  await new Replicator(fsC, store, { prefix: "t/z" }).restore();
  const pgC = await PGlite.create({ fs: fsC, postgresqlconf: PG_CONF });
  expect((await pgC.query(`select v from t where id = 999999`)).rows[0]).toEqual({ v: "zstd" });
}, 300_000);
