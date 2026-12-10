import { test, expect } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { DOStorageFS } from "../src/fs/do-storage-fs";
import { Replicator } from "../src/replication/replicator";
import { MemoryStore } from "../src/replication/blobstore";
import { sqliteStorage, PG_CONF } from "./helpers";

type Cursor = { phase: 0 | 1; fid: number; idx: number };

/** Every chunk of the open cut, read in small pieces so cursors resume mid-list. */
function readAll(fs: DOStorageFS) {
  const out: string[] = [];
  let cur: Cursor | null = { phase: 0, fid: -1, idx: -1 };
  while (cur) {
    const r = fs.readCut(cur, 200_000);
    for (const c of r.chunks) out.push(`${c.fid}/${c.idx}@${c.ver}:${c.data.length}`);
    cur = r.next;
  }
  return out;
}

/**
 * Incremental cuts read the chunks noted as written instead of scanning fs_chunk. Whatever the
 * workload (appends, updates, truncation, file removal, rewrites during an open cut), the
 * tracked read must return exactly what a scan returns.
 */
test("tracked cuts read exactly what a scan reads", async () => {
  const storage = sqliteStorage();
  const fs = new DOStorageFS(storage, { maxDirtyBytes: 1 * 2 ** 20 });
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  await pg.exec(`create table t(id int primary key, v text); insert into t select g, md5(g::text) from generate_series(1, 20000) g;
    create table z(id int, v text); insert into z select g, repeat('z', 400) from generate_series(1, 12000) g;`);
  let lo = 0;
  let tracked = 0;
  for (let round = 0; round < 12; round++) {
    const w = round % 4;
    if (w === 0) await pg.exec(`insert into t select g, md5(g::text) from generate_series(${100000 + round * 3000}, ${100000 + round * 3000 + 2999}) g`);
    if (w === 1) await pg.exec(`update t set v = md5(v) where id % 7 = ${round % 7}`);
    if (w === 2) {
      // emptying a table and vacuuming truncates its files (tombstones or a new file id)
      await pg.exec(`delete from t where id % 11 = ${round % 11}; create table if not exists y(v text); insert into y select repeat('y', 500) from generate_series(1, 3000); delete from y;`);
      await pg.exec(`vacuum t`);
      await pg.exec(`vacuum y`);
      // dropping the tail of a large table truncates a few chunks off its end (tombstones)
      await pg.exec(`delete from z where id > (select max(id) * 0.85 from z)`);
      await pg.exec(`vacuum z`);
    }
    if (w === 3) await pg.exec(`create table x${round} as select * from t limit 500; ${round >= 4 ? `drop table x${round - 4};` : ""} checkpoint;`);
    const info = fs.beginCut(lo);
    const usedTracking = (fs as any).cutKeys !== null;
    if (usedTracking) tracked++;
    // Rewrite some chunks while the cut is open: their in-range versions move to fs_cow.
    await pg.exec(`update t set v = v || 'z' where id % 13 = ${round % 13}; checkpoint;`);
    const viaTracking = readAll(fs);
    (fs as any).cutKeys = null;
    const viaScan = readAll(fs);
    expect(viaTracking).toEqual(viaScan);
    expect(viaScan.length).toBeGreaterThan(0);
    fs.endCut();
    lo = info.hi;
  }
  // The first cut after load scans; every later one is tracked.
  expect(tracked).toBe(11);
  await pg.close();
}, 300_000);

test("tracking survives replication and restores (restore and replay force a scan)", async () => {
  const store = new MemoryStore();
  const fs = new DOStorageFS(sqliteStorage());
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  const rep = new Replicator(fs, store, { prefix: "t/ct" });
  const drain = async () => { while ((await rep.step()).more); };
  await pg.exec(`create table t(id int primary key, v text)`);
  for (let i = 0; i < 6; i++) {
    await pg.exec(`insert into t select g, md5(g::text) from generate_series(${i * 1000 + 1}, ${i * 1000 + 1000}) g; update t set v = md5(v) where id % 5 = ${i};`);
    await drain();
  }
  const sum = async (p: PGlite) => (await p.query<{ s: string }>(`select count(*) || ':' || md5(string_agg(v, ',' order by id)) s from t`)).rows[0].s;
  const expected = await sum(pg);
  await pg.close();
  await drain();
  // A fresh database restored from the bucket holds the same rows, and keeps shipping from there
  // (restored rows were not noted, so its first cut scans).
  const fs2 = new DOStorageFS(sqliteStorage());
  const rep2 = new Replicator(fs2, store, { prefix: "t/ct" });
  expect(await rep2.restore()).toBe(true);
  const pg2 = await PGlite.create({ fs: fs2, postgresqlconf: PG_CONF });
  expect(await sum(pg2)).toBe(expected);
  for (let i = 0; i < 3; i++) {
    await pg2.exec(`insert into t values (${900000 + i}, 'after-restore'); update t set v = md5(v) where id % 9 = ${i};`);
    while ((await rep2.step()).more);
  }
  const expected2 = await sum(pg2);
  await pg2.close();
  while ((await rep2.step()).more);
  const fs3 = new DOStorageFS(sqliteStorage());
  const rep3 = new Replicator(fs3, store, { prefix: "t/ct" });
  expect(await rep3.restore()).toBe(true);
  const pg3 = await PGlite.create({ fs: fs3, postgresqlconf: PG_CONF });
  expect(await sum(pg3)).toBe(expected2);
  await pg3.close();
}, 300_000);

test("storedBytesAtMost bounds the stored size without scanning", async () => {
  const fs = new DOStorageFS(sqliteStorage());
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  const actual = () => fs.storedBytes();
  await pg.exec(`create table t(id int primary key, v text)`);
  actual(); // measure once
  for (let i = 0; i < 6; i++) {
    await pg.exec(`insert into t select g, repeat(md5(g::text), 8) from generate_series(${i * 4000 + 1}, ${i * 4000 + 4000}) g`);
    if (i % 2) await pg.exec(`delete from t where id % 3 = ${i % 3}`);
    await pg.exec(`vacuum t`);
    await pg.exec(`checkpoint`);
    const bound = fs.storedBytesAtMost();
    const real = (fs as any).storage.sql.exec(`SELECT COALESCE(SUM(LENGTH(data)),0) AS b FROM fs_chunk`).toArray()[0].b;
    expect(bound).toBeGreaterThanOrEqual(Number(real));
  }
  // a scan resets the bound to the real size
  expect(fs.storedBytesAtMost()).toBeGreaterThanOrEqual(actual());
  expect(fs.storedBytesAtMost()).toBe(actual());
  await pg.close();
}, 120_000);
