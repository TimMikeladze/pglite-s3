import { test, expect } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { DOStorageFS } from "../src/fs/do-storage-fs";
import { sqliteStorage, PG_CONF } from "./helpers";
import { rmSync } from "node:fs";

test("PGlite on DOStorageFS: init, write, reopen, read", async () => {
  const file = `/tmp/fs-test-${Date.now()}.sqlite`;
  {
    const storage = sqliteStorage(file);
    const fs = new DOStorageFS(storage);
    expect(fs.isEmpty()).toBe(true);
    const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
    await pg.exec(`create table t(id int primary key, body text); insert into t select g, md5(g::text) from generate_series(1, 20000) g;`);
    expect((await pg.query<{ c: number }>(`select count(*)::int c from t`)).rows[0].c).toBe(20000);
    await pg.close();
    storage.db.close();
  }
  {
    const storage = sqliteStorage(file);
    const fs = new DOStorageFS(storage);
    expect(fs.isEmpty()).toBe(false);
    const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
    const r = await pg.query<{ c: number; s: string }>(`select count(*)::int c, max(body) s from t`);
    expect(r.rows[0].c).toBe(20000);
    await pg.exec(`update t set body = 'x' where id <= 100; delete from t where id > 19000;`);
    await pg.exec(`vacuum full t`);
    await pg.exec(`vacuum t`);
    expect((await pg.query<{ c: number }>(`select count(*)::int c from t where body='x'`)).rows[0].c).toBe(100);
    await pg.close();
    storage.db.close();
  }
  rmSync(file, { force: true });
}, 120_000);

test("crash without close: state after last completed query survives", async () => {
  const file = `/tmp/fs-crash-${Date.now()}.sqlite`;
  {
    const storage = sqliteStorage(file);
    const pg = await PGlite.create({ fs: new DOStorageFS(storage), postgresqlconf: PG_CONF });
    await pg.exec(`create table c(id serial primary key, v text); insert into c(v) select 'a' from generate_series(1,5000);`);
    await pg.query(`insert into c(v) values ('last')`);
    // simulate the DO being killed: no close(), no checkpoint
    storage.db.close();
  }
  {
    const storage = sqliteStorage(file);
    const pg = await PGlite.create({ fs: new DOStorageFS(storage), postgresqlconf: PG_CONF });
    const r = await pg.query<{ c: number; l: number }>(`select count(*)::int c, count(*) filter (where v='last')::int l from c`);
    expect(r.rows[0]).toEqual({ c: 5001, l: 1 });
    await pg.close();
    storage.db.close();
  }
  rmSync(file, { force: true });
}, 120_000);

test("small cache: eviction + mid-query flushes keep data intact (~60MB DB)", async () => {
  const file = `/tmp/fs-big-${Date.now()}.sqlite`;
  const storage = sqliteStorage(file);
  const fs = new DOStorageFS(storage, { cacheBytes: 2 * 2 ** 20, maxDirtyBytes: 1 * 2 ** 20 });
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF });
  await pg.exec(`create table big(id int primary key, a text, b text)`);
  await pg.exec(`insert into big select g, repeat(md5(g::text), 8), md5((g*7)::text) from generate_series(1, 150000) g`);
  await pg.exec(`create index big_b on big(b)`);
  await pg.exec(`checkpoint`);
  const r = await pg.query<{ c: number; s: string }>(`select count(*)::int c, md5(string_agg(b, ',' order by id)) s from big`);
  const size = (await pg.query<{ s: string }>(`select pg_size_pretty(pg_database_size(current_database())) s`)).rows[0].s;
  console.log("db size", size, "stored", (fs.storedBytes() / 2 ** 20).toFixed(1), "MB", fs.stats);
  expect(fs.stats.flushes).toBeGreaterThan(10);
  storage.db.close(); // crash
  const storage2 = sqliteStorage(file);
  const pg2 = await PGlite.create({ fs: new DOStorageFS(storage2), postgresqlconf: PG_CONF });
  const r2 = await pg2.query<{ c: number; s: string }>(`select count(*)::int c, md5(string_agg(b, ',' order by id)) s from big`);
  expect(r2.rows[0]).toEqual(r.rows[0]);
  const idx = await pg2.query<{ c: number }>(`select count(*)::int c from big where b = md5((777*7)::text)`);
  expect(idx.rows[0].c).toBe(1);
  await pg2.close();
  storage2.db.close();
  rmSync(file, { force: true });
}, 300_000);
