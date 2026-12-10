import { test, expect } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { DOStorageFS } from "../src/fs/do-storage-fs";
import { createZstdCodec } from "../src/fs/codec";
import { sqliteStorage, PG_CONF } from "./helpers";
import { rmSync } from "node:fs";

/**
 * Data pages are persisted later than the WAL that covers them (deferDataWrites). Crash at many
 * points, including right after checkpoints, and check every acknowledged transfer survived and
 * money was neither created nor lost.
 */
test("deferred data writes: crashes at random points lose no acknowledged commit", async () => {
  const file = `/tmp/defer-crash-${Date.now()}.sqlite`;
  const codec = await createZstdCodec(1);
  const conf = [...PG_CONF, "max_wal_size=32MB", "min_wal_size=32MB", "full_page_writes=off"];
  let storage = sqliteStorage(file);
  let pg = await PGlite.create({ fs: new DOStorageFS(storage, { codec, maxDirtyBytes: 2 * 2 ** 20 }), postgresqlconf: conf });
  await pg.exec(`create table acct(id int primary key, bal bigint not null, pad text);
    insert into acct select g, 1000, repeat('x', 200) from generate_series(1, 20000) g;
    create table log(n int primary key);`);
  await pg.exec(`checkpoint`);
  let acked = 0;
  let seed = 7;
  const rnd = (m: number) => ((seed = (seed * 1103515245 + 12345) % 2 ** 31) % m);
  for (let round = 0; round < 8; round++) {
    const n = 150 + rnd(400);
    for (let i = 0; i < n; i++) {
      const a = 1 + rnd(20000), b = 1 + rnd(20000), amt = 1 + rnd(50);
      await pg.transaction(async (tx) => {
        await tx.query(`update acct set bal = bal - $2 where id = $1`, [a, amt]);
        await tx.query(`update acct set bal = bal + $2 where id = $1`, [b, amt]);
        await tx.query(`insert into log values ($1)`, [acked + 1]);
      });
      // PGlite does not sync after a transaction's COMMIT; TenantEngine does (see withFaults).
      await pg.syncToFs();
      acked++;
      if (rnd(97) === 0) await pg.exec(`checkpoint`);
      // reads that set hint bits / prune between writes
      if (rnd(5) === 0) await pg.query(`select bal from acct where id = $1`, [1 + rnd(20000)]);
    }
    // crash: abandon the instance without closing or flushing, reopen from what was persisted
    storage.db.close();
    storage = sqliteStorage(file);
    pg = await PGlite.create({ fs: new DOStorageFS(storage, { codec, maxDirtyBytes: 2 * 2 ** 20 }), postgresqlconf: conf });
    const r = await pg.query<{ s: string; c: number }>(`select (select sum(bal) from acct)::text s, (select count(*)::int from log) c`);
    expect(r.rows[0].c).toBe(acked);
    expect(r.rows[0].s).toBe(String(20000 * 1000));
  }
  await pg.close();
  storage.db.close();
  rmSync(file, { force: true });
}, 600_000);

test("engine: a transaction is on disk when acknowledged, with no journal (Cloudflare mode)", async () => {
  const { TenantHost } = await import("../src/node/host");
  const { MemoryStore } = await import("../src/replication/blobstore");
  const { mkdtempSync } = await import("node:fs");
  const { tmpdir } = await import("node:os");
  const { join } = await import("node:path");
  const dir = mkdtempSync(join(tmpdir(), "defer-engine-"));
  const store = new MemoryStore();
  const env = { PGLITE_TOKEN: "t", PGLITE_DATA_DIR: dir, PGLITE_REPLICATION_DELAY_MS: "600000" };
  const a = new TenantHost(env, { store });
  const ok = async (p: Promise<any>) => {
    const r = await p;
    if (!r.ok) throw new Error(JSON.stringify(r.error));
    return r.result;
  };
  await ok(a.api("acme").exec("acme", `create table t(id int primary key)`));
  await ok(a.api("acme").transaction("acme", [{ sql: `insert into t values (1)` }, { sql: `insert into t values (2)` }]));
  // Crash: a second host opens the same local files while the first never flushes again.
  const b = new TenantHost(env, { store });
  const r = await ok(b.api("acme").query("acme", `select count(*)::int c from t`));
  expect(r.rows[0].c).toBe(2);
  await b.shutdown();
}, 120_000);
