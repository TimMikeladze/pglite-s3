/** Object-store operations per replication ship under a steady write load. */
import { PGlite } from "@electric-sql/pglite";
import { DOStorageFS } from "../src/fs/do-storage-fs";
import { createZstdCodec } from "../src/fs/codec";
import { Replicator } from "../src/replication/replicator";
import { MemoryStore } from "../src/replication/blobstore";
import { bunSqliteStorage } from "../src/node/sqlite-storage";
import type { SyncStorage } from "../src/fs/storage";
let rowsWritten = 0;
function counting(): SyncStorage {
  const inner = bunSqliteStorage();
  return {
    sql: { exec(q: string, ...b: unknown[]) {
      if (!/^\s*(SELECT|WITH|PRAGMA)/i.test(q)) { const st = (inner as any).db.query(q); const r = st.run(...(b as any[])); rowsWritten += r.changes; return { toArray: () => [] }; }
      return inner.sql.exec(q, ...b);
    } } as any,
    transactionSync: (fn) => inner.transactionSync(fn),
  };
}
import { DEFAULT_POSTGRESQL_CONF } from "../src/config";
const store = new MemoryStore();
const fs = new DOStorageFS(counting(), { codec: await createZstdCodec(1) });
const pg = await PGlite.create({ fs, postgresqlconf: DEFAULT_POSTGRESQL_CONF });
const rep = new Replicator(fs, store, { prefix: "t/x", packBytes: 2 * 2 ** 20 });
await pg.exec(`create table t(id int primary key, v text, n int); insert into t select g, md5(g::text), g % 100 from generate_series(1, 100000) g;`);
while ((await rep.step()).more);
const o0 = { ...store.ops };
let rowsShip = 0, rowsWrites = 0;
let id = 200000, ships = 0, bytes0 = [...store.objects.values()].reduce((n, o) => n + o.body.length, 0);
for (let s = 0; s < 40; s++) {
  // ~2s of writes at 100 commits/s, then a ship (the default 2s batch window)
  const a = rowsWritten;
  for (let i = 0; i < Number(process.env.N ?? 200); i++) await pg.query(`insert into t values ($1, 'x', 1)`, [id++]);
  for (let i = 0; i < Number(process.env.U ?? 20); i++) await pg.query(`update t set n = n + 1 where id = $1`, [1 + ((i * 7919 + s) % 100000)]);
  const b = rowsWritten;
  const r = await rep.step({ budgetMs: 60_000 });
  rowsWrites += b - a; rowsShip += rowsWritten - b;
  if (r.committed !== undefined) ships++;
}
const d = Object.fromEntries(Object.entries(store.ops).map(([k, v]) => [k, v - (o0 as any)[k]]));
const h = JSON.parse(new TextDecoder().decode(store.objects.get("t/x/HEAD")!.body));
console.log(JSON.stringify({ ships, opsPerShip: Object.fromEntries(Object.entries(d).map(([k, v]) => [k, +(v / ships).toFixed(2)])), avgDeltaKB: Math.round(h.deltaBytes / Math.max(1, h.deltas.length) / 1024), deltas: h.deltas.length, rowsWrittenPerShip: Math.round(rowsShip / ships), rowsWrittenPerCommit: +(rowsWrites / (ships * 220)).toFixed(2) }));
process.exit(0);
