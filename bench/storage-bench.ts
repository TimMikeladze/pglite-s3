// Storage experiment: raw vs zstd chunks on a realistic 525MB database.
// Usage: bun bench/storage-bench.ts /tmp/pgdata-real
import { PGlite } from "@electric-sql/pglite";
import { vector } from "@electric-sql/pglite-pgvector";
import { readdirSync, statSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import { DOStorageFS } from "../src/fs/do-storage-fs";
import { createZstdCodec } from "../src/fs/codec";
import { sqliteStorage, PG_CONF } from "../test/helpers";

const src = process.argv[2] ?? "/tmp/pgdata-real";
const zstd = await createZstdCodec(1);

function importDir(fs: DOStorageFS, from: string, to = "/") {
  for (const e of readdirSync(from)) {
    const p = join(from, e), q = (to === "/" ? "" : to) + "/" + e;
    if (statSync(p).isDirectory()) { fs.mkdir(q); importDir(fs, p, q); }
    else fs.writeFile(q, new Uint8Array(readFileSync(p)));
  }
}

const vec = `[${Array.from({ length: 384 }, (_, i) => Math.sin(i).toFixed(4)).join(",")}]`;
const queries: [string, string][] = [
  ["pk lookup", `select id, kind from events where id = 777777`],
  ["index range (user)", `select count(*) from events where user_id = 4242`],
  ["full scan + group by", `select kind, count(*) from events group by kind`],
  ["jsonb filter scan", `select count(*) from events where props->>'country' = 'JP'`],
  ["text search (toast)", `select count(*) from documents where body ilike '%invoice payment%'`],
  ["vector knn (seq)", `select id from embeddings order by emb <-> '${vec}' limit 5`],
  ["join + group", `select u.plan, count(*) from events e join users u on u.id = e.user_id where e.id < 50000 group by 1`],
];

const results: Record<string, any> = {};
for (const mode of ["raw", "zstd"] as const) {
  const file = `/tmp/bench-${mode}.sqlite`;
  rmSync(file, { force: true }); rmSync(file + "-wal", { force: true }); rmSync(file + "-shm", { force: true });
  const codec = mode === "zstd" ? zstd : undefined;
  let st = sqliteStorage(file);
  let fs = new DOStorageFS(st, { codec });
  let t = performance.now();
  importDir(fs, src);
  fs.flush();
  const importS = (performance.now() - t) / 1000;
  const stored = fs.storedBytes();
  st.db.close();
  const row: any = { "import s": importS.toFixed(1), "stored MB": (stored / 2 ** 20).toFixed(0) };
  for (const [name, q] of queries) {
    // cold: fresh storage handle, empty chunk cache, fresh Postgres buffers
    st = sqliteStorage(file);
    fs = new DOStorageFS(st, { codec });
    const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF, extensions: { vector } });
    t = performance.now(); await pg.query(q); const cold = performance.now() - t;
    t = performance.now(); await pg.query(q); const warm = performance.now() - t;
    row[name] = `${cold.toFixed(0)} / ${warm.toFixed(0)}`;
    await pg.close(); st.db.close();
  }
  results[mode] = row;
}
console.log("cells: cold ms / warm ms");
console.table(results);
