// Tiering experiment: evict big relations to a simulated R2, then run queries with
// fault-and-retry. Usage: bun bench/tiering-exp.ts   (needs /tmp/bench-zstd.sqlite from storage-bench.ts)
import { PGlite } from "@electric-sql/pglite";
import { vector } from "@electric-sql/pglite-pgvector";
import { copyFileSync } from "node:fs";
import { DOStorageFS, CHUNK_SIZE } from "../src/fs/do-storage-fs";
import { createZstdCodec } from "../src/fs/codec";
import { sqliteStorage, PG_CONF } from "../test/helpers";

const zstd = await createZstdCodec(1);
const RTT = 40, MBPS = 100, PAR = 8; // simulated R2: 40ms per request, 100MB/s per stream, 8 in flight
const vec = `[${Array.from({ length: 384 }, (_, i) => Math.sin(i).toFixed(4)).join(",")}]`;
const queries: [string, string][] = [
  ["pk lookup", `select id, kind from events where id = 777777`],
  ["index range (user)", `select count(*) from events where user_id = 4242`],
  ["full scan + group by", `select kind, count(*) from events group by kind`],
  ["jsonb filter scan", `select count(*) from events where props->>'country' = 'JP'`],
  ["text search (toast)", `select count(*) from documents where body ilike '%invoice payment%'`],
  ["vector knn (seq)", `select id from embeddings order by emb <-> '${vec}' limit 5`],
  ["join + group", `select u.plan, count(*) from events e join users u on u.id = e.user_id where e.id < 50000 group by 1`],
  ["update one row", `update events set kind = 'edited' where id = 123456`],
  ["checkpoint", `checkpoint`],
];

type Strategy = "chunk" | "window-4MB" | "whole-file";
const out: Record<string, any> = {};
for (const strategy of ["chunk", "window-4MB", "whole-file"] as Strategy[]) {
  copyFileSync("/tmp/bench-zstd.sqlite", "/tmp/tier.sqlite");
  const st = sqliteStorage("/tmp/tier.sqlite");
  // evict every chunk of files > 1MB under base/ (tables + indexes); keep catalogs, WAL, small files local
  const big = st.db.query(`select fid, size from fs_node where path like '/base/%' and size > 1048576`).all() as { fid: number; size: number }[];
  const remote = new Map<string, { fid: number; idx: number; ver: number; data: Uint8Array }>();
  for (const { fid } of big) {
    for (const r of st.db.query(`select fid, idx, ver, data from fs_chunk where fid = ?`).all(fid) as any[]) remote.set(`${r.fid}:${r.idx}`, { ...r, data: new Uint8Array(r.data) });
    st.db.query(`delete from fs_chunk where fid = ?`).run(fid);
  }
  const remoteBytes = [...remote.values()].reduce((s, c) => s + c.data.length, 0);
  const sizes = new Map(big.map((b) => [b.fid, Math.ceil(b.size / CHUNK_SIZE)]));
  const fs = new DOStorageFS(st, { codec: zstd, tier: { isRemote: (fid, idx) => remote.has(`${fid}:${idx}`) } });
  const pg = await PGlite.create({ fs, postgresqlconf: PG_CONF, extensions: { vector } });

  let fetchedBytes = 0, requests = 0;
  const fetchMisses = (misses: { fid: number; idx: number }[]) => {
    const want = new Set<string>();
    for (const m of misses) {
      const n = sizes.get(m.fid) ?? m.idx + 1;
      const [lo, hi] = strategy === "chunk" ? [m.idx, m.idx] : strategy === "window-4MB" ? [m.idx, Math.min(n - 1, m.idx + 63)] : [0, n - 1];
      for (let i = lo; i <= hi; i++) if (remote.has(`${m.fid}:${i}`)) want.add(`${m.fid}:${i}`);
    }
    const got = [...want].map((k) => remote.get(k)!);
    // simulated cost: one request per 4MB group, PAR in flight
    const groups = Math.max(1, Math.ceil(got.length / 64));
    const bytes = got.reduce((s, c) => s + c.data.length, 0);
    const ms = Math.ceil(groups / PAR) * RTT + (bytes / 2 ** 20 / (MBPS * Math.min(PAR, groups))) * 1000;
    fs.installChunks(got);
    for (const k of want) remote.delete(k);
    fetchedBytes += bytes; requests += groups;
    return ms;
  };
  const fetchWhole = (misses: { fid: number; idx: number }[]) => {
    const all: { fid: number; idx: number }[] = [];
    for (const m of misses) for (let i = 0; i < (sizes.get(m.fid) ?? 0); i++) all.push({ fid: m.fid, idx: i });
    const saved = strategy; return fetchMisses(all.length ? all : misses);
  };

  const row: any = { "evicted MB": (remoteBytes / 2 ** 20).toFixed(0) };
  for (const [name, q] of queries) {
    let retries = 0, simMs = 0, gaveUp = false;
    const t = performance.now();
    while (true) {
      try { await pg.query(q); break; }
      catch (e: any) {
        const m = fs.takeMisses();
        if (!m.length) throw e;
        retries++;
        if (retries > 300 && !gaveUp) gaveUp = true; // record, then finish by fetching whole files
        simMs += gaveUp ? fetchWhole(m) : fetchMisses(m);
      }
    }
    const ms = performance.now() - t + simMs;
    row[name] = gaveUp ? `>300 (gave up)` : `${retries}× ${(ms / 1000).toFixed(1)}s`;
  }
  // health check after all the aborted statements
  row["healthy after"] = (await pg.query<{ c: number }>(`select count(*)::int c from events where kind = 'edited'`)).rows[0].c === 1 ? "yes" : "NO";
  row["fetched MB / requests"] = `${(fetchedBytes / 2 ** 20).toFixed(0)} / ${requests}`;
  out[strategy] = row;
  await pg.close();
  st.db.close();
}
console.log("cells: retries × total time (query + simulated fetch)");
console.table(out);
