import { readFileSync, readdirSync, statSync } from "node:fs";
import { join } from "node:path";
import { deflateSync, inflateSync } from "fflate";
import lz4js from "lz4js";
import { init as zinit, compress as zc, decompress as zd } from "@bokuweb/zstd-wasm";
import { PGlite } from "@electric-sql/pglite";
import { vector } from "@electric-sql/pglite-pgvector";

const dir = "/tmp/pgdata-real";
const pg = await PGlite.create(dir, { extensions: { vector } });
const map = new Map((await pg.query(`select c.relfilenode::text f, coalesce(t.relname, c.relname) n, c.relkind k
  from pg_class c left join pg_index i on i.indexrelid = c.oid left join pg_class t on t.oid = i.indrelid
  left join pg_class o on o.reltoastrelid = c.oid
  where c.relfilenode <> 0`)).rows.map((r) => [r.f, (r.k === 'i' ? 'index:' : r.k === 't' ? 'toast:' : '') + r.n]));
await pg.close();
await zinit();

const CH = 64 * 1024;
const files = [];
const walk = (d) => { for (const e of readdirSync(d)) { const p = join(d, e); statSync(p).isDirectory() ? walk(p) : files.push(p); } };
walk(join(dir, "base"));
const groups = new Map();
let chunks = [];
for (const f of files) {
  const name = f.split("/").pop().replace(/[._].*$/, "");
  let label = map.get(name) ?? "other";
  if (/^index:/.test(label)) label = "indexes";
  else if (!["events","documents","embeddings","users"].includes(label)) label = /^toast:/.test(label) ? "toast" : "catalog/other";
  const buf = readFileSync(f);
  for (let o = 0; o < buf.length; o += CH) chunks.push({ label, data: new Uint8Array(buf.subarray(o, Math.min(o + CH, buf.length))) });
}
const total = chunks.reduce((s, c) => s + c.data.length, 0);
console.log(`chunks: ${chunks.length}, ${(total / 2 ** 20).toFixed(0)} MB from ${files.length} files`);

const codecs = {
  "deflate-1 (fflate, JS)": { c: (d) => deflateSync(d, { level: 1 }), d: (z) => inflateSync(z) },
  "deflate-6 (fflate, JS)": { c: (d) => deflateSync(d, { level: 6 }), d: (z) => inflateSync(z) },
  "lz4 (lz4js, JS)": { c: (d) => lz4js.compress(d), d: (z) => lz4js.decompress(z) },
  "zstd-1 (wasm)": { c: (d) => zc(d, 1), d: (z) => zd(z) },
  "zstd-3 (wasm)": { c: (d) => zc(d, 3), d: (z) => zd(z) },
  "zstd-9 (wasm)": { c: (d) => zc(d, 9), d: (z) => zd(z) },
};
const out = [];
for (const [name, k] of Object.entries(codecs)) {
  // correctness on a sample
  for (const c of chunks.slice(0, 50)) { const r = k.d(k.c(c.data)); if (r.length !== c.data.length || Buffer.compare(Buffer.from(r), Buffer.from(c.data))) throw new Error(name + " roundtrip"); }
  const comp = []; let zsum = 0; const per = new Map();
  let t = performance.now();
  for (const c of chunks) { const z = k.c(c.data); comp.push(z); zsum += z.length; const p = per.get(c.label) ?? [0, 0]; p[0] += c.data.length; p[1] += z.length; per.set(c.label, p); }
  const ct = performance.now() - t;
  t = performance.now();
  for (const z of comp) k.d(z);
  const dt = performance.now() - t;
  out.push({ codec: name, ratio: (total / zsum).toFixed(2) + "x", "compress MB/s": (total / 2 ** 20 / (ct / 1000)).toFixed(0), "decompress MB/s": (total / 2 ** 20 / (dt / 1000)).toFixed(0),
    "per 64KB read (µs)": ((dt * 1000) / comp.length).toFixed(0),
    ...Object.fromEntries([...per].map(([l, [a, b]]) => [l, (a / b).toFixed(1) + "x"])) });
}
console.table(out);
const sizes = new Map(); for (const c of chunks) sizes.set(c.label, (sizes.get(c.label) ?? 0) + c.data.length);
console.log("MB by group:", Object.fromEntries([...sizes].map(([l, b]) => [l, +(b / 2 ** 20).toFixed(0)])));
