/**
 * End-to-end throughput through the HTTP API (Worker -> Durable Object, or router -> host).
 *   bun bench/http.ts <url> <token> [concurrency]
 */
import { createClient } from "../src/client/index";
const [url = "http://127.0.0.1:8787", token = "dev-token", c = "1"] = process.argv.slice(2);
const conc = Number(c);
const t = createClient({ url, token, timeoutMs: 120_000 }).tenant(`bench-${Date.now()}`);
await t.exec(`create table t(id int primary key, v text, n int);
  insert into t select g, md5(g::text), g % 100 from generate_series(1, 100000) g; checkpoint;`);
async function run(name: string, ms: number, op: (i: number) => Promise<unknown>) {
  const lat: number[] = [];
  let n = 0;
  const end = Date.now() + ms;
  await Promise.all(Array.from({ length: conc }, async () => {
    while (Date.now() < end) { const t0 = performance.now(); await op(n++); lat.push(performance.now() - t0); }
  }));
  lat.sort((a, b) => a - b);
  console.log(JSON.stringify({ url, conc, name, opsPerSec: Math.round(lat.length / (ms / 1000)), p50ms: +lat[Math.floor(lat.length / 2)].toFixed(1), p99ms: +lat[Math.floor(lat.length * 0.99)].toFixed(1) }));
}
let next = 200000;
await run("point select", 5000, (i) => t.query(`select v from t where id = $1`, [1 + ((i * 7919) % 100000)]));
await run("insert 1 row", 5000, () => t.query(`insert into t values ($1, 'x', 1)`, [next++]));
await run("txn of 10 inserts", 5000, () => t.transaction(Array.from({ length: 10 }, () => ({ sql: `insert into t values ($1, 'y', 2)`, params: [next++] }))));
await run("aggregate 100k rows", 5000, () => t.query(`select n, count(*) from t group by n`));
const st = await t.status();
console.log(JSON.stringify({ replication: st.replication, storedMB: +(st.storedBytes / 2 ** 20).toFixed(1), heapMB: st.wasmHeapBytes ? Math.round(st.wasmHeapBytes / 2 ** 20) : null }));
await t.destroy();
