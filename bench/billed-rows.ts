/**
 * SQLite rows Cloudflare bills per operation, measured in workerd from the cursors' own counters
 * (status().billedRows). Data pages are written back later than the commit, so each phase ends
 * with a CHECKPOINT and reports both the rows at acknowledgement time and all-in.
 *   bun bench/billed-rows.ts [url] [token] [ops per phase]
 */
import { createClient } from "../src/client/index";
const [url = "http://127.0.0.1:8787", token = "dev-token", nArg = "1000"] = process.argv.slice(2);
const N = Number(nArg);
const t = createClient({ url, token, timeoutMs: 300_000 }).tenant(`rows-${Date.now()}`);
await t.exec(`create table t(id int primary key, v text, n int); create index on t(n);`);
await t.exec(`insert into t select g, md5(g::text), g % 1000 from generate_series(1, 200000) g`);
await t.exec(`vacuum analyze t`);
await t.query(`select count(*) from t`);
await t.exec(`checkpoint`);
const billed = async () => (await t.status()).billedRows ?? { rowsRead: 0, rowsWritten: 0 };
async function phase(name: string, op: (i: number) => Promise<unknown>) {
  const a = await billed();
  for (let i = 0; i < N; i++) await op(i);
  const b = await billed();
  await t.exec(`checkpoint`);
  const c = await billed();
  const per = (x: number) => +(x / N).toFixed(2);
  console.log(JSON.stringify({ name, rowsWrittenPerOp: per(b.rowsWritten - a.rowsWritten), allIn: per(c.rowsWritten - a.rowsWritten), rowsReadPerOp: per(b.rowsRead - a.rowsRead) }));
}
let next = 1_000_000;
await phase("point select", (i) => t.query(`select v from t where id = $1`, [1 + ((i * 7919) % 200000)]));
await phase("insert 1 row", () => t.query(`insert into t values ($1, 'x', 1)`, [next++]));
await phase("update random row", (i) => t.query(`update t set v = v || '' where id = $1`, [1 + ((i * 7919) % 200000)]));
await phase("update hot rows", (i) => t.query(`update t set v = v || '' where id = $1`, [1 + ((i * 7919) % 500)]));
await phase("txn of 10 inserts", () => t.transaction(Array.from({ length: 10 }, () => ({ sql: `insert into t values ($1, 'y', 2)`, params: [next++] }))));
await phase("select after updates", (i) => t.query(`select v from t where id = $1`, [1 + ((i * 7919) % 200000)]));
await t.destroy();
