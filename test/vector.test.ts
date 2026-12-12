import { test, expect } from "bun:test";
import { MemoryStore } from "../src/replication/blobstore";
import { TenantHost, type HostEnv } from "../src/node/host";
import type { RpcResult } from "../src/types";

const ok = async <T,>(p: Promise<RpcResult<T>>): Promise<T> => {
  const r = await p;
  if (!r.ok) throw new Error(`rpc failed: ${JSON.stringify(r.error)}`);
  return r.result;
};
const host = (store: MemoryStore, env: Partial<HostEnv> = {}) =>
  new TenantHost({ PGLITE_TOKEN: "t", PGLITE_TENANT_IDLE_MS: "0", PGLITE_REPLICATION_DELAY_MS: "600000", ...env }, { store });

// Deterministic 32-dimension embeddings: doc i points mostly along axis i % 32.
const DIM = 32;
const emb = (i: number) => Array.from({ length: DIM }, (_, d) => (d === i % DIM ? 1 : 0) + ((i * 31 + d * 17) % 97) / 1000);
const KNN = `select id from docs order by emb <=> $1 limit 5`;

test("pgvector: array params, HNSW search, replicate and restore", async () => {
  const store = new MemoryStore();
  const h = host(store);
  const api = h.api("v");
  // CREATE EXTENSION and a vector-typed insert in one batch: the second statement binds a JS array.
  await ok(api.transaction("v", [
    { sql: `create extension if not exists vector` },
    { sql: `create table docs(id int primary key, emb vector(${DIM}), half halfvec(${DIM}))` },
    { sql: `insert into docs values ($1, $2, $3)`, params: [0, emb(0), emb(0)] },
  ]));
  for (let i = 1; i < 2000; i += 100) {
    const ids = Array.from({ length: 100 }, (_, k) => i + k).filter((n) => n < 2000);
    await ok(api.transaction("v", ids.map((id) => ({ sql: `insert into docs values ($1, $2, $3)`, params: [id, emb(id), emb(id)] }))));
  }
  await ok(api.exec("v", `create index docs_hnsw on docs using hnsw (emb vector_cosine_ops); create index on docs using hnsw (half halfvec_l2_ops)`));

  const plan = (await ok(api.query("v", `explain ${KNN}`, [emb(7)]))).rows.map((r: any) => r["QUERY PLAN"]).join("\n");
  expect(plan).toContain("docs_hnsw");
  const near = (await ok(api.query("v", KNN, [emb(7)]))).rows.map((r: any) => r.id);
  expect(near[0]).toBe(7);
  // Results come back as pgvector text, like node-postgres without pgvector's type parser.
  const one = (await ok(api.query("v", `select emb, half from docs where id = 7`))).rows[0] as any;
  // float4 storage: equal to the input at single precision.
  expect((JSON.parse(one.emb) as number[]).map(Math.fround)).toEqual(emb(7).map(Math.fround));
  expect(typeof one.half).toBe("string");

  await ok(api.replicate("v"));
  const fresh = host(store);
  const restored = (await ok(fresh.api("v").query("v", KNN, [emb(7)]))).rows.map((r: any) => r.id);
  expect(restored).toEqual(near);
  await ok(fresh.api("v").query("v", `insert into docs values ($1, $2, $3)`, [5000, emb(5000), emb(5000)]));
  await h.shutdown();
  await fresh.shutdown();
}, 300_000);

test("pgvector: a rolled-back CREATE EXTENSION leaves params working after it is created", async () => {
  const h = host(new MemoryStore());
  const api = h.api("r");
  const r = await api.transaction("r", [{ sql: `create extension vector` }, { sql: `select 1/0` }]);
  expect(r.ok).toBe(false);
  await ok(api.exec("r", `create extension vector; create table t(v vector(3))`));
  await ok(api.query("r", `insert into t values ($1)`, [[1, 2, 3]]));
  expect((await ok(api.query("r", `select v from t`))).rows).toEqual([{ v: "[1,2,3]" }]);
  await h.shutdown();
}, 120_000);
