import { test, expect } from "bun:test";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { MemoryStore } from "../src/replication/blobstore";
import { TenantHost, type HostEnv } from "../src/node/host";
import type { RpcResult } from "../src/types";

const ok = async <T,>(p: Promise<RpcResult<T>>): Promise<T> => {
  const r = await p;
  if (!r.ok) throw new Error(`rpc failed: ${JSON.stringify(r.error)}`);
  return r.result;
};
const count = async (h: TenantHost, t: string) => ((await ok(h.api(t).query(t, "select count(*)::int c from t"))).rows as any[])[0].c;
const open = (h: TenantHost) => [...(h as any).slots.keys()];
const host = (env: Partial<HostEnv>, store?: MemoryStore) =>
  new TenantHost({ PGLITE_TOKEN: "t", PGLITE_TENANT_IDLE_MS: "0", PGLITE_REPLICATION_DELAY_MS: "600000", ...env }, store ? { store } : { store: null });

test("idle tenants are closed and reopen from the data dir", async () => {
  const h = host({ PGLITE_DATA_DIR: mkdtempSync(join(tmpdir(), "idle-")) });
  await ok(h.api("a").exec("a", "create table t(id int); insert into t select generate_series(1, 500);"));
  await ok(h.api("b").exec("b", "create table t(id int); insert into t values (1);"));
  await h.closeIdle(0);
  expect(open(h)).toEqual([]);
  expect(await count(h, "a")).toBe(500);
  await ok(h.api("a").query("a", "insert into t values (501)"));
  await h.closeIdle(0);
  expect(await count(h, "a")).toBe(501);
  expect(await count(h, "b")).toBe(1);
  await h.shutdown();
}, 120_000);

test("with a journal, a reopened tenant keeps its local copy and can still write", async () => {
  const store = new MemoryStore();
  const h = host({ PGLITE_DATA_DIR: mkdtempSync(join(tmpdir(), "idle-j-")), PGLITE_JOURNAL: "objects" }, store);
  await ok(h.api("a").exec("a", "create table t(id int); insert into t select generate_series(1, 100);"));
  // The 10-minute ship timer is pending: closeIdle ships now instead of waiting for it.
  await h.closeIdle(0);
  expect(open(h)).toEqual([]);
  expect(store.objects.has("tenants/a/HEAD")).toBe(true);
  await ok(h.api("a").query("a", "insert into t values (101)"));
  expect(await count(h, "a")).toBe(101);
  // A fresh host with an empty disk sees every write: they were all in the journal.
  const fresh = host({ PGLITE_JOURNAL: "objects" }, store);
  expect(await count(fresh, "a")).toBe(101);
  await h.shutdown();
  await fresh.shutdown();
}, 120_000);

test("one-tenant hosts (MicroVMs) keep their tenant open", async () => {
  const h = host({ PGLITE_DATA_DIR: mkdtempSync(join(tmpdir(), "idle-vm-")), PGLITE_MICROVM: "1" });
  await ok(h.api("a").exec("a", "create table t(id int);"));
  await h.closeIdle(0);
  expect(open(h)).toEqual(["a"]);
  await h.shutdown();
}, 60_000);

test("in-memory tenants without a journal are never closed", async () => {
  const h = host({ PGLITE_TENANT_IDLE_MS: "1" });
  await ok(h.api("a").exec("a", "create table t(id int); insert into t values (1);"));
  await new Promise((r) => setTimeout(r, 50));
  await h.closeIdle(0);
  expect(open(h)).toEqual(["a"]);
  expect(await count(h, "a")).toBe(1);
  await h.shutdown();
}, 60_000);
