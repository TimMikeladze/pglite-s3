import { DurableObject } from "cloudflare:workers";
import { PGlite, type Results } from "@electric-sql/pglite";
import * as wasm from "../wasm/generated/index";
import manifest from "../wasm/generated/manifest.json";
import { installWasmShim } from "../wasm/shim";
import { bundledExtensions } from "../wasm/extensions";
import { DOStorageFS } from "../fs/do-storage-fs";
import { createZstdCodec, type ChunkCodec } from "../fs/codec";
import { fromDurableObjectStorage } from "../fs/storage";
import { Replicator, FencedError, ForkError, forkDatabase, livePins, readHistory, type Head } from "../replication/replicator";
import { R2Store, S3Store, type BlobStore, type R2BucketLike } from "../replication/blobstore";
import { DEFAULT_POSTGRESQL_CONF, INITIAL_MEMORY } from "../config";
import { DRIVER_PARSERS } from "./parsers";
import type { QueryResult, RpcResult, Statement, RowMode, TenantStatus } from "../types";

export interface PgliteEnv {
  /** Durable Object namespace bound to TenantDatabase. */
  TENANT_DB: DurableObjectNamespace;
  /** Shared secret for the HTTP API (Authorization: Bearer ...). */
  PGLITE_TOKEN?: string;
  /** R2 bucket binding for replication (preferred on Cloudflare). */
  BUCKET?: R2BucketLike;
  /** Or any S3-compatible store. */
  S3_ENDPOINT?: string;
  S3_BUCKET?: string;
  S3_REGION?: string;
  S3_ACCESS_KEY_ID?: string;
  S3_SECRET_ACCESS_KEY?: string;
  /** Key prefix under which tenants live. Default "tenants". */
  PGLITE_PREFIX?: string;
  /** Batch window before shipping changes to object storage. Default 2000ms. */
  PGLITE_REPLICATION_DELAY_MS?: string;
  /** Comma-separated extensions to load at boot (must be bundled). Default: all bundled. */
  PGLITE_EXTENSIONS?: string;
  /** Extra postgresql.conf lines, comma-separated. */
  PGLITE_POSTGRESQL_CONF?: string;
  /** Chunk cache size in MB. Default 16. */
  PGLITE_CACHE_MB?: string;
  /**
   * Compression of chunks at rest: "zstd" (default) or "none". Measured ~4x smaller on typical row
   * data with no query slowdown. Safe to change at any time: every chunk records its own encoding.
   */
  PGLITE_COMPRESSION?: string;
  /**
   * Max time one replication alarm may run. A Durable Object does not serve requests while an
   * alarm handler runs, so this bounds query stalls during large ships. Default 300ms.
   */
  PGLITE_REPLICATION_SLICE_MS?: string;
}

const TENANT_RE = /^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$/;

const prefixFor = (env: PgliteEnv, tenant: string) => `${(env.PGLITE_PREFIX ?? "tenants").replace(/\/+$/, "")}/${tenant}`;

export function storeFromEnv(env: PgliteEnv): BlobStore | null {
  if (env.BUCKET) return new R2Store(env.BUCKET);
  if (env.S3_ENDPOINT && env.S3_BUCKET && env.S3_ACCESS_KEY_ID && env.S3_SECRET_ACCESS_KEY) {
    return new S3Store({
      endpoint: env.S3_ENDPOINT,
      bucket: env.S3_BUCKET,
      region: env.S3_REGION ?? "auto",
      accessKeyId: env.S3_ACCESS_KEY_ID,
      secretAccessKey: env.S3_SECRET_ACCESS_KEY,
    });
  }
  return null;
}

const errorOf = (e: any) => ({
  message: String(e?.message ?? e),
  // Only Postgres SQLSTATE codes (5 characters); other errors carry numeric or library codes.
  code: typeof e?.code === "string" && /^[0-9A-Z]{5}$/.test(e.code) ? (e.code as string) : undefined,
  detail: e?.detail as string | undefined,
  hint: e?.hint as string | undefined,
  position: e?.position as string | undefined,
  fenced: e instanceof FencedError || e?.name === "FencedError" || undefined,
  conflict: ((e instanceof ForkError || e?.name === "ForkError") && e.status !== 400) || undefined,
  invalid: ((e instanceof ForkError || e?.name === "ForkError") && e.status === 400) || undefined,
});

const toResult = (r: Results<any>): QueryResult => ({
  rows: r.rows,
  fields: r.fields.map((f) => ({ name: f.name, dataTypeID: f.dataTypeID })),
  affectedRows: r.affectedRows ?? 0,
});

/**
 * One Postgres database per Durable Object (one per tenant).
 * PGDATA lives in this object's SQLite storage; changes replicate to R2/S3 in the background.
 */
export class TenantDatabase extends DurableObject<PgliteEnv> {
  private fs?: DOStorageFS;
  private rep: Replicator | null = null;
  private pg?: PGlite;
  private storageReady?: Promise<void>;
  private pgReady?: Promise<PGlite>;
  private alarmSet = false;
  private bootMs = 0;
  private fencedReason: string | null = null;

  // ------------------------------------------------------------------ lifecycle

  /**
   * Open local storage, restoring from object storage when this object is empty.
   * Not wrapped in blockConcurrencyWhile (which resets the object after 30s): a multi-GB restore
   * can take longer. Concurrent callers share the same promise instead.
   */
  private ensureStorage(tenant: string): Promise<void> {
    if (!TENANT_RE.test(tenant)) return Promise.reject(new Error(`invalid tenant id "${tenant}"`));
    this.storageReady ??= (async () => {
      installWasmShim(wasm.PRECOMPILED);
      const storage = fromDurableObjectStorage(this.ctx.storage as any);
      const cacheBytes = Number(this.env.PGLITE_CACHE_MB ?? 16) * 2 ** 20;
      let codec: ChunkCodec | undefined;
      if ((this.env.PGLITE_COMPRESSION ?? "zstd") === "zstd") codec = await createZstdCodec(1, wasm.zstdWasm);
      const fs = new DOStorageFS(storage, { cacheBytes, maxDirtyBytes: cacheBytes / 2, codec, onFlush: () => this.scheduleReplication() });
      const bound = fs.getMeta("tenant");
      if (bound && bound !== tenant) throw new Error(`this object holds tenant "${bound}", not "${tenant}"`);
      if (!bound) fs.putMeta("tenant", tenant);
      const store = storeFromEnv(this.env);
      if (store) {
        const prefix = prefixFor(this.env, tenant);
        this.rep = new Replicator(fs, store, {
          prefix,
          packBytes: 2 * 2 ** 20,
          log: (m, x) => console.log(`[pglite-s3 ${tenant}] ${m}`, x ?? ""),
        });
        // An empty object must know whether the bucket holds this tenant; if the bucket is
        // unreachable we fail rather than create a fresh database that would diverge.
        if (fs.isEmpty() && (await this.rep.remoteExists())) {
          await this.rep.restore();
          fs.putMeta("tenant", tenant);
          fs.putMeta("pg_ready", 1);
        }
        try {
          await this.rep.open();
        } catch (e) {
          if (e instanceof FencedError) this.fencedReason = e.message;
          // Otherwise (bucket briefly unreachable): keep serving from local storage, which is the
          // primary copy; the next replication step retries the claim.
          else console.error(`[pglite-s3 ${tenant}] could not reach object storage at startup`, String(e));
        }
      }
      // A first initdb that was interrupted leaves a partial PGDATA that can never boot.
      if (!fs.isEmpty() && !fs.getMeta("pg_ready") && !(this.rep && this.rep.status().lastHi > 0)) {
        console.warn(`[pglite-s3 ${tenant}] discarding partially initialized database`);
        fs.wipe();
        fs.putMeta("tenant", tenant);
      }
      this.fs = fs;
    })().catch((e) => {
      this.storageReady = undefined;
      throw e;
    });
    return this.storageReady;
  }

  private ensurePg(tenant: string): Promise<PGlite> {
    this.pgReady ??= (async () => {
      await this.ensureStorage(tenant);
      return this.ctx.blockConcurrencyWhile(async () => {
        installWasmShim(wasm.PRECOMPILED);
        const t0 = Date.now();
        const names = (this.env.PGLITE_EXTENSIONS ?? manifest.extensions.join(","))
          .split(",").map((s) => s.trim()).filter(Boolean);
        const extra = (this.env.PGLITE_POSTGRESQL_CONF ?? "").split(",").map((s) => s.trim()).filter(Boolean);
        const pg = await PGlite.create({
          fs: this.fs!,
          pgliteWasmModule: wasm.pgliteWasm,
          initdbWasmModule: wasm.initdbWasm,
          fsBundle: new Blob([wasm.pgliteData]),
          initialMemory: INITIAL_MEMORY,
          postgresqlconf: [...DEFAULT_POSTGRESQL_CONF, ...extra],
          extensions: bundledExtensions(names, wasm.EXTENSION_BUNDLES),
        });
        this.bootMs = Date.now() - t0;
        if (!this.fs!.getMeta("pg_ready")) this.fs!.putMeta("pg_ready", 1);
        this.pg = pg;
        return pg;
      });
    })().catch((e) => {
      this.pgReady = undefined;
      throw e;
    });
    return this.pgReady;
  }

  private async writable(tenant: string) {
    await this.ensureStorage(tenant);
    const reason = this.fencedReason ?? this.rep?.fenced;
    if (reason) throw new FencedError(`database is fenced: ${reason}`);
    return this.ensurePg(tenant);
  }

  private scheduleReplication(delayMs?: number) {
    if (!this.rep || this.alarmSet) return;
    this.alarmSet = true;
    const delay = delayMs ?? Number(this.env.PGLITE_REPLICATION_DELAY_MS ?? 2000);
    void this.ctx.storage.setAlarm(Date.now() + delay);
  }

  async alarm() {
    this.alarmSet = false;
    let tenant: unknown = this.fs?.getMeta("tenant");
    if (!tenant) {
      try {
        tenant = this.ctx.storage.sql.exec(`SELECT v FROM fs_meta WHERE k='tenant'`).toArray()[0]?.v;
      } catch {
        return; // nothing stored here (destroyed or never used): a stray alarm
      }
    }
    if (!tenant) return;
    await this.ensureStorage(String(tenant));
    if (!this.rep || this.rep.fenced) return;
    try {
      // Short slices: requests queued behind this alarm run between slices.
      const r = await this.rep.step({ budgetMs: Number(this.env.PGLITE_REPLICATION_SLICE_MS ?? 300) });
      if (r.more || this.rep.pending) this.scheduleReplication(r.more ? 0 : undefined);
    } catch (e) {
      if (e instanceof FencedError) {
        this.fencedReason = e.message;
        console.error(`[pglite-s3 ${tenant}] fenced: ${e.message}`);
        return;
      }
      console.error(`[pglite-s3 ${tenant}] replication failed, retrying`, String(e));
      this.scheduleReplication(5_000);
    }
  }

  // ------------------------------------------------------------------ RPC API

  private async run<T>(fn: () => Promise<T>): Promise<RpcResult<T>> {
    try {
      return { ok: true, result: await fn() };
    } catch (e) {
      return { ok: false, error: errorOf(e) };
    }
  }

  query(tenant: string, sql: string, params: unknown[] = [], opts: { rowMode?: RowMode } = {}) {
    return this.run(async () => {
      const pg = await this.writable(tenant);
      return toResult(await pg.query(sql, params, { rowMode: opts.rowMode ?? "object", parsers: DRIVER_PARSERS }));
    });
  }

  exec(tenant: string, sql: string) {
    return this.run(async () => {
      const pg = await this.writable(tenant);
      return (await pg.exec(sql, { parsers: DRIVER_PARSERS })).map(toResult);
    });
  }

  transaction(tenant: string, statements: Statement[], opts: { rowMode?: RowMode } = {}) {
    return this.run(async () => {
      const pg = await this.writable(tenant);
      return pg.transaction(async (tx) => {
        const out: QueryResult[] = [];
        for (const s of statements) {
          out.push(toResult(await tx.query(s.sql, s.params ?? [], { rowMode: opts.rowMode ?? "object", parsers: DRIVER_PARSERS })));
        }
        return out;
      });
    });
  }

  status(tenant: string) {
    return this.run(async (): Promise<TenantStatus> => {
      await this.ensureStorage(tenant);
      const pg = this.pg;
      let dbSize: number | null = null;
      if (pg) dbSize = Number((await pg.query<{ s: string }>(`select pg_database_size(current_database())::text s`)).rows[0].s);
      return {
        tenant,
        booted: !!pg,
        wasmHeapBytes: (pg as any)?.mod?.HEAPU8?.byteLength ?? null,
        bootMs: this.bootMs,
        databaseBytes: dbSize,
        storedBytes: this.fs!.storedBytes(),
        fs: this.fs!.stats,
        fenced: this.fencedReason ?? this.rep?.fenced ?? null,
        replication: this.rep ? this.rep.status() : null,
      };
    });
  }

  /** Force replication now (optionally a full base snapshot); waits until committed. */
  replicate(tenant: string, opts: { base?: boolean } = {}) {
    return this.run(async () => {
      await this.ensureStorage(tenant);
      if (!this.rep) throw new Error("replication is not configured (set BUCKET or S3_* bindings)");
      this.pg && (await this.pg.syncToFs());
      let r = await this.rep.step({ budgetMs: 25_000, forceBase: opts.base });
      while (r.more && this.rep.status().shipping) r = await this.rep.step({ budgetMs: 25_000 });
      return this.rep.status();
    });
  }

  collectGarbage(tenant: string, opts: { minAgeMs?: number } = {}) {
    return this.run(async () => {
      await this.ensureStorage(tenant);
      if (!this.rep) throw new Error("replication is not configured");
      return this.rep.collectGarbage(opts);
    });
  }

  /**
   * Fork this tenant into a new one (`to`), sharing data by reference. `at` picks a version from
   * history(); default is the current state, which is replicated first so the fork includes
   * every write acknowledged so far.
   */
  fork(tenant: string, to: string, opts: { at?: number } = {}) {
    return this.run(async () => {
      if (!TENANT_RE.test(tenant)) throw new Error(`invalid tenant id "${tenant}"`);
      if (!TENANT_RE.test(to)) throw new Error(`invalid tenant id "${to}"`);
      if (to === tenant) throw new ForkError("cannot fork a tenant onto itself", 400);
      const store = storeFromEnv(this.env);
      if (!store) throw new Error("forking needs replication (set BUCKET or S3_* bindings)");
      let atLeast: number | undefined;
      // A point-in-time fork, or a fork of an object holding no local data, only needs HEAD:
      // don't restore the whole database into this object first.
      if (opts.at === undefined && (this.fs || !this.localIsEmpty())) {
        await this.ensureStorage(tenant);
        const rep = this.rep!;
        if (this.fencedReason ?? rep.fenced) throw new FencedError(`database is fenced: ${this.fencedReason ?? rep.fenced}`);
        await this.pg?.syncToFs();
        // Wait for every write acknowledged before this call, not for writes that keep arriving.
        const target = this.fs!.lastChangeVersion;
        for (let i = 0; rep.status().lastHi < target || rep.status().shipping; i++) {
          if (i > 10_000) throw new Error("replication did not catch up; try again");
          await rep.step({ budgetMs: 25_000 });
        }
        atLeast = target;
      }
      const r = await forkDatabase(store, { fromPrefix: prefixFor(this.env, tenant), toPrefix: prefixFor(this.env, to), at: opts.at, atLeast });
      return { tenant: to, from: tenant, version: r.hi };
    });
  }

  /** Versions of this tenant that can be forked from (point-in-time), oldest first. Reads HEAD only. */
  history(tenant: string) {
    return this.run(async () => {
      if (!TENANT_RE.test(tenant)) throw new Error(`invalid tenant id "${tenant}"`);
      const store = storeFromEnv(this.env);
      if (!store) throw new Error("history needs replication (set BUCKET or S3_* bindings)");
      const prefix = prefixFor(this.env, tenant);
      const forks = (await livePins(store, prefix)).map((p) => p.child.split("/").pop()!);
      return { versions: await readHistory(store, prefix), forks };
    });
  }

  /** True when this object's storage holds no database (never used, or destroyed). */
  private localIsEmpty(): boolean {
    try {
      const r = this.ctx.storage.sql.exec(`SELECT COUNT(*) AS c FROM fs_node`).toArray()[0] as { c: number } | undefined;
      return !r || Number(r.c) <= 1;
    } catch {
      return true; // table does not exist yet
    }
  }

  /**
   * Permanently delete this tenant: local storage and every object under its bucket prefix.
   * `confirm` must equal the tenant id.
   */
  destroy(tenant: string, confirm: string) {
    return this.run(async () => {
      if (confirm !== tenant) throw new Error(`refusing to destroy: pass confirm="${tenant}"`);
      if (!TENANT_RE.test(tenant)) throw new Error(`invalid tenant id "${tenant}"`);
      // Deliberately not ensureStorage(): that could restore the whole database just to delete it.
      await this.pg?.close().catch(() => {});
      let deleted = 0;
      const store = storeFromEnv(this.env);
      if (store) {
        const base = prefixFor(this.env, tenant);
        const prefix = `${base}/`;
        const refuse = (forks: string[]) =>
          new ForkError(
            `refusing to destroy: forks still read this database's data (${forks.join(", ")}). ` +
              `Destroy them, or detach each (client.detach() / POST /replicate { "base": true }).`,
          );
        const forks = (await livePins(store, base)).map((p) => p.child.split("/").pop()!);
        if (forks.length) throw refuse(forks);
        const headObj = await store.get(`${prefix}HEAD`);
        // HEAD first: once it is gone the tenant no longer exists and no new fork can start from it.
        if (headObj) await store.delete([`${prefix}HEAD`]);
        // A fork created between the check and the delete would point at data we are about to
        // remove: put HEAD back and refuse.
        const late = (await livePins(store, base)).map((p) => p.child.split("/").pop()!);
        if (late.length) {
          if (headObj) await store.put(`${prefix}HEAD`, headObj.body);
          throw refuse(late);
        }
        // If this database is itself a fork, release the pins it holds on its sources.
        const pins = headObj ? ((JSON.parse(new TextDecoder().decode(headObj.body)) as Head).parent?.pins ?? []) : [];
        if (pins.length) await store.delete(pins);
        const keys = (await store.list(prefix)).map((o) => o.key);
        await store.delete(keys);
        deleted = keys.length + (headObj ? 1 : 0);
      }
      await this.ctx.storage.deleteAlarm();
      await this.ctx.storage.deleteAll();
      this.pg = undefined;
      this.pgReady = undefined;
      this.fs = undefined;
      this.rep = null;
      this.storageReady = undefined;
      this.fencedReason = null;
      this.alarmSet = false;
      return { destroyed: tenant, objectsDeleted: deleted };
    });
  }

  /**
   * Throw away local state and restore from object storage. Use after a fencing event to make
   * this object follow the copy in the bucket.
   */
  resetFromRemote(tenant: string) {
    return this.run(async () => {
      await this.ensureStorage(tenant);
      if (!this.rep) throw new Error("replication is not configured");
      await this.pg?.close().catch(() => {});
      this.pg = undefined;
      this.pgReady = undefined;
      const ok = await this.rep.restore();
      if (!ok) throw new Error("nothing to restore: no HEAD in object storage");
      this.fs!.putMeta("tenant", tenant);
      this.fs!.putMeta("pg_ready", 1);
      this.fencedReason = null;
      await this.rep.open();
      return this.rep.status();
    });
  }
}
