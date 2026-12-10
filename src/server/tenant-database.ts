import { DurableObject } from "cloudflare:workers";
import { PGlite } from "@electric-sql/pglite";
import * as wasm from "../wasm/generated/index";
import manifest from "../wasm/generated/manifest.json";
import { installWasmShim } from "../wasm/shim";
import { bundledExtensions } from "../wasm/extensions";
import { fromDurableObjectStorage } from "../fs/storage";
import { R2Store, S3Store, type BlobStore, type R2BucketLike } from "../replication/blobstore";
import { DEFAULT_POSTGRESQL_CONF, INITIAL_MEMORY } from "../config";
import { TenantEngine, type EngineEnv } from "../engine/tenant-engine";
import type { RowMode, Statement } from "../types";

export interface PgliteEnv extends EngineEnv {
  /** Durable Object namespace bound to TenantDatabase. */
  TENANT_DB: DurableObjectNamespace;
  /** R2 bucket binding for replication (preferred on Cloudflare). */
  BUCKET?: R2BucketLike;
  /** Or any S3-compatible store. */
  S3_ENDPOINT?: string;
  S3_BUCKET?: string;
  S3_REGION?: string;
  S3_ACCESS_KEY_ID?: string;
  S3_SECRET_ACCESS_KEY?: string;
}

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

/**
 * One Postgres database per Durable Object (one per tenant): a thin adapter that gives the
 * TenantEngine its storage (the object's SQLite), alarms, and blockConcurrencyWhile. Durable
 * Object storage is durable, so no commit journal is used here.
 */
export class TenantDatabase extends DurableObject<PgliteEnv> {
  private readonly engine: TenantEngine;

  constructor(ctx: DurableObjectState, env: PgliteEnv) {
    super(ctx, env);
    installWasmShim(wasm.PRECOMPILED);
    this.engine = new TenantEngine(
      {
        storage: fromDurableObjectStorage(ctx.storage as any),
        store: storeFromEnv(env),
        exclusive: (fn) => ctx.blockConcurrencyWhile(fn),
        schedule: (ms) => void ctx.storage.setAlarm(Date.now() + ms),
        wipe: async () => {
          await ctx.storage.deleteAlarm();
          await ctx.storage.deleteAll();
        },
        createPg: (fs, extra) => {
          installWasmShim(wasm.PRECOMPILED);
          const names = (env.PGLITE_EXTENSIONS ?? manifest.extensions.join(",")).split(",").map((s) => s.trim()).filter(Boolean);
          return PGlite.create({
            fs,
            pgliteWasmModule: wasm.pgliteWasm,
            initdbWasmModule: wasm.initdbWasm,
            fsBundle: new Blob([wasm.pgliteData]),
            initialMemory: INITIAL_MEMORY,
            postgresqlconf: [...DEFAULT_POSTGRESQL_CONF, ...extra],
            extensions: bundledExtensions(names, wasm.EXTENSION_BUNDLES),
          });
        },
        zstdWasm: wasm.zstdWasm,
      },
      { ...env, PGLITE_JOURNAL: undefined },
    );
  }

  alarm() {
    return this.engine.tick();
  }

  query(tenant: string, sql: string, params: unknown[] = [], opts: { rowMode?: RowMode } = {}) {
    return this.engine.query(tenant, sql, params, opts);
  }
  exec(tenant: string, sql: string) {
    return this.engine.exec(tenant, sql);
  }
  transaction(tenant: string, statements: Statement[], opts: { rowMode?: RowMode } = {}) {
    return this.engine.transaction(tenant, statements, opts);
  }
  status(tenant: string) {
    return this.engine.status(tenant);
  }
  replicate(tenant: string, opts: { base?: boolean; detach?: boolean } = {}) {
    return this.engine.replicate(tenant, opts);
  }
  evict(tenant: string, opts: { bytes?: number } = {}) {
    return this.engine.evict(tenant, opts);
  }
  collectGarbage(tenant: string, opts: { minAgeMs?: number } = {}) {
    return this.engine.collectGarbage(tenant, opts);
  }
  fork(tenant: string, to: string, opts: { at?: number } = {}) {
    return this.engine.fork(tenant, to, opts);
  }
  history(tenant: string) {
    return this.engine.history(tenant);
  }
  destroy(tenant: string, confirm: string) {
    return this.engine.destroy(tenant, confirm);
  }
  resetFromRemote(tenant: string) {
    return this.engine.resetFromRemote(tenant);
  }
}
