import { PGlite } from "@electric-sql/pglite";
import { join } from "node:path";
import { mkdirSync } from "node:fs";
import { TenantEngine, TENANT_RE, type EngineEnv } from "../engine/tenant-engine";
import { S3Store, type BlobStore } from "../replication/blobstore";
import { SdkS3Store } from "../aws/s3-express-store";
import { routeRequest, type TenantApi } from "../server/worker";
import { DEFAULT_POSTGRESQL_CONF } from "../config";
import { bunSqliteStorage } from "./sqlite-storage";
import { pickExtensions } from "./extensions";

export interface HostEnv extends EngineEnv {
  PGLITE_TOKEN?: string;
  /** Directory for local SQLite files. Unset: in memory (a journal makes commits durable). */
  PGLITE_DATA_DIR?: string;
  /** Serve only this tenant (one host per tenant, e.g. one MicroVM each). */
  PGLITE_HOST_TENANT?: string;
  /** "1" inside a Lambda MicroVM: answer its lifecycle hooks (/run carries the tenant). */
  PGLITE_MICROVM?: string;
  /** Exit after this long without requests (the router starts a new host on demand). */
  PGLITE_IDLE_EXIT_MS?: string;
  /**
   * Close a tenant's Postgres after this long without requests (default 60000, 0 = never), so
   * memory follows the active tenants rather than every tenant touched since the host started.
   */
  PGLITE_TENANT_IDLE_MS?: string;
  /** Packs/indexes/HEAD bucket. With S3_ENDPOINT: any S3-compatible API; without: AWS via the SDK. */
  S3_BUCKET?: string;
  S3_ENDPOINT?: string;
  S3_REGION?: string;
  S3_ACCESS_KEY_ID?: string;
  S3_SECRET_ACCESS_KEY?: string;
  /** "1": bucket as a subdomain, "0": as a path. Default: subdomain for *.tigris.dev only. */
  S3_VIRTUAL_HOSTED?: string;
  /** Journal bucket, e.g. an S3 Express One Zone directory bucket (`name--usw2-az1--x-s3`). */
  S3_JOURNAL_BUCKET?: string;
}

export function storesFromEnv(env: HostEnv): { store: BlobStore | null; journalStore: BlobStore | null } {
  if (!env.S3_BUCKET) return { store: null, journalStore: null };
  // AWS_ENDPOINT_URL_S3 and AWS_* keys are what `fly storage create` (Tigris) sets.
  const endpoint = env.S3_ENDPOINT ?? process.env.AWS_ENDPOINT_URL_S3;
  const region = env.S3_REGION ?? process.env.AWS_REGION ?? "us-east-1";
  const virtualHosted = env.S3_VIRTUAL_HOSTED ? env.S3_VIRTUAL_HOSTED === "1" : undefined;
  const make = (bucket: string): BlobStore =>
    endpoint
      ? new S3Store({
          endpoint,
          bucket,
          region,
          accessKeyId: env.S3_ACCESS_KEY_ID ?? process.env.AWS_ACCESS_KEY_ID ?? "",
          secretAccessKey: env.S3_SECRET_ACCESS_KEY ?? process.env.AWS_SECRET_ACCESS_KEY ?? "",
          virtualHosted,
        })
      : new SdkS3Store(bucket, { region });
  const store = make(env.S3_BUCKET);
  return { store, journalStore: env.S3_JOURNAL_BUCKET ? make(env.S3_JOURNAL_BUCKET) : store };
}

interface Slot {
  engine: TenantEngine;
  /** Set while an exclusive section runs: new calls wait for it (blockConcurrencyWhile). */
  gate: Promise<void> | null;
  timer: ReturnType<typeof setTimeout> | null;
  due: number;
  storage: ReturnType<typeof bunSqliteStorage>;
  /** Calls in flight and replication ticks running; the slot is closed only at zero. */
  busy: number;
  last: number;
  /** Set while the slot is being closed: calls wait, then open a new slot. */
  closing: Promise<void> | null;
  /** Closing or closed: replication timers are no longer scheduled. */
  closed: boolean;
}

const ENGINE_METHODS = [
  "query", "exec", "transaction", "status", "replicate", "evict", "collectGarbage", "resetFromRemote", "destroy", "fork", "history",
] as const;

/**
 * Hosts tenants in this process: one TenantEngine per tenant, local SQLite per tenant, timers
 * for replication, and the same HTTP API as the Worker. With PGLITE_JOURNAL set, every commit is
 * appended to S3 before it is acknowledged, so the local disk can be thrown away.
 */
export class TenantHost {
  private slots = new Map<string, Slot>();
  private lastRequest = Date.now();
  private inflight = 0;
  /** This host's id in the router's registry (the MicroVM id, or pid-<pid> for local processes). */
  hostId = `pid-${process.pid}`;
  private idleTimer: ReturnType<typeof setInterval> | null = null;
  private sweepTimer: ReturnType<typeof setInterval> | null = null;
  private readonly reopenable: boolean;
  readonly store: BlobStore | null;
  readonly journalStore: BlobStore | null;

  constructor(
    readonly env: HostEnv,
    stores?: { store: BlobStore | null; journalStore?: BlobStore | null },
    private readonly onIdleExit?: () => void,
  ) {
    const s = stores ?? storesFromEnv(env);
    this.store = s.store;
    this.journalStore = s.journalStore ?? s.store;
    if (env.PGLITE_DATA_DIR) mkdirSync(env.PGLITE_DATA_DIR, { recursive: true });
    const idle = Number(env.PGLITE_IDLE_EXIT_MS ?? 0);
    if (idle > 0) {
      this.idleTimer = setInterval(() => {
        if (this.inflight === 0 && Date.now() - this.lastRequest > idle) void this.shutdown().then(() => this.onIdleExit?.());
      }, Math.min(idle, 1000));
    }
    const tenantIdle = Number(env.PGLITE_TENANT_IDLE_MS ?? 60_000);
    // In memory without a journal, a closed tenant would be gone: keep those open.
    this.reopenable = !!env.PGLITE_DATA_DIR || !!(env.PGLITE_JOURNAL && this.journalStore);
    if (tenantIdle > 0 && this.reopenable) {
      this.sweepTimer = setInterval(() => void this.closeIdle(tenantIdle), Math.min(tenantIdle, 10_000));
      this.sweepTimer.unref?.();
    }
  }

  /**
   * Close tenants idle for `ms`: ship a pending snapshot, shut Postgres down, make commits durable,
   * close the SQLite file. A tenant whose journal append fails stays open.
   */
  async closeIdle(ms: number) {
    // One tenant per host (MicroVM): it suspends with the tenant warm, and reopening would
    // re-claim the tenant instead of letting a newer owner fence this host.
    if (!this.reopenable || this.env.PGLITE_HOST_TENANT || this.env.PGLITE_MICROVM === "1") return;
    const idle = (slot: Slot) => !slot.closing && !slot.busy && !slot.gate && Date.now() - slot.last >= ms;
    for (const [tenant, slot] of [...this.slots]) {
      if (!idle(slot)) continue;
      // Ship what's pending now (a base snapshot takes several slices) rather than keep the
      // tenant open until its timer. A request arriving in between stops this.
      while (slot.timer && idle(slot)) {
        clearTimeout(slot.timer);
        slot.timer = null;
        slot.busy++;
        try {
          await slot.engine.tick();
        } catch (e) {
          console.error(`[pglite-s3 ${tenant}] tick failed`, e);
        } finally {
          slot.busy--;
        }
      }
      if (slot.timer || !idle(slot)) continue;
      slot.closed = true;
      slot.closing = (async () => {
        try {
          await slot.engine.close();
        } catch (e) {
          console.warn(`[pglite-s3 ${tenant}] kept open: ${String(e)}`);
          slot.closed = false;
          return;
        }
        // Closing checkpoints, which may have scheduled a ship on this engine.
        if (slot.timer) clearTimeout(slot.timer);
        slot.timer = null;
        slot.storage.db.close();
        this.slots.delete(tenant);
      })();
      await slot.closing;
      slot.closing = null;
    }
  }

  private slot(tenant: string): Slot {
    let s = this.slots.get(tenant);
    if (s) return s;
    const storage = bunSqliteStorage(this.env.PGLITE_DATA_DIR ? join(this.env.PGLITE_DATA_DIR, `${tenant}.sqlite`) : ":memory:");
    const slot: Slot = { engine: undefined as unknown as TenantEngine, gate: null, timer: null, due: 0, storage, busy: 0, last: Date.now(), closing: null, closed: false };
    slot.engine = new TenantEngine(
      {
        storage,
        store: this.store,
        journalStore: this.journalStore,
        exclusive: async (fn) => {
          while (slot.gate) await slot.gate;
          const p = fn();
          slot.gate = p.then(() => {}, () => {});
          try {
            return await p;
          } finally {
            slot.gate = null;
          }
        },
        schedule: (ms) => {
          if (slot.closed) return;
          const due = Date.now() + ms;
          if (slot.timer && slot.due <= due) return;
          if (slot.timer) clearTimeout(slot.timer);
          slot.due = due;
          slot.timer = setTimeout(async () => {
            slot.timer = null;
            slot.busy++;
            try {
              while (slot.gate) await slot.gate;
              await slot.engine.tick().catch((e) => console.error(`[pglite-s3 ${tenant}] tick failed`, e));
            } finally {
              slot.busy--;
            }
          }, ms);
        },
        wipe: async () => {
          if (slot.timer) clearTimeout(slot.timer);
          slot.timer = null;
          storage.dropAll();
        },
        createPg: (fs, extra) =>
          PGlite.create({
            fs,
            postgresqlconf: [...DEFAULT_POSTGRESQL_CONF, ...extra],
            extensions: pickExtensions(this.env.PGLITE_EXTENSIONS),
          }),
      },
      this.env,
    );
    this.slots.set(tenant, slot);
    return slot;
  }

  /** The tenant's API, with calls held back while an exclusive section runs. */
  api(tenant: string): TenantApi {
    const out: Record<string, unknown> = {};
    for (const m of ENGINE_METHODS) {
      out[m] = async (...args: unknown[]) => {
        // Check and count in one synchronous step, so closeIdle can't pick the slot in between.
        let slot = this.slot(tenant);
        while (slot.closing) {
          await slot.closing;
          slot = this.slot(tenant);
        }
        slot.busy++;
        try {
          while (slot.gate) await slot.gate;
          return await (slot.engine as any)[m](...args);
        } finally {
          slot.busy--;
          slot.last = Date.now();
        }
      };
    }
    return out as unknown as TenantApi;
  }

  fetch = async (req: Request): Promise<Response> => {
    this.inflight++;
    try {
      return await this.handle(req);
    } finally {
      this.inflight--;
      this.lastRequest = Date.now();
    }
  };

  private handle = async (req: Request): Promise<Response> => {
    const hook = /^\/aws\/lambda-microvms\/runtime\/v1\/([a-z]+)$/.exec(new URL(req.url).pathname);
    if (hook && this.env.PGLITE_MICROVM === "1") return this.lifecycle(hook[1], req);
    const only = this.env.PGLITE_HOST_TENANT;
    const m = /^\/v1\/tenants\/([^/]+)\//.exec(new URL(req.url).pathname);
    if (only && m && decodeURIComponent(m[1]) !== only) {
      return Response.json({ error: { message: `this host serves tenant "${only}" only` } }, { status: 421 });
    }
    if (m && !TENANT_RE.test(decodeURIComponent(m[1]))) return Response.json({ error: { message: "invalid tenant id" } }, { status: 400 });
    const retry = req.clone() as Request;
    const res = await routeRequest(req, this.env.PGLITE_TOKEN, (t) => this.api(t));
    // Fenced, but the registry still names this host: another host sealed the journal and then
    // lost the registration race (two routers started hosts at once). Take the tenant back.
    if (res.status === 409 && m && (await this.shouldReclaim(decodeURIComponent(m[1]), res))) {
      const t = decodeURIComponent(m[1]);
      console.warn(`[pglite-s3 ${t}] fenced but still the registered owner: reclaiming`);
      await this.api(t).resetFromRemote(t);
      return routeRequest(retry, this.env.PGLITE_TOKEN, (x) => this.api(x));
    }
    return res;
  };

  private async shouldReclaim(tenant: string, res: Response) {
    if (!this.store) return false;
    const body: any = await res.clone().json().catch(() => null);
    if (!body?.error?.fenced) return false;
    const prefix = (this.env.PGLITE_PREFIX ?? "tenants").replace(/\/+$/, "");
    const got = await this.store.get(`${prefix}/${tenant}/OWNER`).catch(() => null);
    if (!got) return false;
    try {
      return JSON.parse(new TextDecoder().decode(got.body)).id === this.hostId;
    } catch {
      return false;
    }
  }

  /**
   * Lambda MicroVM lifecycle hooks. /run names the tenant (run-hook payload) and recovers it
   * before the VM takes traffic; /validate (image build) boots a throwaway Postgres so the
   * snapshot has PGlite's code paged in. Suspend/resume need nothing: every commit is already in
   * the journal, and a host resumed after another took over is fenced on its next append.
   */
  private async lifecycle(hook: string, req: Request): Promise<Response> {
    if (hook === "run") {
      const body: any = await req.json().catch(() => ({}));
      const tenant = (() => {
        try {
          return JSON.parse(body?.runHookPayload ?? "{}").tenant as string | undefined;
        } catch {
          return undefined;
        }
      })();
      if (tenant) {
        if (!TENANT_RE.test(tenant)) return Response.json({ error: "invalid tenant" }, { status: 400 });
        this.env.PGLITE_HOST_TENANT = tenant;
        if (body?.microvmId) this.hostId = String(body.microvmId);
        const r = await this.api(tenant).query(tenant, "select 1");
        if (!r.ok) return Response.json({ error: r.error }, { status: 500 });
      }
      return Response.json({ ok: true });
    }
    if (hook === "validate") {
      const pg = await PGlite.create({ extensions: pickExtensions(this.env.PGLITE_EXTENSIONS) });
      await pg.query("select 1");
      await pg.close();
    }
    return Response.json({ ok: true });
  }

  /** Stop timers. Commits are already durable (journal) or local (data dir). */
  async shutdown() {
    if (this.idleTimer) clearInterval(this.idleTimer);
    if (this.sweepTimer) clearInterval(this.sweepTimer);
    for (const s of this.slots.values()) if (s.timer) clearTimeout(s.timer);
  }
}
