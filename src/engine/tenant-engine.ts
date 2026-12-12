import type { PGlite, Results } from "@electric-sql/pglite";
import { DOStorageFS, type JournalRecord } from "../fs/do-storage-fs";
import { createZstdCodec, type ChunkCodec } from "../fs/codec";
import type { SyncStorage } from "../fs/storage";
import { Fetcher } from "../tiering/fetcher";
import { Journal, type JournalMode } from "../journal/journal";
import { Replicator, FencedError, ForkError, forkDatabase, livePins, readHistory, type Head } from "../replication/replicator";
import type { BlobStore } from "../replication/blobstore";
import { DRIVER_PARSERS, TOUCHES_EXTENSIONS, hasArrayParam, vectorSerializers, type Serializers } from "../server/parsers";
import type { QueryResult, RpcResult, Statement, RowMode, TenantStatus } from "../types";

/**
 * Everything the engine needs from the platform it runs on. Cloudflare: a Durable Object.
 * Node/Bun: a process with a local SQLite file, timers and a mutex.
 */
export interface EngineHost {
  /** Local storage (synchronous SQLite). Durable on Cloudflare; may be ephemeral with a journal. */
  storage: SyncStorage;
  /** Object storage for packs, indexes and HEAD (R2/S3), or null for local-only databases. */
  store: BlobStore | null;
  /** Object storage for the commit journal (S3 Express One Zone in append mode), when used. */
  journalStore?: BlobStore | null;
  /** Run `fn` with no other request interleaving (Durable Object blockConcurrencyWhile). Must not reject. */
  exclusive<T>(fn: () => Promise<T>): Promise<T>;
  /** Call engine.tick() after `delayMs` (an alarm). Repeated calls before it fires may coalesce. */
  schedule(delayMs: number): void;
  /** Erase all local state (storage and pending alarms). */
  wipe(): Promise<void>;
  /** Boot PGlite on `fs` with these extra postgresql.conf lines. */
  createPg(fs: DOStorageFS, postgresqlconf: string[]): Promise<PGlite>;
  /** zstd wasm bytes, for runtimes that cannot fetch or compile it themselves. */
  zstdWasm?: Uint8Array;
}

/** Settings, read from Worker vars or process environment variables. */
export interface EngineEnv {
  /** Shared secret for the HTTP API (Authorization: Bearer ...). */
  PGLITE_TOKEN?: string;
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
  /**
   * Tiering: "on", "off", or unset (on when PGLITE_COMPRESSION is zstd, the default). When on,
   * object storage holds every chunk and this object's storage only the working set: cold chunks
   * are evicted past PGLITE_LOCAL_MAX_MB and fetched back on first read. Restores and forks
   * become lazy.
   */
  PGLITE_TIERING?: string;
  /** Local storage high watermark in MB. Eviction brings it down to 75%. Default 8192. */
  PGLITE_LOCAL_MAX_MB?: string;
  /** Restore lazily (indexes only, data on first read): "on" (default) or "off". */
  PGLITE_LAZY_RESTORE?: string;
  /** After a lazy restore, keep pulling data in the background while idle: "on" or "off" (default). */
  PGLITE_PREFETCH?: string;
  /**
   * Commit journal for hosts without durable local storage: "append" (S3 Express One Zone),
   * "objects" (any S3), or unset (none; local storage is durable, as on Cloudflare).
   */
  PGLITE_JOURNAL?: string;
}

const MB = 2 ** 20;
/**
 * Multi-statement SQL that controls transactions cannot be re-run blindly after a fault. Matches
 * statements that start with a transaction keyword (not CASE ... END inside an expression).
 */
const TX_CONTROL = /(^|;)\s*(begin|commit|end|rollback|abort|savepoint|release|prepare\s+transaction|start\s+transaction)\b/gi;

/**
 * Can this exec be run again after a fault? Yes without transaction control (it runs as one
 * implicit transaction), and yes for exactly one BEGIN ... COMMIT block around everything (the
 * fault aborts it, and it is rolled back). Anything else may have committed part of itself.
 */
export function replayable(sql: string): boolean {
  const ctl = [...sql.matchAll(TX_CONTROL)].map((m) => m[2].toLowerCase().replace(/\s+/g, " "));
  if (!ctl.length) return true;
  const body = sql.replace(/;\s*$/, "");
  return ctl.length === 2 && /^(begin|start transaction)$/.test(ctl[0]) && /^(commit|end)$/.test(ctl[1]) && /\b(commit|end)\s*$/i.test(body) && /^\s*(begin|start\s+transaction)\b/i.test(sql);
}


export const TENANT_RE = /^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$/;

export const prefixFor = (env: EngineEnv, tenant: string) => `${(env.PGLITE_PREFIX ?? "tenants").replace(/\/+$/, "")}/${tenant}`;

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
 * One Postgres database (one tenant). PGDATA lives in local SQLite storage; changes replicate to
 * object storage in the background, and with a journal every commit is durable there first.
 */
export class TenantEngine {
  constructor(
    private readonly host: EngineHost,
    private readonly env: EngineEnv,
  ) {}

  private fs?: DOStorageFS;
  private rep: Replicator | null = null;
  private pg?: PGlite;
  /** pgvector parameter serializers, read on the first array parameter. null: read again. */
  private serializers: Serializers | null = null;
  /** Bumped when extensions may have changed: a read that started earlier is not cached. */
  private serializersGen = 0;
  private storageReady?: Promise<void>;
  private pgReady?: Promise<PGlite>;
  private alarmSet = false;
  private bootMs = 0;
  private fencedReason: string | null = null;
  private tier: Fetcher | null = null;
  private journal: Journal | null = null;
  /** Journal records taken but not yet appended (an append failed): sent before anything new. */
  private jBacklog: JournalRecord[] = [];
  private jBusy: Promise<void> | null = null;
  private jAgain: Promise<void> | null = null;
  /** Postgres operations in flight: eviction waits until none are. */
  private active = 0;
  private lastSizeCheck = 0;
  private evictions = 0;
  private evictedBytes = 0;

  private get tiering(): boolean | undefined {
    const t = this.env.PGLITE_TIERING;
    return t === "on" ? true : t === "off" ? false : undefined;
  }

  private get localMaxBytes() {
    return Number(this.env.PGLITE_LOCAL_MAX_MB ?? 8192) * MB;
  }

  // ------------------------------------------------------------------ lifecycle

  /**
   * Open local storage, restoring from object storage when this object is empty.
   * Not wrapped in blockConcurrencyWhile (which resets the object after 30s): a multi-GB restore
   * can take longer. Concurrent callers share the same promise instead.
   */
  private ensureStorage(tenant: string): Promise<void> {
    if (!TENANT_RE.test(tenant)) return Promise.reject(new Error(`invalid tenant id "${tenant}"`));
    this.storageReady ??= (async () => {
      const storage = this.host.storage;
      const cacheBytes = Number(this.env.PGLITE_CACHE_MB ?? 16) * 2 ** 20;
      let codec: ChunkCodec | undefined;
      if ((this.env.PGLITE_COMPRESSION ?? "zstd") === "zstd") codec = await createZstdCodec(1, this.host.zstdWasm);
      const fs = new DOStorageFS(storage, { cacheBytes, maxDirtyBytes: cacheBytes / 2, codec, onFlush: () => this.scheduleReplication() });
      const bound = fs.getMeta("tenant");
      if (bound && bound !== tenant) throw new Error(`this object holds tenant "${bound}", not "${tenant}"`);
      if (!bound) fs.putMeta("tenant", tenant);
      const store = this.host.store;
      const mode = this.env.PGLITE_JOURNAL as JournalMode | undefined;
      if (mode && !store) throw new Error("PGLITE_JOURNAL needs object storage");
      if (store) {
        const prefix = prefixFor(this.env, tenant);
        const log = (m: string, x?: Record<string, unknown>) => console.log(`[pglite-s3 ${tenant}] ${m}`, x ?? "");
        this.journal = mode
          ? new Journal(this.host.journalStore ?? store, { prefix, mode, writerId: crypto.randomUUID(), log })
          : null;
        this.rep = new Replicator(fs, store, {
          prefix,
          packBytes: 2 * 2 ** 20,
          tiering: this.tiering,
          journalPosition: this.journal ? () => this.journal!.position : undefined,
          log,
        });
        this.tier = new Fetcher(fs, store);
        if (this.journal) {
          await this.recoverWithJournal(fs, tenant);
        } else if (fs.isEmpty() && (await this.rep.remoteExists())) {
          // An empty object must know whether the bucket holds this tenant; if the bucket is
          // unreachable we fail rather than create a fresh database that would diverge.
          await this.restoreFromRemote(fs, tenant);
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

  /**
   * With a commit journal, local storage is only a cache. Keep it if it is exactly where the
   * journal ends (this host wrote the last record: a restart, or a resumed VM). Otherwise rebuild:
   * restore the last snapshot, then replay the journal records it does not cover. Opening the
   * journal seals it, so a previous host can no longer acknowledge writes.
   */
  private async recoverWithJournal(fs: DOStorageFS, tenant: string) {
    const j = this.journal!;
    const rep = this.rep!;
    if (!fs.isEmpty()) {
      const raw = fs.getMeta("journal_at");
      const at = raw ? (JSON.parse(String(raw)) as { seg: number; size: number }) : { seg: -1, size: 0 };
      await j.open(Math.max(0, at.seg)); // this host wrote everything after `at`, if anything
      if (j.endBeforeSeal.seg === at.seg && j.endBeforeSeal.size === at.size) {
        try {
          await rep.open();
          fs.putMeta("journal_at", JSON.stringify(j.end));
          fs.enableJournal();
          return;
        } catch (e) {
          if (!(e instanceof FencedError)) throw e;
          // Another host committed a snapshot meanwhile: rebuild below.
        }
      }
      console.warn(`[pglite-s3 ${tenant}] another host wrote since this local copy: rebuilding it`);
      fs.wipe();
      fs.putMeta("tenant", tenant);
    }
    // Claim HEAD first, so the previous owner can no longer commit snapshots; then restore the
    // snapshot; then read and seal the journal. Records the previous owner appends until the seal
    // are replayed too; after it, its appends fail.
    const head = await rep.claim();
    let hi = 0;
    let from = 0;
    if (head.base) {
      await this.restoreFromRemote(fs, tenant);
      hi = rep.committed!.hi;
      from = rep.committed!.journal?.from ?? 0;
    }
    let replayed = 0;
    await j.open(from, (batch) => {
      const records = batch.filter((r) => r.ver > hi);
      if (!records.length) return;
      fs.applyJournal(records);
      replayed += records.length;
    });
    if (replayed) {
      fs.putMeta("tenant", tenant);
      fs.putMeta("pg_ready", 1);
    }
    console.log(`[pglite-s3 ${tenant}] recovered`, { snapshot: hi, replayed });
    fs.putMeta("journal_at", JSON.stringify(j.end));
    fs.enableJournal();
  }

  /**
   * Make everything flushed so far durable in the journal (group commit: concurrent callers
   * share appends). Without a journal, local storage is durable and this is a no-op.
   */
  private durable(o: { force?: boolean } = {}): Promise<void> {
    if (!this.journal || !this.fs) return Promise.resolve();
    // Nothing a client could have been told is committed (no WAL written, no failed append
    // waiting): skip the round trip. Read-only requests usually end here.
    if (!o.force && !this.jBacklog.length && !this.jBusy && !this.fs.journalNeedsAppend) return Promise.resolve();
    if (this.jBusy) {
      this.jAgain ??= this.jBusy
        .catch(() => {})
        .then(() => {
          this.jAgain = null;
          return this.durable();
        });
      return this.jAgain;
    }
    const j = this.journal;
    const fs = this.fs;
    const run = async () => {
      try {
        const rec = fs.takeJournal();
        if (rec) this.jBacklog.push(rec);
        while (this.jBacklog.length) {
          await j.append(this.jBacklog[0]);
          this.jBacklog.shift();
          fs.putMeta("journal_at", JSON.stringify(j.end));
        }
      } catch (e) {
        if (e instanceof FencedError) this.fencedReason = e.message;
        throw e;
      }
    };
    // Clear only after assigning: run() can finish synchronously (nothing to append), and a
    // `finally` inside it would then run before the assignment and leave jBusy set for good.
    const p = run();
    this.jBusy = p;
    const clear = () => {
      if (this.jBusy === p) this.jBusy = null;
    };
    p.then(clear, clear);
    return p;
  }

  /**
   * Restore into this (empty) object. Lazy when every cut in HEAD is indexed: only chunk locations
   * and the file table come down, plus the small non-relation files Postgres needs to boot.
   */
  private async restoreFromRemote(fs: DOStorageFS, tenant: string) {
    // Lazy only applies to indexed chains (written with tiering on); others restore eagerly.
    const lazy = this.tiering !== false && (this.env.PGLITE_LAZY_RESTORE ?? "on") !== "off";
    await this.rep!.restore({ lazy });
    if (lazy && this.tier) await this.tier.fetchAll({ filter: (f) => !f.evictable });
    fs.putMeta("tenant", tenant);
    fs.putMeta("pg_ready", 1);
  }

  private ensurePg(tenant: string): Promise<PGlite> {
    this.pgReady ??= (async () => {
      await this.ensureStorage(tenant);
      const t0 = Date.now();
      // Booting can read relation data that is only in object storage (crash recovery after a
      // lazy restore replays WAL into data pages): fetch what it faulted on and boot again.
      for (let attempt = 0; ; attempt++) {
        this.fs!.takeMisses();
        try {
          // blockConcurrencyWhile resets the whole object if its callback throws: hand the
          // error out as a value and throw it here, where the retry can handle it.
          const r = await this.host.exclusive(() =>
            this.bootPg().then((pg) => ({ pg, error: null }), (error) => ({ pg: null, error })),
          );
          if (r.error) throw r.error;
          const pg = r.pg!;
          this.bootMs = Date.now() - t0;
          // initdb or crash recovery wrote files: make them durable before serving.
          await this.durable({ force: true });
          if (!this.fs!.getMeta("pg_ready")) this.fs!.putMeta("pg_ready", 1);
          this.dropSerializers();
          this.pg = pg;
          return pg;
        } catch (e: any) {
          // Drop our reference to the failed instance so its memory can be reclaimed before the
          // next attempt (a Durable Object has 128MB in all).
          this.fs!.releaseInstance();
          const misses = this.fs!.takeMisses();
          if (!misses.length || !this.tier || attempt >= 30) {
            console.error(`[pglite-s3 ${tenant}] boot failed`, String(e?.message ?? e), String(e?.cause?.message ?? e?.cause ?? ""));
            throw e;
          }
          // Replay stops at the first unreadable page, so each round finds one fault. Relations
          // touched by recent WAL are the hot ones: fetch them whole (bounded).
          for (const m of misses) await this.tier.fetchFile(m.fid, 1024);
        }
      }
    })().catch((e) => {
      this.pgReady = undefined;
      throw e;
    });
    return this.pgReady;
  }

  private async bootPg(): Promise<PGlite> {
    const extra = (this.env.PGLITE_POSTGRESQL_CONF ?? "").split(",").map((s) => s.trim()).filter(Boolean);
    return this.host.createPg(this.fs!, extra);
  }

  /**
   * Shut Postgres down and make every commit durable. The next call boots it again. Throws when
   * the journal append failed: those changes are only local, so keep this engine (the next
   * request retries the append) instead of discarding it.
   */
  close() {
    return this.host.exclusive(async () => {
      await this.closePg();
      if (this.journal && this.fs && (this.jBacklog.length || this.fs.journalNeedsAppend)) {
        throw new Error("journal append pending after close");
      }
    });
  }

  /** Shut Postgres down (it checkpoints); the next request boots it again. */
  private async closePg() {
    const pg = this.pg;
    this.pg = undefined;
    this.pgReady = undefined;
    if (pg) await pg.close().catch((e) => console.warn("[pglite-s3] close failed", String(e)));
    this.fs?.releaseInstance();
    await this.durable({ force: true }).catch((e) => console.warn("[pglite-s3] journal append after close failed", String(e)));
  }

  /**
   * Run a Postgres operation; when it faulted on chunks that live only in object storage, fetch
   * them and run it again. Each retry fetches more (readahead widens on sequential access), so a
   * cold scan converges in a few rounds.
   */
  private async withFaults<T>(tenant: string, fn: (pg: PGlite) => Promise<T>, o: { replay?: boolean } = {}): Promise<T> {
    for (let attempt = 0; ; attempt++) {
      const pg = await this.writable(tenant);
      this.fs!.takeMisses();
      this.active++;
      try {
        const v = await fn(pg);
        // PGlite skips its sync after the COMMIT of pg.transaction(): without this, a transaction
        // would sit in memory until the next query, and be lost if the object were evicted first.
        this.fs!.flush(true);
        // Acknowledge only once the commit is durable (a no-op without a journal).
        await this.durable();
        return v;
      } catch (e) {
        if (e instanceof FencedError) throw e;
        const misses = this.fs?.takeMisses() ?? [];
        if (!misses.length || !this.tier || attempt >= 200) throw e;
        await this.tier.fetchMisses(misses);
        if (o.replay === false) {
          // Not safe to resend blindly: part of it may have committed before the fault.
          throw new Error(
            `${String((e as any)?.message ?? e)} (cold data has now been fetched; statements before the failure that committed ` +
              `stay committed, so check before sending the request again)`,
          );
        }
      } finally {
        this.active--;
      }
    }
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
    this.host.schedule(delay);
  }

  /** The alarm: replicate, evict, prefetch. */
  async tick() {
    this.alarmSet = false;
    let tenant: unknown = this.fs?.getMeta("tenant");
    if (!tenant) {
      try {
        tenant = this.host.storage.sql.exec<{ v: unknown }>(`SELECT v FROM fs_meta WHERE k='tenant'`).toArray()[0]?.v;
      } catch {
        return; // nothing stored here (destroyed or never used): a stray alarm
      }
    }
    if (!tenant) return;
    await this.ensureStorage(String(tenant));
    if (!this.rep || this.rep.fenced) return;
    try {
      // Short slices: requests queued behind this alarm run between slices.
      const slice = Number(this.env.PGLITE_REPLICATION_SLICE_MS ?? 300);
      const r = await this.rep.step({ budgetMs: slice });
      // Snapshot committed: journal segments before its replay point are no longer needed.
      if (r.committed !== undefined && this.journal) {
        await this.journal.trim(this.rep.committed?.journal?.from ?? 0).catch((e) => console.warn("journal trim failed", String(e)));
      }
      if (!this.fs!.openCut) await this.maybeEvict();
      if (!r.more && !this.rep.pending && (this.env.PGLITE_PREFETCH ?? "off") === "on") await this.prefetch(slice);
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

  /** Past the high watermark, drop cold committed chunks down to 75% of it. */
  private async maybeEvict(force?: number) {
    const fs = this.fs;
    if (!fs || !this.rep || fs.openCut || (!fs.tiered && force === undefined)) return { freed: 0, chunks: 0 };
    if (force === undefined) {
      // Scan (billed per row read on Cloudflare) only when the bound says the watermark is near.
      if (fs.storedBytesAtMost() <= this.localMaxBytes) return { freed: 0, chunks: 0 };
      if (Date.now() - this.lastSizeCheck < 30_000) return { freed: 0, chunks: 0 };
      this.lastSizeCheck = Date.now();
      const local = fs.storedBytes();
      if (local <= this.localMaxBytes) return { freed: 0, chunks: 0 };
      force = local - this.localMaxBytes * 0.75;
    }
    if (this.active > 0) {
      this.lastSizeCheck = 0; // busy: try again on the next alarm
      return { freed: 0, chunks: 0 };
    }
    const bytes = force;
    const rep = this.rep;
    const r = await this.host.exclusive(async () => {
      try {
        return await this.closeAndEvict(fs, rep, bytes);
      } catch (e) {
        // Never throw out of blockConcurrencyWhile (that resets the object): eviction is optional.
        console.error("[pglite-s3] eviction failed", String(e));
        return { freed: 0, chunks: 0 };
      }
    });
    this.evictions++;
    this.evictedBytes += r.freed;
    console.log(`[pglite-s3] evicted ${r.chunks} chunks (${(r.freed / MB).toFixed(1)}MB)`);
    return r;
  }

  private async closeAndEvict(fs: DOStorageFS, rep: Replicator, bytes: number) {
    {
      // Postgres's shared buffers may hold pages of chunks we drop and write them back later
      // without reading first; close it so every later access goes through a read (and faults).
      await this.closePg();
      // Closing checkpoints, which writes pages; only committed chunks can go, so ship those first.
      const t0 = Date.now();
      while ((rep.pending || fs.openCut) && Date.now() - t0 < 15_000) await rep.step({ budgetMs: 5_000 });
      if (fs.openCut) return { freed: 0, chunks: 0 };
      return fs.evict(bytes);
    }
  }

  /** Pull remote data back while idle and under the watermark (after a lazy restore or fork). */
  private async prefetch(budgetMs: number) {
    const fs = this.fs;
    if (!fs?.tiered || !this.tier || fs.openCut) return;
    if (fs.storedBytesAtMost() > this.localMaxBytes / 2 && fs.storedBytes() > this.localMaxBytes / 2) return;
    const r = await this.tier.fetchAll({ budgetMs, maxBytes: 32 * MB });
    if (r.more) this.scheduleReplication(1000);
  }

  // ------------------------------------------------------------------ RPC API

  private async run<T>(fn: () => Promise<T>): Promise<RpcResult<T>> {
    try {
      return { ok: true, result: await fn() };
    } catch (e) {
      return { ok: false, error: errorOf(e) };
    }
  }

  private dropSerializers() {
    this.serializers = null;
    this.serializersGen++;
  }

  /** Serializers for a statement's params, or undefined when none is an array. */
  private async vectorParams(params: unknown[], read: () => Promise<Serializers>): Promise<Serializers | undefined> {
    if (!hasArrayParam(params)) return undefined;
    if (this.serializers) return this.serializers;
    const gen = this.serializersGen;
    const serializers = await read();
    // Requests interleave: a CREATE/DROP EXTENSION may have finished while this read waited.
    if (gen === this.serializersGen) this.serializers = serializers;
    return serializers;
  }

  query(tenant: string, sql: string, params: unknown[] = [], opts: { rowMode?: RowMode } = {}) {
    return this.run(async () => {
      // Read in its own withFaults: a fault there must not replay the statement.
      const serializers = await this.vectorParams(params, () => this.withFaults(tenant, vectorSerializers));
      try {
        return await this.withFaults(tenant, async (pg) =>
          toResult(await pg.query(sql, params, { rowMode: opts.rowMode ?? "object", parsers: DRIVER_PARSERS, serializers })),
        );
      } finally {
        if (TOUCHES_EXTENSIONS.test(sql)) this.dropSerializers();
      }
    });
  }

  exec(tenant: string, sql: string) {
    // A multi-statement string runs as one implicit transaction unless it has its own
    // transaction control; only then is replaying it after a fault unsafe.
    const replay = replayable(sql);
    const hasTxControl = [...sql.matchAll(TX_CONTROL)].length > 0;
    return this.run(() =>
      this.withFaults(
        tenant,
        async (pg) => {
          try {
            return (await pg.exec(sql, { parsers: DRIVER_PARSERS })).map(toResult);
          } catch (e) {
            // An error inside an explicit BEGIN leaves the session in an aborted transaction.
            if (hasTxControl) await pg.exec("ROLLBACK").catch(() => {});
            throw e;
          } finally {
            if (TOUCHES_EXTENSIONS.test(sql)) this.dropSerializers();
          }
        },
        { replay },
      ),
    );
  }

  transaction(tenant: string, statements: Statement[], opts: { rowMode?: RowMode } = {}) {
    return this.run(() =>
      this.withFaults(tenant, async (pg) => {
        try {
          return await pg.transaction(async (tx) => {
            const out: QueryResult[] = [];
            for (const s of statements) {
              const params = s.params ?? [];
              // Read inside the transaction: an earlier statement in it may have created the types.
              const serializers = await this.vectorParams(params, () => vectorSerializers(tx));
              out.push(toResult(await tx.query(s.sql, params, { rowMode: opts.rowMode ?? "object", parsers: DRIVER_PARSERS, serializers })));
              if (TOUCHES_EXTENSIONS.test(s.sql)) this.dropSerializers();
            }
            return out;
          });
        } finally {
          // A rollback discards types read inside the transaction.
          if (statements.some((s) => TOUCHES_EXTENSIONS.test(s.sql))) this.dropSerializers();
        }
      }),
    );
  }

  status(tenant: string) {
    return this.run(async (): Promise<TenantStatus> => {
      await this.ensureStorage(tenant);
      const pg = this.pg;
      let dbSize: number | null = null;
      if (pg) dbSize = Number((await pg.query<{ s: string }>(`select pg_database_size(current_database())::text s`)).rows[0].s);
      const fetch = this.tier?.stats;
      return {
        tenant,
        booted: !!pg,
        wasmHeapBytes: (pg as any)?.mod?.HEAPU8?.byteLength ?? null,
        bootMs: this.bootMs,
        databaseBytes: dbSize,
        storedBytes: this.fs!.storedBytes(),
        fs: this.fs!.stats,
        billedRows: this.host.storage.billing ? { ...this.host.storage.billing } : null,
        fenced: this.fencedReason ?? this.rep?.fenced ?? null,
        replication: this.rep ? this.rep.status() : null,
        journal: this.journal
          ? {
              mode: this.journal.o.mode,
              segment: this.journal.end.seg,
              appends: this.journal.stats.appends,
              bytes: this.journal.stats.bytes,
              avgAppendMs: this.journal.stats.appends ? Math.round(this.journal.stats.ms / this.journal.stats.appends) : null,
              backlog: this.jBacklog.length,
            }
          : null,
        tiering: this.rep && fetch
          ? {
              localMaxBytes: this.localMaxBytes,
              remoteChunks: this.fs!.remoteChunkCount(),
              fetch: { ...fetch },
              evictions: this.evictions,
              evictedBytes: this.evictedBytes,
            }
          : null,
      };
    });
  }

  /**
   * Force replication now; waits until committed. `base` takes a new base snapshot; `detach` also
   * copies any data still owned by the database this one was forked from, so it owns everything.
   */
  replicate(tenant: string, opts: { base?: boolean; detach?: boolean } = {}) {
    return this.run(async () => {
      await this.ensureStorage(tenant);
      if (!this.rep) throw new Error("replication is not configured (set BUCKET or S3_* bindings)");
      this.pg && (await this.pg.syncToFs());
      // A cut already in flight finishes first; the requested base comes after it.
      while (this.rep.status().shipping) await this.rep.step({ budgetMs: 25_000 });
      let r = await this.rep.step({ budgetMs: 25_000, forceBase: opts.base, detach: opts.detach });
      while (r.more && this.rep.status().shipping) r = await this.rep.step({ budgetMs: 25_000 });
      return this.rep.status();
    });
  }

  /**
   * Evict cold data now (admin/testing): commits pending changes, then drops up to `bytes`
   * (default: everything eligible) of committed chunks from local storage.
   */
  evict(tenant: string, opts: { bytes?: number } = {}) {
    return this.run(async () => {
      await this.ensureStorage(tenant);
      if (!this.rep) throw new Error("tiering needs replication (set BUCKET or S3_* bindings)");
      this.pg && (await this.pg.syncToFs());
      for (let i = 0; this.rep.pending || this.rep.status().shipping; i++) {
        if (i > 10_000) throw new Error("replication did not catch up; try again");
        await this.rep.step({ budgetMs: 25_000 });
      }
      while (this.active > 0) await new Promise((r) => setTimeout(r, 10));
      return this.maybeEvict(opts.bytes ?? Number.MAX_SAFE_INTEGER);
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
      const store = this.host.store;
      if (!store) throw new Error("forking needs replication (set BUCKET or S3_* bindings)");
      let atLeast: number | undefined;
      // A point-in-time fork, or a fork of an object holding no local data, only needs HEAD:
      // don't restore the whole database into this object first.
      if (opts.at === undefined && (this.fs || !this.localIsEmpty())) {
        await this.ensureStorage(tenant);
        const rep = this.rep!;
        if (this.fencedReason ?? rep.fenced) throw new FencedError(`database is fenced: ${this.fencedReason ?? rep.fenced}`);
        // A checkpoint first: the fork then starts with (almost) no crash recovery to run, which
        // matters because the fork boots lazily and recovery would fault on cold pages.
        if (this.pg) await this.withFaults(tenant, (pg) => pg.exec("CHECKPOINT"));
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
      const store = this.host.store;
      if (!store) throw new Error("history needs replication (set BUCKET or S3_* bindings)");
      const prefix = prefixFor(this.env, tenant);
      const forks = (await livePins(store, prefix)).map((p) => p.child.split("/").pop()!);
      return { versions: await readHistory(store, prefix), forks };
    });
  }

  /** True when this object's storage holds no database (never used, or destroyed). */
  private localIsEmpty(): boolean {
    try {
      const r = this.host.storage.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM fs_node`).toArray()[0];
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
      const store = this.host.store;
      if (store) {
        const base = prefixFor(this.env, tenant);
        const prefix = `${base}/`;
        const refuse = (forks: string[]) =>
          new ForkError(
            `refusing to destroy: forks still read this database's data (${forks.join(", ")}). ` +
              `Destroy them, or detach each (client.detach() / POST /replicate { "detach": true }).`,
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
        const js = this.host.journalStore;
        if (js && js !== store) {
          const jkeys = (await js.list(`${prefix}j/`)).map((o) => o.key);
          await js.delete(jkeys);
          deleted += jkeys.length;
        }
      }
      await this.host.wipe();
      this.pg = undefined;
      this.pgReady = undefined;
      this.fs = undefined;
      this.rep = null;
      this.journal = null;
      this.jBacklog = [];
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
      await this.closePg().catch(() => {});
      if (this.journal) {
        // Rebuild from snapshot + journal, and take the journal over again.
        this.jBacklog = [];
        this.fs!.wipe();
        this.fs!.putMeta("tenant", tenant);
        await this.recoverWithJournal(this.fs!, tenant);
      } else {
        if (!(await this.rep.remoteExists())) throw new Error("nothing to restore: no HEAD in object storage");
        await this.restoreFromRemote(this.fs!, tenant);
      }
      this.fencedReason = null;
      await this.rep.open();
      return this.rep.status();
    });
  }
}
