import { BaseFilesystem, ERRNO_CODES, type FsStats } from "@electric-sql/pglite/basefs";
import { blob, type SyncStorage } from "./storage";
import { decodeChunkInto, encodeChunk, TAG_RAW, type ChunkCodec } from "./codec";

/**
 * A PGlite filesystem that keeps PGDATA in SQLite (Cloudflare Durable Object storage),
 * so databases can be far larger than the isolate's memory.
 *
 * Layout
 *   fs_node(path, fid, mode, size, mtime)   one row per file/dir, paths relative to PGDATA
 *   fs_chunk(fid, idx, ver, data)           64KB chunks of file content, keyed by stable file id
 *   fs_cow(fid, idx, ver, data)             copy-on-write saves while a replication cut is shipping
 *   fs_meta(k, v)                           counters + replication state
 *
 * Durability & ordering
 *   Writes land in an in-memory chunk cache. `flush()` writes every dirty chunk and node in one
 *   SQLite transaction, so storage always holds a crash-consistent image of PGDATA (Postgres's
 *   own WAL-before-data ordering is preserved because nothing is ever flushed partially).
 *   PGlite calls syncToFs() after every query, and metadata operations (unlink/rename/truncate)
 *   flush first, so on-disk state follows program order.
 *
 * Replication cuts
 *   Every chunk row carries `ver`, the value of a counter at the time it was flushed.
 *   `beginCut()` flushes, then bumps the counter: chunks with ver in (lo, hi] form a consistent
 *   delta. While a cut is open, any chunk in that range that is about to be overwritten or
 *   deleted is first copied to fs_cow, so the cut can be streamed out across many awaits.
 */

export const CHUNK_SIZE = 64 * 1024;
const S_IFDIR = 0o040000;
const S_IFREG = 0o100000;

export interface FsNode {
  path: string;
  fid: number; // 0 for directories
  mode: number;
  size: number;
  mtime: number;
}

interface CacheEntry {
  fid: number;
  idx: number;
  data: Uint8Array; // always CHUNK_SIZE long
  dirty: boolean;
}

export interface CutInfo {
  lo: number;
  hi: number;
  nodes: FsNode[];
}

export interface CutChunk {
  fid: number;
  idx: number;
  ver: number;
  data: Uint8Array; // stored form (see codec.ts); empty = zeros/tombstone
}

export interface DOStorageFSOptions {
  /** Max bytes of chunk cache (clean + dirty). Default 16MB. */
  cacheBytes?: number;
  /** Flush mid-query once this many bytes are dirty. Default 8MB. */
  maxDirtyBytes?: number;
  /** Called after every flush that persisted changes. */
  onFlush?: () => void;
  /** Compress chunks at rest (e.g. createZstdCodec()). Can be added to an existing database. */
  codec?: ChunkCodec;
  /**
   * EXPERIMENTAL tiering hook. When a chunk is absent locally and `tier.isRemote(fid, idx)` says
   * it lives elsewhere, the read fails with EIO and the miss is recorded (see takeMisses()). The
   * caller fetches the chunks asynchronously, installs them with installChunks(), and retries.
   */
  tier?: { isRemote(fid: number, idx: number): boolean };
  debug?: boolean;
}

const EIO = 29; // Emscripten errno for EIO

class FsError extends Error {
  code: number;
  constructor(code: keyof typeof ERRNO_CODES | "EIO", message: string) {
    super(message);
    this.code = code === "EIO" ? EIO : ERRNO_CODES[code];
  }
}

export class ChunkMiss extends Error {}

const norm = (p: string): string => {
  const parts = p.split("/").filter((s) => s && s !== ".");
  return "/" + parts.join("/");
};
const parentOf = (p: string) => (p === "/" ? "/" : norm(p.slice(0, p.lastIndexOf("/")) || "/"));
const baseName = (p: string) => p.slice(p.lastIndexOf("/") + 1);
const EMPTY = new Uint8Array(0);
/** All-zero chunks (WAL pre-allocation, sparse extends) are stored as empty blobs. */
const isZero = (d: Uint8Array, len: number): boolean => {
  const words = new Uint32Array(d.buffer, d.byteOffset, len >>> 2);
  for (let i = 0; i < words.length; i++) if (words[i] !== 0) return false;
  for (let i = words.length << 2; i < len; i++) if (d[i] !== 0) return false;
  return true;
};
const ckey = (fid: number, idx: number) => fid * 1_000_000_000 + idx; // idx < 1e9 chunks (64TB/file)

export class DOStorageFS extends BaseFilesystem {
  readonly storage: SyncStorage;
  private nodes = new Map<string, FsNode>();
  private children = new Map<string, Set<string>>();
  private fds = new Map<number, FsNode>();
  private nextFd = 3;
  private cache = new Map<number, CacheEntry>(); // insertion order = LRU
  private fidIndex = new Map<number, FsNode>();
  private dirtyNodes = new Set<string>();
  private dirtyCount = 0;
  private nextFid = 1;
  private ver = 1;
  private cut: { lo: number; hi: number } | null = null;
  /** Version at which the last persisted change happened (chunks or nodes). */
  private changedVer = 0;
  private cowSaved = new Set<number>();
  private readonly cacheLimit: number;
  private readonly dirtyLimit: number;
  private readonly onFlush?: () => void;
  readonly codec?: ChunkCodec;
  private readonly tier?: { isRemote(fid: number, idx: number): boolean };
  private misses = new Map<number, { fid: number; idx: number }>();
  /** Stored chunk format: 1 = raw (legacy), 2 = tagged (raw or compressed). */
  private fmt = 2;
  stats = { flushes: 0, chunkReads: 0, chunkWrites: 0, cacheHits: 0 };

  constructor(storage: SyncStorage, opts: DOStorageFSOptions = {}) {
    super("/", { debug: opts.debug ?? false });
    this.storage = storage;
    this.cacheLimit = Math.max(1, Math.floor((opts.cacheBytes ?? 16 * 2 ** 20) / CHUNK_SIZE));
    this.dirtyLimit = Math.max(1, Math.floor((opts.maxDirtyBytes ?? 8 * 2 ** 20) / CHUNK_SIZE));
    this.onFlush = opts.onFlush;
    this.codec = opts.codec;
    this.tier = opts.tier;
    this.load();
  }

  // ---------------------------------------------------------------- setup

  private load() {
    const sql = this.storage.sql;
    sql.exec(`CREATE TABLE IF NOT EXISTS fs_node(path TEXT PRIMARY KEY, fid INTEGER NOT NULL, mode INTEGER NOT NULL, size INTEGER NOT NULL, mtime INTEGER NOT NULL)`);
    sql.exec(`CREATE TABLE IF NOT EXISTS fs_chunk(fid INTEGER NOT NULL, idx INTEGER NOT NULL, ver INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY(fid, idx)) WITHOUT ROWID`);
    sql.exec(`CREATE INDEX IF NOT EXISTS fs_chunk_ver ON fs_chunk(ver)`);
    sql.exec(`CREATE TABLE IF NOT EXISTS fs_cow(fid INTEGER NOT NULL, idx INTEGER NOT NULL, ver INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY(fid, idx)) WITHOUT ROWID`);
    sql.exec(`CREATE TABLE IF NOT EXISTS fs_meta(k TEXT PRIMARY KEY, v)`);
    for (const r of sql.exec<{ k: string; v: any }>(`SELECT k, v FROM fs_meta`).toArray()) {
      if (r.k === "nextFid") this.nextFid = Number(r.v);
      if (r.k === "ver") this.ver = Number(r.v);
      if (r.k === "cut" && r.v) this.cut = JSON.parse(String(r.v));
      if (r.k === "changedVer") this.changedVer = Number(r.v);
      if (r.k === "chunkFormat") this.fmt = Number(r.v);
    }
    const hasFormat = sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM fs_meta WHERE k='chunkFormat'`).toArray()[0];
    if (!Number(hasFormat?.c)) {
      // Existing data without a recorded format predates codecs: raw chunks (format 1).
      const any = sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM fs_chunk`).toArray()[0];
      this.fmt = Number(any?.c) > 0 ? 1 : 2;
      this.setMeta("chunkFormat", this.fmt);
    }
    for (const r of sql.exec<FsNode>(`SELECT path, fid, mode, size, mtime FROM fs_node`).toArray()) {
      this.addNode({ path: r.path, fid: Number(r.fid), mode: Number(r.mode), size: Number(r.size), mtime: Number(r.mtime) });
    }
    if (!this.nodes.has("/")) {
      const root = { path: "/", fid: 0, mode: S_IFDIR | 0o700, size: 0, mtime: Date.now() };
      this.addNode(root);
      this.persistNode(root);
    }
  }

  /** True when PGDATA has never been initialized here. */
  isEmpty() {
    return this.nodes.size <= 1;
  }

  private addNode(n: FsNode) {
    this.nodes.set(n.path, n);
    if (n.fid) this.fidIndex.set(n.fid, n);
    if (n.path !== "/") {
      const p = parentOf(n.path);
      let set = this.children.get(p);
      if (!set) this.children.set(p, (set = new Set()));
      set.add(baseName(n.path));
    }
    if (n.fid === 0 && !this.children.has(n.path)) this.children.set(n.path, new Set());
  }

  private dropNode(path: string) {
    const n = this.nodes.get(path);
    if (n?.fid && this.fidIndex.get(n.fid) === n) this.fidIndex.delete(n.fid);
    this.nodes.delete(path);
    this.children.get(parentOf(path))?.delete(baseName(path));
    this.children.delete(path);
    this.dirtyNodes.delete(path);
  }

  /** Record that storage changed at the current version (cheap: one meta write per cut). */
  private noteChange() {
    if (this.changedVer !== this.ver) {
      this.changedVer = this.ver;
      this.setMeta("changedVer", this.ver);
    }
  }

  /** Highest version that holds persisted changes. */
  get lastChangeVersion() {
    return this.changedVer;
  }

  private persistNode(n: FsNode) {
    this.noteChange();
    this.storage.sql.exec(
      `INSERT INTO fs_node(path, fid, mode, size, mtime) VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(path) DO UPDATE SET fid=excluded.fid, mode=excluded.mode, size=excluded.size, mtime=excluded.mtime`,
      n.path, n.fid, n.mode, n.size, n.mtime,
    );
  }

  private setMeta(k: string, v: unknown) {
    this.storage.sql.exec(`INSERT INTO fs_meta(k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`, k, v);
  }

  getMeta(k: string): unknown {
    return this.storage.sql.exec<{ v: unknown }>(`SELECT v FROM fs_meta WHERE k=?`, k).toArray()[0]?.v;
  }

  putMeta(k: string, v: unknown) {
    this.setMeta(k, v);
  }

  private resolve(path: string): FsNode {
    const n = this.nodes.get(norm(path));
    if (!n) throw new FsError("ENOENT", `No such file or directory: ${path}`);
    return n;
  }

  private file(fd: number): FsNode {
    const n = this.fds.get(fd);
    if (!n) throw new FsError("EBADF", `Bad file descriptor ${fd}`);
    if (n.fid === 0) throw new FsError("EISDIR", `Is a directory: ${n.path}`);
    return n;
  }

  /** A node removed from the tree while still open: its writes are discarded on flush. */
  private isLive(n: FsNode) {
    return this.nodes.get(n.path) === n;
  }

  /** transactionSync that tolerates re-entry (flushes can happen inside other operations). */
  private txDepth = 0;
  private tx<T>(fn: () => T): T {
    if (this.txDepth > 0) return fn();
    this.txDepth++;
    try {
      return this.storage.transactionSync(fn);
    } finally {
      this.txDepth--;
    }
  }

  // ---------------------------------------------------------------- chunk cache

  private touch(e: CacheEntry) {
    const k = ckey(e.fid, e.idx);
    this.cache.delete(k);
    this.cache.set(k, e);
  }

  private chunk(fid: number, idx: number): CacheEntry {
    const k = ckey(fid, idx);
    const hit = this.cache.get(k);
    if (hit) {
      this.stats.cacheHits++;
      this.touch(hit);
      return hit;
    }
    this.stats.chunkReads++;
    const row = this.storage.sql
      .exec<{ data: unknown }>(`SELECT data FROM fs_chunk WHERE fid=? AND idx=?`, fid, idx)
      .toArray()[0];
    if (!row) this.checkRemote(fid, idx);
    const data = new Uint8Array(CHUNK_SIZE);
    if (row) this.decodeInto(blob(row.data), data);
    const e: CacheEntry = { fid, idx, data, dirty: false };
    // Make room *before* inserting: the caller is about to use (and maybe dirty) this entry.
    this.evict(1);
    this.cache.set(k, e);
    return e;
  }

  /** Chunk content (cache or storage) without inserting into the cache. */
  private readChunkRaw(fid: number, idx: number): Uint8Array {
    const data = new Uint8Array(CHUNK_SIZE);
    const hit = this.cache.get(ckey(fid, idx));
    if (hit) {
      data.set(hit.data);
      return data;
    }
    const row = this.storage.sql.exec<{ data: unknown }>(`SELECT data FROM fs_chunk WHERE fid=? AND idx=?`, fid, idx).toArray()[0];
    if (!row) this.checkRemote(fid, idx);
    if (row) this.decodeInto(blob(row.data), data);
    return data;
  }

  private checkRemote(fid: number, idx: number) {
    if (this.tier?.isRemote(fid, idx)) {
      this.misses.set(ckey(fid, idx), { fid, idx });
      throw new FsError("EIO", `chunk ${fid}:${idx} is not local`);
    }
  }

  /** Chunks reads failed on since the last call (tiering experiment). */
  takeMisses(): { fid: number; idx: number }[] {
    const out = [...this.misses.values()];
    this.misses.clear();
    return out;
  }

  /** Install fetched chunks (stored form) without bumping versions (tiering experiment). */
  installChunks(chunks: { fid: number; idx: number; ver: number; data: Uint8Array }[]) {
    this.tx(() => {
      for (const c of chunks) {
        this.storage.sql.exec(`INSERT OR IGNORE INTO fs_chunk(fid, idx, ver, data) VALUES (?, ?, ?, ?)`, c.fid, c.idx, c.ver, c.data);
      }
    });
  }

  private decodeInto(stored: Uint8Array, into: Uint8Array) {
    if (this.fmt === 1) into.set(stored);
    else decodeChunkInto(stored, into, this.codec);
  }

  /** Stored form of a chunk's logical bytes. */
  private encode(raw: Uint8Array): Uint8Array {
    if (this.fmt === 1) return raw.slice();
    return encodeChunk(raw, this.codec);
  }

  get chunkFormat() {
    return this.fmt;
  }

  private markDirty(e: CacheEntry) {
    if (!e.dirty) {
      e.dirty = true;
      this.dirtyCount++;
    }
  }

  private evict(reserve = 0) {
    const limit = this.cacheLimit - reserve;
    if (this.cache.size <= limit) return;
    for (const [k, e] of this.cache) {
      if (this.cache.size <= limit) return;
      if (!e.dirty) this.cache.delete(k);
    }
    if (this.cache.size > limit) {
      this.flush(); // everything left is dirty: persist it, then it becomes evictable
      for (const k of this.cache.keys()) {
        if (this.cache.size <= limit) return;
        this.cache.delete(k);
      }
    }
  }

  private dropCachedFile(fid: number, fromIdx = 0) {
    for (const [k, e] of this.cache) {
      if (e.fid === fid && e.idx >= fromIdx) {
        if (e.dirty) this.dirtyCount--;
        this.cache.delete(k);
      }
    }
  }

  // ---------------------------------------------------------------- copy-on-write for open cuts

  private cowChunk(fid: number, idx: number) {
    if (!this.cut) return;
    const k = ckey(fid, idx);
    if (this.cowSaved.has(k)) return;
    this.storage.sql.exec(
      `INSERT OR IGNORE INTO fs_cow(fid, idx, ver, data)
       SELECT fid, idx, ver, data FROM fs_chunk WHERE fid=? AND idx=? AND ver>? AND ver<=?`,
      fid, idx, this.cut.lo, this.cut.hi,
    );
    this.cowSaved.add(k);
  }

  private cowFile(fid: number, fromIdx = 0) {
    if (!this.cut) return;
    this.storage.sql.exec(
      `INSERT OR IGNORE INTO fs_cow(fid, idx, ver, data)
       SELECT fid, idx, ver, data FROM fs_chunk WHERE fid=? AND idx>=? AND ver>? AND ver<=?`,
      fid, fromIdx, this.cut.lo, this.cut.hi,
    );
  }

  // ---------------------------------------------------------------- flush

  /** Persist all dirty chunks and nodes in one transaction. */
  flush() {
    if (this.dirtyCount === 0 && this.dirtyNodes.size === 0) return;
    this.tx(() => {
      const sql = this.storage.sql;
      for (const e of this.cache.values()) {
        if (!e.dirty) continue;
        const n = this.fidIndex.get(e.fid);
        if (!n) {
          e.dirty = false; // file was removed: never persist orphan chunks
          continue;
        }
        const len = Math.max(0, Math.min(CHUNK_SIZE, n.size - e.idx * CHUNK_SIZE));
        this.cowChunk(e.fid, e.idx);
        sql.exec(
          `INSERT INTO fs_chunk(fid, idx, ver, data) VALUES (?, ?, ?, ?)
           ON CONFLICT(fid, idx) DO UPDATE SET ver=excluded.ver, data=excluded.data`,
          e.fid, e.idx, this.ver, isZero(e.data, len) ? EMPTY : this.encode(e.data.subarray(0, len)),
        );
        e.dirty = false;
        this.stats.chunkWrites++;
        this.noteChange();
      }
      for (const p of this.dirtyNodes) {
        const n = this.nodes.get(p);
        if (n) this.persistNode(n);
      }
    });
    this.dirtyCount = 0;
    this.dirtyNodes.clear();
    this.stats.flushes++;
    this.onFlush?.();
  }


  // ---------------------------------------------------------------- replication cuts

  /** Version that the next flush will stamp. Everything below it is in storage. */
  get version() {
    return this.ver;
  }

  get openCut() {
    return this.cut;
  }

  /**
   * Freeze a consistent cut of everything flushed since `lo` (exclusive).
   * Returns the node table as of the cut. Chunks are read with `readCut`.
   */
  beginCut(lo: number): CutInfo {
    if (this.cut) throw new Error("a cut is already open");
    this.flush();
    const hi = this.ver;
    this.tx(() => {
      this.ver = hi + 1;
      this.setMeta("ver", this.ver);
      this.cut = { lo, hi };
      this.setMeta("cut", JSON.stringify(this.cut));
      this.storage.sql.exec(`DELETE FROM fs_cow`);
    });
    this.cowSaved.clear();
    return { lo, hi, nodes: this.listNodes() };
  }

  /** Resume a cut after a restart (cut state is persisted). */
  resumeCut(): { lo: number; hi: number } | null {
    return this.cut;
  }

  listNodes(): FsNode[] {
    return [...this.nodes.values()].map((n) => ({ ...n }));
  }

  /**
   * Read chunks of the open cut in (fid, idx) order after `after`, up to `maxBytes`.
   * Phase 0 reads live chunks, phase 1 reads copy-on-write saves. Returns a cursor to continue.
   */
  readCut(cursor: { phase: 0 | 1; fid: number; idx: number }, maxBytes: number): { chunks: CutChunk[]; next: typeof cursor | null } {
    if (!this.cut) throw new Error("no open cut");
    const { lo, hi } = this.cut;
    const chunks: CutChunk[] = [];
    let bytes = 0;
    let cur = { ...cursor };
    while (true) {
      const table = cur.phase === 0 ? "fs_chunk" : "fs_cow";
      const rows = this.storage.sql
        .exec<{ fid: number; idx: number; ver: number; data: unknown }>(
          `SELECT fid, idx, ver, data FROM ${table} WHERE ver>? AND ver<=? AND (fid>? OR (fid=? AND idx>?)) ORDER BY fid, idx LIMIT 64`,
          lo, hi, cur.fid, cur.fid, cur.idx,
        )
        .toArray();
      for (const r of rows) {
        const data = blob(r.data).slice();
        chunks.push({ fid: Number(r.fid), idx: Number(r.idx), ver: Number(r.ver), data });
        bytes += data.length + 16;
        cur = { phase: cur.phase, fid: Number(r.fid), idx: Number(r.idx) };
        if (bytes >= maxBytes) return { chunks, next: cur };
      }
      if (rows.length < 64) {
        if (cur.phase === 1) return { chunks, next: null };
        cur = { phase: 1, fid: -1, idx: -1 };
      }
    }
  }

  endCut() {
    this.tx(() => {
      this.cut = null;
      this.setMeta("cut", null);
      this.storage.sql.exec(`DELETE FROM fs_cow`);
    });
    this.cowSaved.clear();
  }

  /** Bytes stored (approximate): chunk payloads. */
  storedBytes(): number {
    const r = this.storage.sql.exec<{ b: number }>(`SELECT COALESCE(SUM(LENGTH(data)),0) AS b FROM fs_chunk`).toArray()[0];
    return Number(r?.b ?? 0);
  }

  // ---------------------------------------------------------------- restore (used by replication)

  /**
   * Apply restored chunks: keeps the highest version per (fid, idx). Caller wraps in a transaction.
   * `fmt` is the chunk format the chunks were shipped in; they are converted if it differs.
   */
  restoreChunks(chunks: CutChunk[], fmt = this.fmt) {
    const sql = this.storage.sql;
    for (const c of chunks) {
      if (fmt !== this.fmt && c.data.length) {
        if (fmt === 1) c.data = this.encode(c.data); // raw -> tagged
        else {
          const raw = new Uint8Array(CHUNK_SIZE);
          decodeChunkInto(c.data, raw, this.codec);
          c.data = raw.slice(0, CHUNK_SIZE); // tagged -> raw (legacy store); trimmed by node size later
        }
      }
      sql.exec(
        `INSERT INTO fs_chunk(fid, idx, ver, data) VALUES (?, ?, ?, ?)
         ON CONFLICT(fid, idx) DO UPDATE SET ver=excluded.ver, data=excluded.data WHERE excluded.ver > fs_chunk.ver`,
        c.fid, c.idx, c.ver, c.data,
      );
    }
  }

  /** Replace the node table with a restored one and drop chunks that do not belong to it. */
  restoreNodes(nodes: FsNode[], ver: number) {
    this.tx(() => {
      const sql = this.storage.sql;
      sql.exec(`DELETE FROM fs_node`);
      this.nodes.clear();
      this.children.clear();
      this.fidIndex.clear();
      this.cache.clear();
      this.dirtyCount = 0;
      this.dirtyNodes.clear();
      let maxFid = 0;
      // Durable Object SQLite forbids TEMP tables; use a scratch table inside the transaction.
      sql.exec(`CREATE TABLE IF NOT EXISTS fs_keep_fid(fid INTEGER PRIMARY KEY, chunks INTEGER)`);
      sql.exec(`DELETE FROM fs_keep_fid`);
      for (const n of nodes) {
        this.addNode(n);
        this.persistNode(n);
        maxFid = Math.max(maxFid, n.fid);
        if (n.fid) sql.exec(`INSERT OR REPLACE INTO fs_keep_fid(fid, chunks) VALUES (?, ?)`, n.fid, Math.ceil(n.size / CHUNK_SIZE));
      }
      if (!this.nodes.has("/")) {
        const root = { path: "/", fid: 0, mode: S_IFDIR | 0o700, size: 0, mtime: Date.now() };
        this.addNode(root);
        this.persistNode(root);
      }
      sql.exec(`DELETE FROM fs_chunk WHERE fid NOT IN (SELECT fid FROM fs_keep_fid)`);
      sql.exec(`DELETE FROM fs_chunk WHERE idx >= (SELECT chunks FROM fs_keep_fid k WHERE k.fid = fs_chunk.fid)`);
      sql.exec(`DROP TABLE fs_keep_fid`);
      this.nextFid = Math.max(this.nextFid, maxFid + 1);
      this.ver = Math.max(this.ver, ver + 1);
      this.setMeta("nextFid", this.nextFid);
      this.setMeta("ver", this.ver);
    });
  }

  /** Erase everything (used before a restore into a non-empty store). */
  wipe() {
    this.tx(() => {
      for (const t of ["fs_node", "fs_chunk", "fs_cow", "fs_meta"]) this.storage.sql.exec(`DELETE FROM ${t}`);
    });
    this.nodes.clear();
    this.children.clear();
    this.cache.clear();
    this.fidIndex.clear();
    this.dirtyCount = 0;
    this.dirtyNodes.clear();
    this.cut = null;
    this.nextFid = 1;
    this.ver = 1;
    this.load();
  }

  // ---------------------------------------------------------------- PGlite Filesystem hooks

  async syncToFs(_relaxedDurability?: boolean) {
    this.flush();
  }

  async closeFs() {
    this.flush();
  }

  // ---------------------------------------------------------------- BaseFilesystem API

  chmod(path: string, mode: number): void {
    const n = this.resolve(path);
    n.mode = (n.mode & ~0o7777) | (mode & 0o7777);
    this.dirtyNodes.add(n.path);
  }

  close(fd: number): void {
    this.fds.delete(fd);
  }

  fstat(fd: number): FsStats {
    const n = this.fds.get(fd);
    if (!n) throw new FsError("EBADF", `Bad file descriptor ${fd}`);
    return this.stat(n);
  }

  lstat(path: string): FsStats {
    return this.stat(this.resolve(path));
  }

  private stat(n: FsNode): FsStats {
    const blksize = 4096;
    return {
      dev: 0, ino: 0, mode: n.mode, nlink: 1, uid: 0, gid: 0, rdev: 0,
      size: n.size, blksize, blocks: Math.ceil(n.size / blksize),
      atime: n.mtime, mtime: n.mtime, ctime: n.mtime,
    };
  }

  mkdir(path: string, options?: { recursive?: boolean; mode?: number }): void {
    const p = norm(path);
    if (this.nodes.has(p)) {
      if (options?.recursive) return;
      throw new FsError("EEXIST", `File exists: ${p}`);
    }
    const parent = parentOf(p);
    if (!this.nodes.has(parent)) {
      if (!options?.recursive) throw new FsError("ENOENT", `No such directory: ${parent}`);
      this.mkdir(parent, options);
    }
    if (this.resolve(parent).fid !== 0) throw new FsError("ENOTDIR", `Not a directory: ${parent}`);
    this.flush();
    const n: FsNode = { path: p, fid: 0, mode: S_IFDIR | ((options?.mode ?? 0o700) & 0o7777), size: 0, mtime: Date.now() };
    this.addNode(n);
    this.persistNode(n);
  }

  open(path: string, _flags?: string, _mode?: number): number {
    const n = this.resolve(path);
    const fd = this.nextFd++;
    this.fds.set(fd, n);
    return fd;
  }

  readdir(path: string): string[] {
    const n = this.resolve(path);
    if (n.fid !== 0) throw new FsError("ENOTDIR", `Not a directory: ${path}`);
    return [...(this.children.get(n.path) ?? [])];
  }

  read(fd: number, buffer: Uint8Array, offset: number, length: number, position: number): number {
    const n = this.file(fd);
    if (position >= n.size || length <= 0) return 0;
    if (!this.isLive(n)) {
      // unlinked while open: content is gone (we do not keep unlinked files alive)
      new Uint8Array(buffer.buffer, buffer.byteOffset + offset, Math.min(length, n.size - position)).fill(0);
      return Math.min(length, n.size - position);
    }
    const total = Math.min(length, n.size - position);
    const dst = new Uint8Array(buffer.buffer, buffer.byteOffset + offset, total);
    let done = 0;
    while (done < total) {
      const pos = position + done;
      const idx = Math.floor(pos / CHUNK_SIZE);
      const within = pos - idx * CHUNK_SIZE;
      const take = Math.min(CHUNK_SIZE - within, total - done);
      const e = this.chunk(n.fid, idx);
      dst.set(e.data.subarray(within, within + take), done);
      done += take;
    }
    return total;
  }

  write(fd: number, buffer: Uint8Array, offset: number, length: number, position: number): number {
    const n = this.file(fd);
    if (length <= 0) return 0;
    // BaseFilesystem passes the heap ArrayBuffer (not a view) for writes.
    const src = ArrayBuffer.isView(buffer)
      ? new Uint8Array(buffer.buffer, buffer.byteOffset + offset, length)
      : new Uint8Array(buffer as unknown as ArrayBuffer, offset, length);
    // Grow the logical size first: a flush triggered mid-write trims chunks to n.size.
    if (position + length > n.size) n.size = position + length;
    n.mtime = Date.now();
    if (!this.isLive(n)) return length; // unlinked while open: discard (like writing to a deleted file)
    this.dirtyNodes.add(n.path);
    let done = 0;
    while (done < length) {
      const pos = position + done;
      const idx = Math.floor(pos / CHUNK_SIZE);
      const within = pos - idx * CHUNK_SIZE;
      const take = Math.min(CHUNK_SIZE - within, length - done);
      const e = this.chunk(n.fid, idx);
      e.data.set(src.subarray(done, done + take), within);
      this.markDirty(e);
      done += take;
    }
    if (this.dirtyCount >= this.dirtyLimit) this.flush();
    return length;
  }

  rename(oldPath: string, newPath: string): void {
    const from = norm(oldPath);
    const to = norm(newPath);
    if (from === to) return;
    const n = this.resolve(from);
    if (!this.nodes.has(parentOf(to))) throw new FsError("ENOENT", `No such directory: ${parentOf(to)}`);
    this.flush();
    this.tx(() => {
      const existing = this.nodes.get(to);
      if (existing) {
        if (existing.fid === 0) {
          if ((this.children.get(to)?.size ?? 0) > 0) throw new FsError("ENOTEMPTY", `Directory not empty: ${to}`);
          this.storage.sql.exec(`DELETE FROM fs_node WHERE path=?`, to);
          this.dropNode(to);
        } else this.removeFile(existing);
      }
      const moves: FsNode[] = [n];
      if (n.fid === 0) for (const m of this.nodes.values()) if (m.path.startsWith(from + "/")) moves.push(m);
      for (const m of moves) {
        const oldP = m.path;
        const newP = to + oldP.slice(from.length);
        const kids = this.children.get(oldP);
        this.storage.sql.exec(`DELETE FROM fs_node WHERE path=?`, oldP);
        this.nodes.delete(oldP);
        this.children.get(parentOf(oldP))?.delete(baseName(oldP));
        this.children.delete(oldP);
        m.path = newP;
        this.addNode(m);
        if (kids) this.children.set(newP, kids);
        this.persistNode(m);
      }
    });
  }

  rmdir(path: string): void {
    const n = this.resolve(path);
    if (n.fid !== 0) throw new FsError("ENOTDIR", `Not a directory: ${path}`);
    if ((this.children.get(n.path)?.size ?? 0) > 0) throw new FsError("ENOTEMPTY", `Directory not empty: ${path}`);
    this.flush();
    this.noteChange();
    this.storage.sql.exec(`DELETE FROM fs_node WHERE path=?`, n.path);
    this.dropNode(n.path);
  }

  private removeFile(n: FsNode) {
    this.cowFile(n.fid);
    this.noteChange();
    this.storage.sql.exec(`DELETE FROM fs_chunk WHERE fid=?`, n.fid);
    this.storage.sql.exec(`DELETE FROM fs_node WHERE path=?`, n.path);
    this.dropCachedFile(n.fid);
    this.dropNode(n.path);
  }

  truncate(path: string, len = 0): void {
    const n = this.resolve(path);
    if (n.fid === 0) throw new FsError("EISDIR", `Is a directory: ${path}`);
    if (len === n.size) return;
    this.flush();
    if (len > n.size) {
      // Growing: the new range reads as zeros (missing chunks are sparse).
      n.size = len;
      n.mtime = Date.now();
      this.persistNode(n);
      return;
    }
    const keep = Math.ceil(len / CHUNK_SIZE);
    const total = Math.ceil(n.size / CHUNK_SIZE);
    this.tx(() => {
      const sql = this.storage.sql;
      if (keep <= total - keep) {
        // Cheaper to move the surviving chunks to a fresh file id: old chunks under the old
        // id can never be resurrected by a restore, and nothing large is copied.
        const oldFid = n.fid;
        const newFid = this.nextFid++;
        this.setMeta("nextFid", this.nextFid);
        n.fid = newFid;
        this.fidIndex.delete(oldFid);
        this.fidIndex.set(newFid, n);
        for (let i = 0; i < keep; i++) {
          const src = this.readChunkRaw(oldFid, i);
          const fresh: CacheEntry = { fid: newFid, idx: i, data: src, dirty: false };
          this.evict(1);
          this.cache.set(ckey(newFid, i), fresh);
          this.markDirty(fresh);
        }
        this.cowFile(oldFid);
        sql.exec(`DELETE FROM fs_chunk WHERE fid=?`, oldFid);
        this.dropCachedFile(oldFid);
      } else {
        // Few chunks removed: write zero-length tombstones so restores cannot resurrect them.
        this.cowFile(n.fid, keep);
        this.dropCachedFile(n.fid, keep);
        for (let i = keep; i < total; i++) {
          sql.exec(
            `INSERT INTO fs_chunk(fid, idx, ver, data) VALUES (?, ?, ?, ?)
             ON CONFLICT(fid, idx) DO UPDATE SET ver=excluded.ver, data=excluded.data`,
            n.fid, i, this.ver, new Uint8Array(0),
          );
        }
      }
      // Zero the tail of the last surviving chunk.
      if (len % CHUNK_SIZE !== 0 && keep > 0) {
        const e = this.chunk(n.fid, keep - 1);
        e.data.fill(0, len % CHUNK_SIZE);
        this.markDirty(e);
      }
      n.size = len;
      n.mtime = Date.now();
      this.persistNode(n);
    });
    this.flush();
  }

  unlink(path: string): void {
    const n = this.resolve(path);
    if (n.fid === 0) throw new FsError("EISDIR", `Is a directory: ${path}`);
    this.flush();
    this.tx(() => this.removeFile(n));
  }

  utimes(path: string, _atime: number, mtime: number): void {
    const n = this.resolve(path);
    n.mtime = mtime;
    this.dirtyNodes.add(n.path);
  }

  writeFile(path: string, data: string | Uint8Array, options?: { encoding?: string; mode?: number; flag?: string }): void {
    const p = norm(path);
    const parent = this.nodes.get(parentOf(p));
    if (!parent) throw new FsError("ENOENT", `No such directory: ${parentOf(p)}`);
    if (parent.fid !== 0) throw new FsError("ENOTDIR", `Not a directory: ${parent.path}`);
    let n = this.nodes.get(p);
    if (n && n.fid === 0) throw new FsError("EISDIR", `Is a directory: ${p}`);
    if (n) {
      this.truncate(p, 0);
    } else {
      this.flush();
      n = { path: p, fid: this.nextFid++, mode: S_IFREG | ((options?.mode ?? 0o600) & 0o7777), size: 0, mtime: Date.now() };
      this.tx(() => {
        this.setMeta("nextFid", this.nextFid);
        this.addNode(n!);
        this.persistNode(n!);
      });
    }
    const bytes = typeof data === "string" ? new TextEncoder().encode(data) : data;
    if (bytes.length) {
      const fd = this.open(p);
      try {
        this.write(fd, bytes, 0, bytes.length, 0);
      } finally {
        this.close(fd);
      }
    }
  }
}
