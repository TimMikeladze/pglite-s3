import type { DOStorageFS, FsNode } from "../fs/do-storage-fs";
import type { BlobStore } from "./blobstore";
import { decodeIndex, decodeNodes, decodePack, encodeIndex, encodeNodes, encodePack } from "./pack";
import { Fetcher } from "../tiering/fetcher";

/**
 * Replicates a DOStorageFS to object storage as a chain of immutable packs.
 *
 *   <prefix>/HEAD                       the single commit point (JSON), written with If-Match
 *   <prefix>/b/<hi>/<n>.pack           base snapshot packs (consistent cut at version hi)
 *   <prefix>/d/<hi>/<n>.pack           delta packs: chunks with version in (lo, hi]
 *   <prefix>/n/<hi>.json.gz            node table (paths, sizes) as of cut hi
 *   <prefix>/i/<hi>.idx                where each chunk of a cut lives (pack, byte range)
 *   <prefix>/c/<hi>/<n>.pack           packs copied from a parent when a fork detaches
 *
 * Tiering: packs are written uncompressed (chunks are already compressed) so any chunk can be
 * read with a range request, and every commit uploads a location index. A base then *refers* to
 * chunks that are already in object storage instead of uploading them again, a restore can be
 * lazy (indexes + node table only), and local storage can drop cold chunks and fetch them back.
 *
 * A restore applies base + deltas keeping the highest version per chunk, then installs the
 * newest node table. Every cut is crash-consistent, so Postgres simply runs crash recovery.
 *
 * Fencing: opening a replicator bumps HEAD.epoch with a conditional write; every commit is
 * conditional on the HEAD etag. A second writer (or a zombie) can never commit.
 *
 * Forks: a fork is a new prefix whose HEAD points at the parent's packs (no copying). The parent
 * keeps those packs alive via a pin object, <parent>/pins/<child>.json, which every deletion
 * honors. A fork's own commits go under its own prefix; its first rebase drops the pin.
 */

export interface Head {
  v: 1;
  epoch: number;
  writer: string;
  hi: number;
  nodes: string;
  base: { hi: number; packs: string[]; bytes: number; nodes?: string; at?: string; index?: string } | null;
  deltas: { lo: number; hi: number; packs: string[]; bytes: number; nodes?: string; at?: string; index?: string }[];
  deltaBytes: number;
  updatedAt: string;
  /** Set on a fork until its first rebase: where its inherited packs live, and its pin. */
  parent?: { prefix: string; hi: number; pins: string[] } | null;
  /** With a commit journal: replay records from this segment on (records with ver > hi). */
  journal?: { from: number } | null;
}

/** A version that can be forked from: the base or any delta still in HEAD. */
export interface HistoryPoint {
  hi: number;
  kind: "base" | "delta";
  at: string | null;
}

interface Pin {
  child: string;
  keys: string[];
  createdAt: string;
}

interface ShipState {
  kind: "base" | "delta";
  nodesHash?: string;
  lo: number;
  hi: number;
  cursor: { phase: 0 | 1; fid: number; idx: number } | null;
  packs: string[];
  bytes: number;
  nodes: string;
  /** Packs written without gzip, with a location index (tiering). */
  tiered?: boolean;
  /** Detach: copy referenced packs owned by other databases into this one. */
  detach?: boolean;
  /** Base only: older packs this base refers to, and their size. */
  refPacks?: string[];
  refBytes?: number;
  /** Detach: foreign pack key -> copied key. */
  remap?: Record<string, string>;
  index?: string;
  /** Journal segment to replay from once this cut is committed. */
  journalFrom?: number;
}

interface RepState {
  lastHi: number;
  /** Node table key + content hash (ignoring mtimes) of the last commit, to skip re-uploads. */
  nodes?: { key: string; hash: string };
  ship: ShipState | null;
  fenced: string | null;
}

export interface ReplicatorOptions {
  /** Key prefix for this database, e.g. `tenants/acme`. */
  prefix: string;
  /** Uncompressed bytes per pack. Default 8MB. */
  packBytes?: number;
  /** Take a new base once deltas exceed max(minBaseInterval, ratio * base). */
  rebaseRatio?: number;
  minRebaseBytes?: number;
  maxDeltas?: number;
  writerId?: string;
  /** Parallel pack downloads during restore. Default 6. */
  restoreConcurrency?: number;
  /**
   * Write range-readable packs plus location indexes, so bases refer to existing data, restores
   * and forks can be lazy, and local storage can evict cold chunks. Default: on when chunks are
   * compressed at rest (tiered packs are not gzipped, so uncompressed chunks would ship ~8x larger).
   */
  tiering?: boolean;
  /**
   * With a commit journal: its current position (segment). Read when a cut starts and recorded
   * in HEAD, so a restore knows where replay starts and the journal can be trimmed behind it.
   */
  journalPosition?: () => number;
  log?: (msg: string, extra?: Record<string, unknown>) => void;
}

export class FencedError extends Error {
  constructor(msg: string) {
    super(msg);
    this.name = "FencedError";
  }
}

const pad = (n: number) => n.toString().padStart(12, "0");

/** Hash of the node table's structure (paths, ids, modes, sizes), ignoring mtimes. */
async function hashNodes(nodes: FsNode[]): Promise<string> {
  const text = JSON.stringify(nodes.map((n) => [n.path, n.fid, n.mode, n.size]).sort((a, b) => (a[0] < b[0] ? -1 : 1)));
  const d = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return [...new Uint8Array(d)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

export class Replicator {
  readonly fs: DOStorageFS;
  readonly store: BlobStore;
  readonly opts: Required<Omit<ReplicatorOptions, "log" | "tiering" | "journalPosition">> &
    Pick<ReplicatorOptions, "log" | "tiering" | "journalPosition">;
  private head: Head | null = null;
  private etag: string | null = null;
  private state: RepState;
  private opened = false;
  lastError: string | null = null;
  lastShipAt: number | null = null;

  constructor(fs: DOStorageFS, store: BlobStore, opts: ReplicatorOptions) {
    this.fs = fs;
    this.store = store;
    this.opts = {
      packBytes: 8 * 2 ** 20,
      rebaseRatio: 1,
      minRebaseBytes: 256 * 2 ** 20,
      maxDeltas: 200,
      restoreConcurrency: 6,
      writerId: crypto.randomUUID(),
      ...opts,
      prefix: opts.prefix.replace(/\/+$/, ""),
    };
    const saved = fs.getMeta("replicator");
    this.state = saved ? JSON.parse(String(saved)) : { lastHi: 0, ship: null, fenced: null };
  }

  private key(...parts: string[]) {
    return [this.opts.prefix, ...parts].join("/");
  }

  private save() {
    this.fs.putMeta("replicator", JSON.stringify(this.state));
  }

  private log(msg: string, extra?: Record<string, unknown>) {
    this.opts.log?.(msg, extra);
  }

  get fenced() {
    return this.state.fenced;
  }

  /** True when flushed changes exist that are not yet committed to object storage. */
  get pending() {
    return this.state.ship !== null || this.fs.lastChangeVersion > this.state.lastHi;
  }

  status() {
    return {
      lastHi: this.state.lastHi,
      localVersion: this.fs.version,
      pending: this.pending,
      shipping: this.state.ship ? { kind: this.state.ship.kind, packs: this.state.ship.packs.length, bytes: this.state.ship.bytes } : null,
      fenced: this.state.fenced,
      epoch: this.head?.epoch ?? null,
      deltas: this.head?.deltas.length ?? 0,
      baseBytes: this.head?.base?.bytes ?? 0,
      deltaBytes: this.head?.deltaBytes ?? 0,
      lastShipAt: this.lastShipAt,
      lastError: this.lastError,
    };
  }

  /**
   * Conditional HEAD write. A "precondition failed" can be a false negative when a retried request
   * already succeeded (lost response), so on failure re-read HEAD and accept it if it is ours.
   */
  private async putHead(next: Head, cond: { ifMatch?: string; ifNoneMatch?: "*" }): Promise<string | null> {
    const body = JSON.stringify(next);
    const etag = await this.store.put(this.key("HEAD"), new TextEncoder().encode(body), cond);
    if (etag) return etag;
    const cur = await this.store.get(this.key("HEAD"));
    if (cur && new TextDecoder().decode(cur.body) === body) return cur.etag;
    return null;
  }

  private async readHead() {
    const got = await this.store.get(this.key("HEAD"));
    if (!got) return { head: null, etag: null };
    return { head: JSON.parse(new TextDecoder().decode(got.body)) as Head, etag: got.etag };
  }

  /** Does object storage already hold this database? */
  async remoteExists() {
    // A HEAD without a base is a claim marker (see claim()): nothing to restore yet.
    return !!(await this.readHead()).head?.base;
  }

  /**
   * Take the database over *before* restoring it (hosts with a commit journal): bump HEAD's epoch,
   * or create an empty HEAD if no snapshot exists yet. From then on the previous owner can no
   * longer commit snapshots. That matters because each host numbers versions on its own: a late
   * snapshot from the old owner could otherwise carry versions above the new owner's journal
   * records, and recovery would skip those records as covered. Resets local replication state:
   * call it right before restoring into empty local storage.
   */
  async claim(): Promise<Head> {
    for (let attempt = 0; attempt < 10; attempt++) {
      const { head, etag } = await this.readHead();
      const now = new Date().toISOString();
      const next: Head = head
        ? { ...head, epoch: head.epoch + 1, writer: this.opts.writerId, updatedAt: now }
        : { v: 1, epoch: 1, writer: this.opts.writerId, hi: 0, nodes: "", base: null, deltas: [], deltaBytes: 0, updatedAt: now, parent: null };
      const newEtag = await this.putHead(next, head ? { ifMatch: etag! } : { ifNoneMatch: "*" });
      if (!newEtag) continue;
      this.head = next;
      this.etag = newEtag;
      this.state = { lastHi: 0, ship: null, fenced: null };
      if (this.fs.openCut) this.fs.endCut();
      this.save();
      this.opened = true;
      return next;
    }
    throw new Error("could not claim HEAD: it keeps changing");
  }

  /**
   * Restore the database from object storage into the (wiped) local store.
   * Call before PGlite boots. Returns false when there is nothing to restore.
   */
  async restore(o: { lazy?: boolean } = {}): Promise<boolean> {
    const { head, etag } = await this.readHead();
    if (!head?.base) return false;
    const t0 = Date.now();
    if (Replicator.indexed(head)) {
      await this.restoreIndexed(head, o.lazy ?? false);
      this.head = head;
      this.etag = etag;
      this.log("restored", { hi: head.hi, lazy: o.lazy ?? false, indexes: 1 + head.deltas.length, ms: Date.now() - t0 });
      return true;
    }
    this.fs.wipe();
    const packs = [...(head.base?.packs ?? []), ...head.deltas.flatMap((d) => d.packs)];
    // Packs are applied with "highest version wins", so order does not matter: fetch in parallel.
    let chunks = 0;
    let next = 0;
    const worker = async () => {
      while (next < packs.length) {
        const key = packs[next++];
        const obj = await this.store.get(key);
        if (!obj) throw new Error(`restore: missing pack ${key} referenced by HEAD`);
        const { fmt, chunks: cs } = await decodePack(obj.body);
        this.fs.storage.transactionSync(() => this.fs.restoreChunks(cs, fmt));
        chunks += cs.length;
      }
    };
    await Promise.all(Array.from({ length: Math.min(this.opts.restoreConcurrency, packs.length) }, worker));
    const nodesObj = await this.store.get(head.nodes);
    if (!nodesObj) throw new Error(`restore: missing node table ${head.nodes}`);
    const restoredNodes = await decodeNodes(nodesObj.body);
    this.fs.restoreNodes(restoredNodes, head.hi);
    this.state = { lastHi: head.hi, ship: null, fenced: null, nodes: { key: head.nodes, hash: await hashNodes(restoredNodes) } };
    this.save();
    this.head = head;
    this.etag = etag;
    this.log("restored", { hi: head.hi, packs: packs.length, chunks, ms: Date.now() - t0 });
    return true;
  }

  /** The committed HEAD as last seen by this replicator (after open/restore/commit). */
  get committed(): Head | null {
    return this.head;
  }

  /** Every cut in HEAD has a location index: the database can be restored lazily. */
  static indexed(head: Head) {
    return !!head.base?.index && head.deltas.every((d) => !!d.index);
  }

  /**
   * Restore from location indexes: chunk locations and the node table, no chunk data. With
   * `lazy`, chunks are fetched on first read; otherwise everything is fetched now.
   */
  private async restoreIndexed(head: Head, lazy: boolean) {
    this.fs.wipe();
    const keys = [head.base!.index!, ...head.deltas.map((d) => d.index!)];
    let next = 0;
    const worker = async () => {
      while (next < keys.length) {
        const key = keys[next++];
        const obj = await this.store.get(key);
        if (!obj) throw new Error(`restore: missing index ${key} referenced by HEAD`);
        const ix = await decodeIndex(obj.body);
        this.fs.atomic(() => this.fs.restoreLocs(ix));
      }
    };
    await Promise.all(Array.from({ length: Math.min(4, keys.length) }, worker));
    const nodesObj = await this.store.get(head.nodes);
    if (!nodesObj) throw new Error(`restore: missing node table ${head.nodes}`);
    const restoredNodes = await decodeNodes(nodesObj.body);
    this.fs.restoreNodes(restoredNodes, head.hi);
    this.state = { lastHi: head.hi, ship: null, fenced: null, nodes: { key: head.nodes, hash: await hashNodes(restoredNodes) } };
    this.save();
    if (!lazy) await new Fetcher(this.fs, this.store).fetchAll();
  }

  /**
   * Claim the database for this writer: verify local state matches HEAD and bump the epoch.
   * After this, any older writer's commit fails.
   */
  async open() {
    const { head, etag } = await this.readHead();
    if (head) {
      const committedOurShip = !!this.state.ship && head.hi === this.state.ship.hi && head.nodes === this.state.ship.nodes;
      if (head.hi !== this.state.lastHi && !committedOurShip) {
        return this.fence(`remote HEAD is at ${head.hi} but local replica committed ${this.state.lastHi}; another writer owns this database`);
      }
      if (committedOurShip) {
        // We crashed after committing HEAD but before recording it locally.
        this.finishCommitLocally(this.state.ship!);
      }
      const next: Head = { ...head, epoch: head.epoch + 1, writer: this.opts.writerId, updatedAt: new Date().toISOString() };
      const newEtag = await this.putHead(next, { ifMatch: etag! });
      if (!newEtag) return this.fence("lost the race to claim HEAD");
      this.head = next;
      this.etag = newEtag;
    } else {
      this.head = null;
      this.etag = null;
    }
    this.state.fenced = null;
    this.save();
    this.opened = true;
  }

  /** Stop for good: record why, close any open cut (no more copy-on-write cost), throw. */
  private fence(reason: string): never {
    this.state.fenced = reason;
    this.state.ship = null;
    if (this.fs.openCut) this.fs.endCut();
    this.save();
    throw new FencedError(reason);
  }

  private finishCommitLocally(ship: ShipState) {
    this.fs.atomic(() => {
      if (ship.tiered && this.fs.openCut) this.fs.commitLocs(ship.kind, ship.hi, ship.remap);
      this.state.lastHi = ship.hi;
      if (ship.nodesHash) this.state.nodes = { key: ship.nodes, hash: ship.nodesHash };
      this.state.ship = null;
      if (this.fs.openCut) this.fs.endCut();
      this.save();
    });
  }

  private chooseKind(): "base" | "delta" | null {
    const h = this.head;
    if (!h || !h.base) return "base";
    if (!this.pending) return null;
    const limit = Math.max(this.opts.minRebaseBytes, this.opts.rebaseRatio * h.base.bytes);
    if (h.deltaBytes > limit || h.deltas.length >= this.opts.maxDeltas) return "base";
    return "delta";
  }

  /**
   * Ship (or continue shipping) one cut. Stops early when `budgetMs` is exceeded and returns
   * `{ more: true }`; call again (e.g. from a Durable Object alarm) to continue.
   */
  step(o: { budgetMs?: number; forceBase?: boolean; detach?: boolean } = {}): Promise<{ more: boolean; committed?: number }> {
    // One step at a time: an explicit replicate() can overlap a background tick.
    const run = this.stepChain.then(() => this.stepOnce(o));
    this.stepChain = run.catch(() => {});
    return run;
  }

  private stepChain: Promise<unknown> = Promise.resolve();

  private async stepOnce({ budgetMs = 20_000, forceBase = false, detach = false }: { budgetMs?: number; forceBase?: boolean; detach?: boolean } = {}): Promise<{ more: boolean; committed?: number }> {
    if (this.state.fenced) throw new FencedError(this.state.fenced);
    if (!this.opened) await this.open();
    if (this.state.fenced) throw new FencedError(this.state.fenced);
    const t0 = Date.now();
    try {
      let ship = this.state.ship;
      if (ship && !this.fs.openCut) {
        // Local cut state was lost (should not happen); start over.
        this.state.ship = ship = null;
      }
      if (!ship) {
        const kind = forceBase || detach ? "base" : this.chooseKind();
        if (!kind) return { more: false };
        const lo = kind === "base" ? 0 : this.state.lastHi;
        // Once any chunk may be remote-only, every cut must be indexed (a base must refer to it).
        const tiered = (this.opts.tiering ?? !!this.fs.codec) || this.fs.tiered;
        const cut = this.fs.beginCut(lo, { refs: tiered && kind === "base" });
        // Object names embed the writer id: a fenced writer can upload garbage, but can never
        // overwrite objects that the current owner's HEAD references.
        const tag = `${pad(cut.hi)}-${this.opts.writerId.slice(0, 8)}`;
        const nodesHash = await hashNodes(cut.nodes);
        let nodesKey: string;
        const ownNodes = !detach || this.state.nodes?.key.startsWith(this.opts.prefix + "/");
        if (ownNodes && this.state.nodes && this.state.nodes.hash === nodesHash && this.head?.nodes === this.state.nodes.key) {
          nodesKey = this.state.nodes.key; // structure unchanged: reuse the committed node table
        } else {
          nodesKey = this.key("n", `${tag}.json.gz`);
          await this.store.put(nodesKey, await encodeNodes(cut.nodes));
        }
        ship = {
          kind, lo, hi: cut.hi, cursor: { phase: 0, fid: -1, idx: -1 }, packs: [], bytes: 0, nodes: nodesKey, nodesHash, tiered, detach,
          journalFrom: this.opts.journalPosition?.(),
        };
        this.state.ship = ship;
        this.save();
        this.log("cut", { kind, lo, hi: cut.hi });
      }
      while (ship.cursor) {
        if (Date.now() - t0 > budgetMs) return { more: true };
        const { chunks, next } = this.fs.readCut(ship.cursor, this.opts.packBytes);
        const s = ship;
        if (chunks.length) {
          // Chunks already compressed at rest gain little from gzip; skip it to save CPU. Tiered
          // packs are never gzipped: each chunk must be readable with a range request.
          const fmt = this.fs.chunkFormat;
          const { bytes, raw, locs } = await encodePack(chunks, { fmt, gzip: !s.tiered && !this.fs.codec });
          const tag = `${pad(s.hi)}-${this.opts.writerId.slice(0, 8)}`;
          const key = this.key(s.kind === "base" ? "b" : "d", tag, `${s.packs.length.toString().padStart(6, "0")}.pack`);
          await this.store.put(key, bytes);
          this.fs.atomic(() => {
            if (s.tiered && locs) this.fs.addShipLocs(key, bytes.length, fmt, locs);
            s.packs.push(key);
            s.bytes += bytes.length;
            s.cursor = next;
            this.save();
          });
          this.log("pack", { key, chunks: chunks.length, raw, stored: bytes.length });
        } else {
          s.cursor = next;
          this.save();
        }
      }
      if (ship.tiered && !ship.index) {
        if (!(await this.finishIndex(ship, t0, budgetMs))) return { more: true };
      }
      await this.commit(ship);
      this.lastError = null;
      this.lastShipAt = Date.now();
      return { more: this.pending, committed: ship.hi };
    } catch (e: any) {
      this.lastError = String(e?.message ?? e);
      throw e;
    }
  }

  /**
   * Tiered cuts: copy foreign packs (detach), then upload the location index. Returns false when
   * the time budget ran out (progress is saved; call step() again).
   */
  private async finishIndex(ship: ShipState, t0: number, budgetMs: number): Promise<boolean> {
    if (ship.kind === "base" && !ship.refPacks) {
      const refs = this.fs.cutRefPacks();
      ship.refPacks = refs.map((r) => r.key);
      ship.refBytes = refs.reduce((n, r) => n + r.bytes, 0);
      ship.remap = {};
      this.save();
    }
    if (ship.detach) {
      // A detached database owns all its data: copy packs that belong to the database it was
      // forked from. Copies keep their byte layout, so the index only needs the new key.
      const tag = `${pad(ship.hi)}-${this.opts.writerId.slice(0, 8)}`;
      const foreign = (ship.refPacks ?? []).filter((k) => !k.startsWith(this.opts.prefix + "/"));
      for (const [i, from] of foreign.entries()) {
        if (ship.remap![from]) continue;
        if (Date.now() - t0 > budgetMs) return false;
        const obj = await this.store.get(from);
        if (!obj) throw new Error(`detach: missing pack ${from}`);
        const to = this.key("c", tag, `${i.toString().padStart(6, "0")}.pack`);
        await this.store.put(to, obj.body);
        ship.remap![from] = to;
        this.save();
      }
    }
    const remap = ship.remap ?? {};
    const ix = this.fs.cutIndex(remap);
    const key = this.key("i", `${pad(ship.hi)}-${this.opts.writerId.slice(0, 8)}.idx`);
    await this.store.put(key, await encodeIndex(ix));
    ship.refPacks = (ship.refPacks ?? []).map((k) => remap[k] ?? k);
    ship.index = key;
    this.save();
    return true;
  }

  private async commit(ship: ShipState) {
    const prev = this.head;
    const now = new Date().toISOString();
    const index = ship.index ? { index: ship.index } : {};
    const journal = ship.journalFrom !== undefined ? { journal: { from: ship.journalFrom } } : {};
    let next: Head;
    if (ship.kind === "base" || !prev) {
      const packs = [...ship.packs, ...(ship.refPacks ?? []).filter((k) => !ship.packs.includes(k))];
      next = {
        v: 1, epoch: prev?.epoch ?? 1, writer: this.opts.writerId, hi: ship.hi, nodes: ship.nodes,
        base: { hi: ship.hi, packs, bytes: ship.bytes + (ship.refBytes ?? 0), nodes: ship.nodes, at: now, ...index },
        deltas: [], deltaBytes: 0, updatedAt: now, parent: null, ...journal,
      };
      // A fork's base may still refer to data owned by the database it was forked from: keep the
      // pins on those owners (they only ever shrink, so they are rewritten after the commit).
      const foreign = this.foreignKeys(next);
      if (foreign.size) {
        const pins = [...foreign.keys()].map((owner) => this.pinKeyIn(owner));
        for (const [owner, keys] of foreign) {
          if (!prev?.parent?.pins?.includes(this.pinKeyIn(owner))) await this.writePin(owner, keys);
        }
        next.parent = { prefix: prev?.parent?.prefix ?? [...foreign.keys()][0], hi: prev?.parent?.hi ?? 0, pins };
      }
    } else {
      next = {
        ...prev, hi: ship.hi, nodes: ship.nodes, writer: this.opts.writerId, updatedAt: now,
        deltas: [...prev.deltas, { lo: ship.lo, hi: ship.hi, packs: ship.packs, bytes: ship.bytes, nodes: ship.nodes, at: now, ...index }],
        deltaBytes: prev.deltaBytes + ship.bytes, ...journal,
      };
    }
    const etag = await this.putHead(next, this.etag ? { ifMatch: this.etag } : { ifNoneMatch: "*" });
    if (!etag) return this.fence("HEAD changed underneath us (another writer committed); refusing to continue");
    this.head = next;
    this.etag = etag;
    this.finishCommitLocally(ship);
    this.log("commit", { kind: ship.kind, hi: ship.hi, packs: ship.packs.length, refs: ship.refPacks?.length ?? 0, bytes: ship.bytes });

    // Garbage: on a rebase, whatever the previous chain held that the new base does not refer to.
    // Deltas keep their node tables so that any version in HEAD can be forked from.
    if (ship.kind === "base" && prev) {
      const keep = new Set(Replicator.keysOf(next));
      const old = Replicator.keysOf(prev).filter((k) => !keep.has(k));
      try {
        await this.deleteUnpinned(old);
        const foreign = this.foreignKeys(next);
        for (const [owner, keys] of foreign) await this.writePin(owner, keys);
        const stale = (prev.parent?.pins ?? []).filter((p) => !next.parent?.pins.includes(p));
        if (stale.length) await this.store.delete(stale);
      } catch (e) {
        this.log("gc failed (orphans are harmless; run collectGarbage later)", { error: String(e) });
      }
    }
  }

  /** Every object a HEAD refers to (excluding HEAD itself). */
  static keysOf(h: Head): string[] {
    return [
      h.nodes,
      ...(h.base?.packs ?? []),
      ...(h.base?.nodes ? [h.base.nodes] : []),
      ...(h.base?.index ? [h.base.index] : []),
      ...h.deltas.flatMap((d) => [...d.packs, ...(d.nodes ? [d.nodes] : []), ...(d.index ? [d.index] : [])]),
    ].filter(Boolean);
  }

  /** Keys in `h` owned by other databases, grouped by owner. */
  private foreignKeys(h: Head): Map<string, string[]> {
    const out = new Map<string, string[]>();
    for (const k of new Set(Replicator.keysOf(h))) {
      if (k.startsWith(this.opts.prefix + "/")) continue;
      const owner = ownerOf(k);
      if (!out.has(owner)) out.set(owner, []);
      out.get(owner)!.push(k);
    }
    return out;
  }

  private pinKeyIn(owner: string) {
    return `${owner}/pins/${this.opts.prefix.split("/").pop()}.json`;
  }

  private async writePin(owner: string, keys: string[]) {
    const pin: Pin = { child: this.opts.prefix, keys, createdAt: new Date().toISOString() };
    await this.store.put(this.pinKeyIn(owner), new TextEncoder().encode(JSON.stringify(pin)));
  }

  private async pinnedKeys(): Promise<Set<string>> {
    const pinned = new Set<string>();
    for (const p of await livePins(this.store, this.opts.prefix)) for (const k of p.keys) pinned.add(k);
    return pinned;
  }

  /** Delete keys under our own prefix that no fork has pinned. Never touches other prefixes. */
  private async deleteUnpinned(keys: string[]) {
    const own = keys.filter((k) => k.startsWith(this.opts.prefix + "/") && !k.startsWith(this.key("pins") + "/"));
    if (!own.length) return;
    const pinned = await this.pinnedKeys();
    const dead = own.filter((k) => !pinned.has(k));
    if (dead.length) await this.store.delete(dead);
  }

  /** Forks that currently pin this database's objects. */
  async listForks(): Promise<string[]> {
    return (await livePins(this.store, this.opts.prefix)).map((p) => p.child.split("/").pop()!);
  }

  /** Versions that can be forked from, oldest first. */
  async history(): Promise<HistoryPoint[]> {
    return readHistory(this.store, this.opts.prefix);
  }

  /** Delete objects under the prefix that HEAD does not reference (e.g. from crashed ships). */
  async collectGarbage({ minAgeMs = 60 * 60 * 1000 } = {}) {
    const { head } = await this.readHead();
    if (!head) return { deleted: 0 };
    const live = new Set([this.key("HEAD"), ...Replicator.keysOf(head)]);
    if (this.state.ship) {
      live.add(this.state.ship.nodes);
      for (const p of this.state.ship.packs) live.add(p);
      if (this.state.ship.index) live.add(this.state.ship.index);
      for (const p of Object.values(this.state.ship.remap ?? {})) live.add(p);
    }
    const pinned = await this.pinnedKeys();
    const all = await this.store.list(this.opts.prefix + "/");
    const now = Date.now();
    const dead = all
      // Pins, the journal and the router's registry are managed elsewhere.
      .filter((o) => !o.key.startsWith(this.key("pins") + "/") && !o.key.startsWith(this.key("j") + "/") && o.key !== this.key("OWNER"))
      .filter((o) => !live.has(o.key) && !pinned.has(o.key) && now - o.lastModified >= minAgeMs)
      .map((o) => o.key);
    if (dead.length) await this.store.delete(dead);
    return { deleted: dead.length };
  }
}

/**
 * The database prefix that owns an object key. Keys are `<prefix>/b|d|c/<tag>/<n>.pack`,
 * `<prefix>/n/<tag>.json.gz` or `<prefix>/i/<tag>.idx`, so parse from the end: a tenant may itself be named "b", "d" or "n".
 */
export const ownerOf = (key: string) => {
  const parts = key.split("/");
  const strip = key.endsWith(".pack") ? 3 : key.endsWith(".json.gz") || key.endsWith(".idx") ? 2 : 0;
  if (!strip || parts.length <= strip) throw new Error(`not a pglite-s3 data key: ${key}`);
  return parts.slice(0, -strip).join("/");
};

export class ForkError extends Error {
  /** 409: conflicts with existing state; 400: the request itself is invalid. */
  readonly status: 400 | 409;
  constructor(msg: string, status: 400 | 409 = 409) {
    super(msg);
    this.name = "ForkError";
    this.status = status;
  }
}

/**
 * Pins that still protect something. A pin is stale when its fork no longer references the
 * pinned keys (it detached or was destroyed) or when its fork never got a HEAD (creation died
 * part-way; only after `graceMs`, so a fork being created right now keeps its pin). Stale pins are
 * deleted here, so a failed cleanup can never block garbage collection or destroy for good.
 */
export async function livePins(
  store: BlobStore,
  prefix: string,
  { graceMs = 10 * 60 * 1000 }: { graceMs?: number } = {},
): Promise<{ key: string; child: string; keys: string[] }[]> {
  const live: { key: string; child: string; keys: string[] }[] = [];
  const stale: string[] = [];
  for (const o of await store.list(`${prefix}/pins/`)) {
    const got = await store.get(o.key);
    if (!got) continue;
    let pin: Pin;
    try {
      pin = JSON.parse(new TextDecoder().decode(got.body));
    } catch {
      throw new Error(`unreadable pin ${o.key}`); // be conservative: keep everything
    }
    const childHead = await store.get(`${pin.child}/HEAD`);
    if (!childHead) {
      if (Date.now() - Date.parse(pin.createdAt) > graceMs) stale.push(o.key);
      else live.push({ key: o.key, child: pin.child, keys: pin.keys });
      continue;
    }
    const h = JSON.parse(new TextDecoder().decode(childHead.body)) as Head;
    if (!h.parent?.pins?.includes(o.key)) stale.push(o.key);
    else live.push({ key: o.key, child: pin.child, keys: pin.keys });
  }
  if (stale.length) await store.delete(stale);
  return live;
}

/**
 * Fork a database by reference: write a HEAD for `toPrefix` that points at the source's packs
 * as of version `at` (default: latest committed). Nothing is copied. The source (and, for a
 * fork of a fork, every database whose packs are referenced) gets a pin so its garbage
 * collection keeps those packs until the fork rebases or is destroyed.
 */
export async function forkDatabase(
  store: BlobStore,
  o: { fromPrefix: string; toPrefix: string; at?: number; atLeast?: number },
): Promise<{ hi: number; pins: string[] }> {
  const from = o.fromPrefix.replace(/\/+$/, "");
  const to = o.toPrefix.replace(/\/+$/, "");
  if (from === to) throw new ForkError("cannot fork a database onto itself", 400);
  const childName = to.split("/").pop()!;
  for (let attempt = 0; attempt < 5; attempt++) {
    const got = await store.get(`${from}/HEAD`);
    if (!got) throw new ForkError(`source has no committed data yet (${from}/HEAD missing)`);
    const head = JSON.parse(new TextDecoder().decode(got.body)) as Head;
    if (!head.base) throw new ForkError("source has no base snapshot yet");
    if (o.atLeast !== undefined && head.hi < o.atLeast) {
      throw new ForkError(`source HEAD is at ${head.hi}, behind the requested ${o.atLeast}; retry`);
    }
    const at = o.at ?? head.hi;
    let deltas: Head["deltas"];
    let nodes: string | undefined;
    if (at === head.base.hi) {
      deltas = [];
      nodes = head.base.nodes ?? (at === head.hi ? head.nodes : undefined);
    } else {
      const i = head.deltas.findIndex((d) => d.hi === at);
      if (i < 0) {
        const points = [head.base.hi, ...head.deltas.map((d) => d.hi)].join(", ");
        throw new ForkError(`version ${at} is not in the source's history (available: ${points})`, 400);
      }
      deltas = head.deltas.slice(0, i + 1);
      nodes = deltas[i].nodes ?? (at === head.hi ? head.nodes : undefined);
    }
    if (!nodes) throw new ForkError(`version ${at} predates per-version file tables; fork the latest version instead`, 400);

    // Pin every referenced key in the database that owns it.
    const keys = [
      ...head.base.packs, ...(head.base.index ? [head.base.index] : []),
      ...deltas.flatMap((d) => [...d.packs, ...(d.index ? [d.index] : [])]), nodes,
    ];
    const byOwner = new Map<string, string[]>();
    for (const k of keys) {
      const owner = ownerOf(k);
      if (!byOwner.has(owner)) byOwner.set(owner, []);
      byOwner.get(owner)!.push(k);
    }
    const pins: string[] = [];
    for (const [owner, ks] of byOwner) {
      const pinKey = `${owner}/pins/${childName}.json`;
      const pin: Pin = { child: to, keys: ks, createdAt: new Date().toISOString() };
      await store.put(pinKey, new TextEncoder().encode(JSON.stringify(pin)));
      pins.push(pinKey);
    }

    // If the source rebased while we pinned, its GC may already have deleted what we pinned. Retry.
    const again = await store.get(`${from}/HEAD`);
    const now = again ? (JSON.parse(new TextDecoder().decode(again.body)) as Head) : null;
    if (!now || now.base?.hi !== head.base.hi || (now.base?.packs ?? []).join() !== head.base.packs.join()) {
      await store.delete(pins);
      continue;
    }

    const child: Head = {
      v: 1, epoch: 1, writer: "fork", hi: at, nodes,
      base: { ...head.base }, deltas,
      deltaBytes: deltas.reduce((n, d) => n + d.bytes, 0),
      updatedAt: new Date().toISOString(),
      parent: { prefix: from, hi: at, pins },
    };
    const etag = await store.put(`${to}/HEAD`, new TextEncoder().encode(JSON.stringify(child)), { ifNoneMatch: "*" });
    if (!etag) {
      await store.delete(pins);
      throw new ForkError(`target ${to} already exists`);
    }
    return { hi: at, pins };
  }
  throw new ForkError("source kept rebasing during the fork; try again");
}

/** Versions of a database that can be forked from, oldest first. Reads HEAD only. */
export async function readHistory(store: BlobStore, prefix: string): Promise<HistoryPoint[]> {
  const got = await store.get(`${prefix}/HEAD`);
  if (!got) return [];
  const head = JSON.parse(new TextDecoder().decode(got.body)) as Head;
  const out: HistoryPoint[] = [];
  if (head.base) out.push({ hi: head.base.hi, kind: "base", at: head.base.at ?? null });
  for (const d of head.deltas) out.push({ hi: d.hi, kind: "delta", at: d.at ?? null });
  return out;
}
