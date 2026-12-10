import type { DOStorageFS } from "../fs/do-storage-fs";
import type { BlobStore } from "./blobstore";
import { decodeNodes, decodePack, encodeNodes, encodePack } from "./pack";

/**
 * Replicates a DOStorageFS to object storage as a chain of immutable packs.
 *
 *   <prefix>/HEAD                       the single commit point (JSON), written with If-Match
 *   <prefix>/b/<hi>/<n>.pack           base snapshot packs (consistent cut at version hi)
 *   <prefix>/d/<hi>/<n>.pack           delta packs: chunks with version in (lo, hi]
 *   <prefix>/n/<hi>.json.gz            node table (paths, sizes) as of cut hi
 *
 * A restore applies base + deltas keeping the highest version per chunk, then installs the
 * newest node table. Every cut is crash-consistent, so Postgres simply runs crash recovery.
 *
 * Fencing: opening a replicator bumps HEAD.epoch with a conditional write; every commit is
 * conditional on the HEAD etag. A second writer (or a zombie) can never commit.
 */

export interface Head {
  v: 1;
  epoch: number;
  writer: string;
  hi: number;
  nodes: string;
  base: { hi: number; packs: string[]; bytes: number } | null;
  deltas: { lo: number; hi: number; packs: string[]; bytes: number }[];
  deltaBytes: number;
  updatedAt: string;
}

interface ShipState {
  kind: "base" | "delta";
  lo: number;
  hi: number;
  cursor: { phase: 0 | 1; fid: number; idx: number } | null;
  packs: string[];
  bytes: number;
  nodes: string;
}

interface RepState {
  lastHi: number;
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
  log?: (msg: string, extra?: Record<string, unknown>) => void;
}

export class FencedError extends Error {
  constructor(msg: string) {
    super(msg);
    this.name = "FencedError";
  }
}

const pad = (n: number) => n.toString().padStart(12, "0");

export class Replicator {
  readonly fs: DOStorageFS;
  readonly store: BlobStore;
  readonly opts: Required<Omit<ReplicatorOptions, "log">> & Pick<ReplicatorOptions, "log">;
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
      maxDeltas: 1000,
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

  private async readHead() {
    const got = await this.store.get(this.key("HEAD"));
    if (!got) return { head: null, etag: null };
    return { head: JSON.parse(new TextDecoder().decode(got.body)) as Head, etag: got.etag };
  }

  /** Does object storage already hold this database? */
  async remoteExists() {
    return (await this.readHead()).head !== null;
  }

  /**
   * Restore the database from object storage into the (wiped) local store.
   * Call before PGlite boots. Returns false when there is nothing to restore.
   */
  async restore(): Promise<boolean> {
    const { head, etag } = await this.readHead();
    if (!head) return false;
    const t0 = Date.now();
    this.fs.wipe();
    const packs = [...(head.base?.packs ?? []), ...head.deltas.flatMap((d) => d.packs)];
    let chunks = 0;
    for (const key of packs) {
      const obj = await this.store.get(key);
      if (!obj) throw new Error(`restore: missing pack ${key} referenced by HEAD`);
      const cs = await decodePack(obj.body);
      this.fs.storage.transactionSync(() => this.fs.restoreChunks(cs));
      chunks += cs.length;
    }
    const nodesObj = await this.store.get(head.nodes);
    if (!nodesObj) throw new Error(`restore: missing node table ${head.nodes}`);
    this.fs.restoreNodes(await decodeNodes(nodesObj.body), head.hi);
    this.state = { lastHi: head.hi, ship: null, fenced: null };
    this.save();
    this.head = head;
    this.etag = etag;
    this.log("restored", { hi: head.hi, packs: packs.length, chunks, ms: Date.now() - t0 });
    return true;
  }

  /**
   * Claim the database for this writer: verify local state matches HEAD and bump the epoch.
   * After this, any older writer's commit fails.
   */
  async open() {
    const { head, etag } = await this.readHead();
    if (head) {
      if (head.hi !== this.state.lastHi && !(this.state.ship && head.hi === this.state.ship.hi)) {
        this.state.fenced = `remote HEAD is at ${head.hi} but local replica committed ${this.state.lastHi}; another writer owns this database`;
        this.save();
        throw new FencedError(this.state.fenced);
      }
      if (this.state.ship && head.hi === this.state.ship.hi) {
        // We crashed after committing HEAD but before recording it locally.
        this.finishCommitLocally(this.state.ship);
      }
      const next: Head = { ...head, epoch: head.epoch + 1, writer: this.opts.writerId, updatedAt: new Date().toISOString() };
      const newEtag = await this.store.put(this.key("HEAD"), new TextEncoder().encode(JSON.stringify(next)), { ifMatch: etag! });
      if (!newEtag) {
        this.state.fenced = "lost the race to claim HEAD";
        this.save();
        throw new FencedError(this.state.fenced);
      }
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

  private finishCommitLocally(ship: ShipState) {
    this.state.lastHi = ship.hi;
    this.state.ship = null;
    if (this.fs.openCut) this.fs.endCut();
    this.save();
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
  async step({ budgetMs = 20_000, forceBase = false }: { budgetMs?: number; forceBase?: boolean } = {}): Promise<{ more: boolean; committed?: number }> {
    if (this.state.fenced) throw new FencedError(this.state.fenced);
    if (!this.opened) await this.open();
    const t0 = Date.now();
    try {
      let ship = this.state.ship;
      if (ship && !this.fs.openCut) {
        // Local cut state was lost (should not happen); start over.
        this.state.ship = ship = null;
      }
      if (!ship) {
        const kind = forceBase ? "base" : this.chooseKind();
        if (!kind) return { more: false };
        const lo = kind === "base" ? 0 : this.state.lastHi;
        const cut = this.fs.beginCut(lo);
        // Object names embed the writer id: a fenced writer can upload garbage, but can never
        // overwrite objects that the current owner's HEAD references.
        const tag = `${pad(cut.hi)}-${this.opts.writerId.slice(0, 8)}`;
        const nodesKey = this.key("n", `${tag}.json.gz`);
        await this.store.put(nodesKey, await encodeNodes(cut.nodes));
        ship = { kind, lo, hi: cut.hi, cursor: { phase: 0, fid: -1, idx: -1 }, packs: [], bytes: 0, nodes: nodesKey };
        this.state.ship = ship;
        this.save();
        this.log("cut", { kind, lo, hi: cut.hi });
      }
      while (ship.cursor) {
        if (Date.now() - t0 > budgetMs) return { more: true };
        const { chunks, next } = this.fs.readCut(ship.cursor, this.opts.packBytes);
        if (chunks.length) {
          const { bytes, raw } = await encodePack(chunks);
          const tag = `${pad(ship.hi)}-${this.opts.writerId.slice(0, 8)}`;
          const key = this.key(ship.kind === "base" ? "b" : "d", tag, `${ship.packs.length.toString().padStart(6, "0")}.pack`);
          await this.store.put(key, bytes);
          ship.packs.push(key);
          ship.bytes += bytes.length;
          this.log("pack", { key, chunks: chunks.length, raw, stored: bytes.length });
        }
        ship.cursor = next;
        this.save();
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

  private async commit(ship: ShipState) {
    const prev = this.head;
    const now = new Date().toISOString();
    const next: Head =
      ship.kind === "base" || !prev
        ? {
            v: 1, epoch: prev?.epoch ?? 1, writer: this.opts.writerId, hi: ship.hi, nodes: ship.nodes,
            base: { hi: ship.hi, packs: ship.packs, bytes: ship.bytes }, deltas: [], deltaBytes: 0, updatedAt: now,
          }
        : {
            ...prev, hi: ship.hi, nodes: ship.nodes, writer: this.opts.writerId, updatedAt: now,
            deltas: [...prev.deltas, { lo: ship.lo, hi: ship.hi, packs: ship.packs, bytes: ship.bytes }],
            deltaBytes: prev.deltaBytes + ship.bytes,
          };
    const body = new TextEncoder().encode(JSON.stringify(next));
    const etag = await this.store.put(this.key("HEAD"), body, this.etag ? { ifMatch: this.etag } : { ifNoneMatch: "*" });
    if (!etag) {
      this.state.fenced = "HEAD changed underneath us (another writer committed); refusing to continue";
      this.save();
      throw new FencedError(this.state.fenced);
    }
    this.head = next;
    this.etag = etag;
    this.finishCommitLocally(ship);
    this.log("commit", { kind: ship.kind, hi: ship.hi, packs: ship.packs.length, bytes: ship.bytes });

    // Garbage: everything the new HEAD no longer references.
    const garbage: string[] = [];
    if (prev && prev.nodes !== next.nodes) garbage.push(prev.nodes);
    if (ship.kind === "base" && prev) {
      garbage.push(...(prev.base?.packs ?? []), ...prev.deltas.flatMap((d) => d.packs));
    }
    if (garbage.length) {
      try {
        await this.store.delete(garbage);
      } catch (e) {
        this.log("gc failed (orphans are harmless; run collectGarbage later)", { error: String(e) });
      }
    }
  }

  /** Delete objects under the prefix that HEAD does not reference (e.g. from crashed ships). */
  async collectGarbage({ minAgeMs = 60 * 60 * 1000 } = {}) {
    const { head } = await this.readHead();
    if (!head) return { deleted: 0 };
    const live = new Set([this.key("HEAD"), head.nodes, ...(head.base?.packs ?? []), ...head.deltas.flatMap((d) => d.packs)]);
    if (this.state.ship) {
      live.add(this.state.ship.nodes);
      for (const p of this.state.ship.packs) live.add(p);
    }
    const all = await this.store.list(this.opts.prefix + "/");
    const now = Date.now();
    const dead = all.filter((o) => !live.has(o.key) && now - o.lastModified >= minAgeMs).map((o) => o.key);
    if (dead.length) await this.store.delete(dead);
    return { deleted: dead.length };
  }
}
