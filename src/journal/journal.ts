import type { JournalRecord } from "../fs/do-storage-fs";
import type { BlobStore } from "../replication/blobstore";
import { FencedError } from "../replication/replicator";

/**
 * A durable, fenced commit log in object storage, for hosts whose local disk is not durable
 * (Lambda MicroVMs, Fargate). Every flush is appended here before the request is acknowledged;
 * after a crash the next host restores the last snapshot and replays the log.
 *
 *   <prefix>/j/<segment>.log   frames: u32 length | u32 FNV-1a of payload | payload
 *
 * Two modes, same layout:
 *  - "append" (S3 Express One Zone): records are appended to the current segment with
 *    WriteOffsetBytes, which only succeeds when the offset equals the object's size: a
 *    compare-and-swap. Segments roll after `segmentRecords` appends or `segmentBytes`.
 *  - "objects" (any S3): every record is its own segment, created with If-None-Match.
 *
 * Fencing: a writer opens the log by reading it to the end and appending a SEAL frame. From
 * then on, a previous writer's next append fails (wrong offset, or the segment exists), so it
 * can never acknowledge another write. Anything it appended before the seal is in the log and
 * replayed by the new writer.
 */

export type JournalMode = "append" | "objects";

export interface JournalEnd {
  seg: number;
  size: number;
}

export interface JournalOptions {
  /** Database prefix, e.g. `tenants/acme`. */
  prefix: string;
  mode: JournalMode;
  writerId: string;
  /** Append mode: roll to a new segment after this many appends. Default 4096 (S3 caps parts at 10,000). */
  segmentRecords?: number;
  /** Append mode: roll after this many bytes. Default 64MB (bounds memory during recovery). */
  segmentBytes?: number;
  log?: (msg: string, extra?: Record<string, unknown>) => void;
}

const T_RECORD = 1;
const T_SEAL = 2;
const MAGIC = new TextEncoder().encode("PGS3JR01");

const fnv = (b: Uint8Array) => {
  let h = 0x811c9dc5;
  for (let i = 0; i < b.length; i++) h = Math.imul(h ^ b[i], 0x01000193);
  return h >>> 0;
};

function frame(type: number, body: Uint8Array): Uint8Array {
  const payload = new Uint8Array(1 + body.length);
  payload[0] = type;
  payload.set(body, 1);
  const out = new Uint8Array(8 + payload.length);
  const dv = new DataView(out.buffer);
  dv.setUint32(0, payload.length);
  dv.setUint32(4, fnv(payload));
  out.set(payload, 8);
  return out;
}

function* frames(bytes: Uint8Array): Generator<{ type: number; body: Uint8Array }> {
  const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let at = 0;
  while (at < bytes.length) {
    if (at + 8 > bytes.length) throw new Error("journal: truncated frame header");
    const len = dv.getUint32(at);
    const sum = dv.getUint32(at + 4);
    const payload = bytes.subarray(at + 8, at + 8 + len);
    if (payload.length !== len) throw new Error("journal: truncated frame");
    if (fnv(payload) !== sum) throw new Error("journal: checksum mismatch");
    yield { type: payload[0], body: payload.subarray(1) };
    at += 8 + len;
  }
}

/** Binary form of a record: magic | u32 header length | header JSON | chunk bytes. */
export function encodeRecord(r: JournalRecord, writer = ""): Uint8Array {
  const header = new TextEncoder().encode(
    JSON.stringify({
      w: writer,
      ver: r.ver, fmt: r.fmt, nextFid: r.nextFid, nodes: r.nodes, deleted: r.deleted, locs: r.locs,
      chunks: r.chunks.map((c) => [c.fid, c.idx, c.ver, c.data.length]),
    }),
  );
  const body = r.chunks.reduce((n, c) => n + c.data.length, 0);
  const out = new Uint8Array(MAGIC.length + 4 + header.length + body);
  out.set(MAGIC, 0);
  new DataView(out.buffer).setUint32(MAGIC.length, header.length);
  out.set(header, MAGIC.length + 4);
  let at = MAGIC.length + 4 + header.length;
  for (const c of r.chunks) {
    out.set(c.data, at);
    at += c.data.length;
  }
  return out;
}

export function decodeRecord(b: Uint8Array): JournalRecord {
  for (let i = 0; i < MAGIC.length; i++) if (b[i] !== MAGIC[i]) throw new Error("not a journal record");
  const hl = new DataView(b.buffer, b.byteOffset).getUint32(MAGIC.length);
  const h = JSON.parse(new TextDecoder().decode(b.subarray(MAGIC.length + 4, MAGIC.length + 4 + hl)));
  let at = MAGIC.length + 4 + hl;
  const chunks = (h.chunks as [number, number, number, number][]).map(([fid, idx, ver, len]) => {
    const data = b.slice(at, at + len);
    at += len;
    return { fid, idx, ver, data };
  });
  return { ver: h.ver, fmt: h.fmt, nextFid: h.nextFid, nodes: h.nodes, deleted: h.deleted, locs: h.locs, chunks };
}

const pad = (n: number) => n.toString().padStart(12, "0");

export class Journal {
  readonly store: BlobStore;
  readonly o: Required<Omit<JournalOptions, "log">> & Pick<JournalOptions, "log">;
  /** Current (last) segment, its size and append count. -1: no segment yet. */
  private seg = -1;
  private size = 0;
  private count = 0;
  private opened = false;
  fenced: string | null = null;
  stats = { appends: 0, bytes: 0, ms: 0 };
  /** Where the log ended when open() read it, before this writer's seal. */
  endBeforeSeal: JournalEnd = { seg: -1, size: 0 };

  constructor(store: BlobStore, opts: JournalOptions) {
    this.store = store;
    this.o = { segmentRecords: 4096, segmentBytes: 64 * 2 ** 20, ...opts, prefix: opts.prefix.replace(/\/+$/, "") };
    if (this.o.mode === "append" && !store.append) throw new Error("journal: append mode needs a store with append (S3 Express One Zone)");
  }

  private key(seg: number) {
    return `${this.o.prefix}/j/${pad(seg)}.log`;
  }

  private segOf(key: string) {
    const m = /\/j\/(\d+)\.log$/.exec(key);
    return m ? Number(m[1]) : null;
  }

  /** Segments present, ascending. */
  private async segments(from = 0): Promise<number[]> {
    const out: number[] = [];
    for (const o of await this.store.list(`${this.o.prefix}/j/`)) {
      const s = this.segOf(o.key);
      if (s !== null && s >= from) out.push(s);
    }
    return out.sort((a, b) => a - b);
  }

  /**
   * Read every record from segment `from` on, then seal the log for this writer. Records are
   * handed to `apply` in order, one segment at a time (so memory stays bounded however long the
   * log is); callers skip those covered by their snapshot. Returns how many records were read.
   */
  async open(from = 0, apply: (records: JournalRecord[]) => void = () => {}): Promise<number> {
    let total = 0;
    // A fresh read each time (open() may be called again, e.g. to rebuild a stale local copy).
    this.seg = -1;
    this.size = 0;
    this.count = 0;
    this.opened = false;
    for (let attempt = 0; attempt < 20; attempt++) {
      const all = await this.segments();
      // Read from `from`, but always at least the last segment: appends continue there.
      const start = all.length ? Math.min(from, all[all.length - 1]) : from;
      const todo = all.filter((x) => x >= Math.max(start, this.seg));
      // Fetch a few segments ahead (one object per record in objects mode), apply in order.
      const ahead = this.o.mode === "objects" ? 16 : 2;
      for (let i = 0; i < todo.length; i += ahead) {
        const batch = todo.slice(i, i + ahead);
        const objs = await Promise.all(batch.map((s) => this.store.get(this.key(s))));
        for (const [k, s] of batch.entries()) {
          const obj = objs[k];
          if (!obj) continue; // trimmed meanwhile
          const skip = s === this.seg ? this.size : 0; // already read on a previous attempt
          if (s !== this.seg) this.count = 0;
          const records: JournalRecord[] = [];
          for (const f of frames(obj.body.subarray(skip))) {
            this.count++;
            if (f.type === T_RECORD && s >= from) records.push(decodeRecord(f.body));
          }
          this.seg = s;
          this.size = obj.body.length;
          if (records.length) {
            apply(records);
            total += records.length;
          }
        }
      }
      this.endBeforeSeal = { seg: this.seg, size: this.size };
      // Seal. If someone appended meanwhile, read what they wrote and try again.
      const seal = frame(T_SEAL, new TextEncoder().encode(JSON.stringify({ writer: this.o.writerId, at: new Date().toISOString() })));
      if (await this.tryAppend(seal)) {
        this.opened = true;
        this.fenced = null;
        this.o.log?.("journal opened", { segment: this.seg, records: total });
        return total;
      }
    }
    throw new Error("journal: could not seal the log (another writer keeps appending)");
  }

  /** Where the log ends now (after this writer's last append). */
  get end(): JournalEnd {
    return { seg: this.seg, size: this.size };
  }

  /** Where a snapshot taken now should start replay from: records from here on may be newer. */
  get position() {
    return Math.max(0, this.seg);
  }

  /**
   * Append one record durably. Throws FencedError if another writer has opened the log since
   * (this writer must stop acknowledging writes).
   */
  async append(r: JournalRecord): Promise<void> {
    if (this.fenced) throw new FencedError(this.fenced);
    if (!this.opened) throw new Error("journal: open() first");
    const t0 = Date.now();
    const f = frame(T_RECORD, encodeRecord(r, this.o.writerId));
    if (!(await this.tryAppend(f))) {
      this.fenced = "another writer opened the journal";
      throw new FencedError(this.fenced);
    }
    this.stats.appends++;
    this.stats.bytes += f.length;
    this.stats.ms += Date.now() - t0;
  }

  /**
   * Did this exact frame land at `offset`? An append whose response was lost looks, on retry, like
   * someone else wrote first; frames are unique (they carry the writer id), so compare bytes.
   */
  private async landed(key: string, offset: number, f: Uint8Array) {
    const got = await this.store.getRange(key, offset, f.length).catch(() => null);
    if (!got || got.length !== f.length) return false;
    for (let i = 0; i < f.length; i++) if (got[i] !== f[i]) return false;
    return true;
  }

  /** Append a frame with compare-and-swap semantics. False: someone else wrote first. */
  private async tryAppend(f: Uint8Array): Promise<boolean> {
    const roll =
      this.seg < 0 ||
      this.o.mode === "objects" ||
      this.count >= this.o.segmentRecords ||
      this.size + f.length > this.o.segmentBytes;
    if (roll) {
      const next = this.seg + 1;
      // Create-if-absent. Append mode uses an append at offset 0 (works on directory buckets,
      // where If-None-Match is not documented); objects mode uses If-None-Match.
      const ok =
        (this.o.mode === "append"
          ? await this.store.append!(this.key(next), 0, f)
          : !!(await this.store.put(this.key(next), f, { ifNoneMatch: "*" }))) || (await this.landed(this.key(next), 0, f));
      if (!ok) return false;
      this.seg = next;
      this.size = f.length;
      this.count = 1;
      return true;
    }
    const ok = (await this.store.append!(this.key(this.seg), this.size, f)) || (await this.landed(this.key(this.seg), this.size, f));
    if (!ok) return false;
    this.size += f.length;
    this.count++;
    return true;
  }

  /**
   * Delete segments before `from` (covered by a committed snapshot). The last segment always
   * stays: it tells the next writer where the log ends.
   */
  async trim(from: number) {
    const segs = await this.segments();
    const last = segs[segs.length - 1];
    const dead = segs.filter((s) => s < from && s !== last).map((s) => this.key(s));
    if (dead.length) await this.store.delete(dead);
    return dead.length;
  }
}
