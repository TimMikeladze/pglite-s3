import { CHUNK_SIZE, type DOStorageFS, type RemoteLoc } from "../fs/do-storage-fs";
import type { BlobStore } from "../replication/blobstore";

export interface FetcherOptions {
  /** Parallel range requests. Default 6. */
  concurrency?: number;
  /** Largest single range request. Default 4MB (bounds memory: concurrency x this). */
  maxRangeBytes?: number;
  /** Merge two ranges in the same pack when the gap between them is at most this. Default 256KB. */
  maxGapBytes?: number;
  /** Chunks fetched on the first fault in a file (readahead). Doubles on sequential faults. Default 16 (1MB). */
  readahead?: number;
  /** Readahead cap in chunks. Default 256 (16MB). */
  maxReadahead?: number;
  /** Files up to this size are fetched whole on the first fault. Default 4MB. */
  wholeFileBytes?: number;
}

export interface FetchStats {
  faults: number;
  requests: number;
  chunks: number;
  bytes: number;
  ms: number;
}

interface Range {
  key: string;
  off: number;
  end: number;
  locs: RemoteLoc[];
}

/**
 * Brings remote-only chunks back into local storage. Reads that fault record their chunks; the
 * fetcher widens each fault into a readahead window, groups the chunks by pack, merges nearby
 * byte ranges into a few range GETs, and installs the result.
 */
export class Fetcher {
  readonly stats: FetchStats = { faults: 0, requests: 0, chunks: 0, bytes: 0, ms: 0 };
  private readonly o: Required<FetcherOptions>;
  /** Per file: where the last fault was and how wide the next readahead is. */
  private ra = new Map<number, { next: number; width: number }>();

  constructor(
    readonly fs: DOStorageFS,
    readonly store: BlobStore,
    opts: FetcherOptions = {},
  ) {
    this.o = {
      concurrency: 6,
      maxRangeBytes: 4 * 2 ** 20,
      maxGapBytes: 256 * 2 ** 10,
      readahead: 16,
      maxReadahead: 256,
      wholeFileBytes: 4 * 2 ** 20,
      ...opts,
    };
  }

  /** Fetch what the given faults need (plus readahead). Returns chunks installed. */
  async fetchMisses(misses: { fid: number; idx: number; size: number }[]): Promise<number> {
    this.stats.faults += misses.length;
    const want: RemoteLoc[] = [];
    const seen = new Set<string>();
    for (const m of misses) {
      let from = m.idx;
      let to = m.idx;
      const chunksInFile = Math.ceil(m.size / CHUNK_SIZE);
      if (m.size <= this.o.wholeFileBytes) {
        from = 0;
        to = chunksInFile - 1;
      } else {
        // Sequential faults (a scan) widen the window; random ones (index lookups) keep it small.
        const st = this.ra.get(m.fid);
        const sequential = !!st && m.idx >= st.next - 1 && m.idx <= st.next + st.width;
        const width = sequential ? Math.min(st!.width * 2, this.o.maxReadahead) : this.o.readahead;
        to = Math.min(m.idx + width - 1, chunksInFile - 1);
        this.ra.set(m.fid, { next: to + 1, width });
      }
      for (const l of this.fs.remoteLocs(m.fid, from, to)) {
        const k = `${l.fid}:${l.idx}`;
        if (!seen.has(k)) {
          seen.add(k);
          want.push(l);
        }
      }
    }
    return this.fetchLocs(want);
  }

  /** Fetch every remote chunk of a file (or of all files). */
  async fetchFile(fid: number, maxChunks = 1 << 30): Promise<number> {
    return this.fetchLocs(this.fs.remoteLocs(fid, 0, 2 ** 31, maxChunks));
  }

  /**
   * Fetch remote chunks until `maxBytes` (stored) or `budgetMs` is reached. `filter` picks files.
   * Returns chunks installed and whether anything remains.
   */
  async fetchAll(o: { maxBytes?: number; budgetMs?: number; filter?: (f: { path: string; evictable: boolean }) => boolean } = {}) {
    const t0 = Date.now();
    let installed = 0;
    let bytes = 0;
    for (const f of this.fs.remoteFiles()) {
      if (o.filter && !o.filter(f)) continue;
      let from = 0;
      while (true) {
        if ((o.budgetMs !== undefined && Date.now() - t0 > o.budgetMs) || (o.maxBytes !== undefined && bytes >= o.maxBytes)) {
          return { installed, more: true };
        }
        const locs = this.fs.remoteLocs(f.fid, from, 2 ** 31, 256);
        if (!locs.length) break;
        installed += await this.fetchLocs(locs);
        bytes += locs.reduce((n, l) => n + l.len, 0);
        from = locs[locs.length - 1].idx + 1;
      }
    }
    return { installed, more: false };
  }

  private plan(locs: RemoteLoc[]): Range[] {
    const byPack = new Map<string, RemoteLoc[]>();
    for (const l of locs) {
      if (!byPack.has(l.key)) byPack.set(l.key, []);
      byPack.get(l.key)!.push(l);
    }
    const ranges: Range[] = [];
    for (const [key, ls] of byPack) {
      ls.sort((a, b) => a.off - b.off);
      let cur: Range | null = null;
      for (const l of ls) {
        const end = l.off + l.len;
        if (cur && l.off - cur.end <= this.o.maxGapBytes && end - cur.off <= this.o.maxRangeBytes) {
          cur.end = Math.max(cur.end, end);
          cur.locs.push(l);
        } else {
          cur = { key, off: l.off, end, locs: [l] };
          ranges.push(cur);
        }
      }
    }
    return ranges;
  }

  private async fetchLocs(locs: RemoteLoc[]): Promise<number> {
    if (!locs.length) return 0;
    const t0 = Date.now();
    // All-zero chunks are stored as empty blobs: nothing to download.
    const empty = locs.filter((l) => l.len === 0);
    let installed = empty.length
      ? this.fs.installRemote(empty.map((l) => ({ fid: l.fid, idx: l.idx, ver: l.ver, fmt: l.fmt, data: new Uint8Array(0) })))
      : 0;
    const ranges = this.plan(locs.filter((l) => l.len > 0));
    let next = 0;
    const worker = async () => {
      while (next < ranges.length) {
        const r = ranges[next++];
        const body = await this.store.getRange(r.key, r.off, r.end - r.off);
        if (!body) throw new Error(`tiering: pack ${r.key} is missing from object storage`);
        if (body.length < r.end - r.off) throw new Error(`tiering: short read from ${r.key}`);
        this.stats.requests++;
        this.stats.bytes += body.length;
        installed += this.fs.installRemote(
          r.locs.map((l) => ({ fid: l.fid, idx: l.idx, ver: l.ver, fmt: l.fmt, data: body.slice(l.off - r.off, l.off - r.off + l.len) })),
        );
      }
    };
    await Promise.all(Array.from({ length: Math.min(this.o.concurrency, ranges.length) }, worker));
    this.stats.chunks += installed;
    this.stats.ms += Date.now() - t0;
    return installed;
  }
}
