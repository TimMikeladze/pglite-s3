import type { CutChunk, FsNode } from "../fs/do-storage-fs";

/**
 * Pack: one immutable object holding a batch of chunks.
 *   "PGS3PK01" | u32 headerLen | header JSON | gzip(concatenated chunk data)
 *   header = { chunks: [fid, idx, ver, len][] }
 */
const MAGIC = new TextEncoder().encode("PGS3PK01");

export async function gzip(data: Uint8Array): Promise<Uint8Array> {
  const stream = new Blob([data as BlobPart]).stream().pipeThrough(new CompressionStream("gzip"));
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

export async function gunzip(data: Uint8Array): Promise<Uint8Array> {
  const stream = new Blob([data as BlobPart]).stream().pipeThrough(new DecompressionStream("gzip"));
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

/** Where one chunk lives inside a pack object (absolute byte offset; only for un-gzipped packs). */
export interface ChunkLoc {
  fid: number;
  idx: number;
  ver: number;
  off: number;
  len: number;
}

export async function encodePack(
  chunks: CutChunk[],
  o: { fmt?: number; gzip?: boolean } = {},
): Promise<{ bytes: Uint8Array; raw: number; locs: ChunkLoc[] | null }> {
  const fmt = o.fmt ?? 1;
  const useGzip = o.gzip ?? true;
  const raw = chunks.reduce((s, c) => s + c.data.length, 0);
  const body = new Uint8Array(raw);
  let off = 0;
  for (const c of chunks) {
    body.set(c.data, off);
    off += c.data.length;
  }
  const header = new TextEncoder().encode(
    JSON.stringify({ fmt, z: useGzip ? "gzip" : "none", chunks: chunks.map((c) => [c.fid, c.idx, c.ver, c.data.length]) }),
  );
  const z = useGzip ? await gzip(body) : body;
  const out = new Uint8Array(MAGIC.length + 4 + header.length + z.length);
  out.set(MAGIC, 0);
  new DataView(out.buffer).setUint32(MAGIC.length, header.length);
  out.set(header, MAGIC.length + 4);
  out.set(z, MAGIC.length + 4 + header.length);
  // Without whole-body gzip every chunk is addressable with a range read.
  let locs: ChunkLoc[] | null = null;
  if (!useGzip) {
    locs = [];
    let at = MAGIC.length + 4 + header.length;
    for (const c of chunks) {
      locs.push({ fid: c.fid, idx: c.idx, ver: c.ver, off: at, len: c.data.length });
      at += c.data.length;
    }
  }
  return { bytes: out, raw, locs };
}

export async function decodePack(bytes: Uint8Array): Promise<{ fmt: number; chunks: CutChunk[]; locs: ChunkLoc[] | null }> {
  for (let i = 0; i < MAGIC.length; i++) if (bytes[i] !== MAGIC[i]) throw new Error("not a pglite-s3 pack");
  const hl = new DataView(bytes.buffer, bytes.byteOffset).getUint32(MAGIC.length);
  const header = JSON.parse(new TextDecoder().decode(bytes.subarray(MAGIC.length + 4, MAGIC.length + 4 + hl)));
  const bodyStart = MAGIC.length + 4 + hl;
  const rest = bytes.subarray(bodyStart);
  const body = header.z === "none" ? rest : await gunzip(rest);
  const out: CutChunk[] = [];
  let off = 0;
  for (const [fid, idx, ver, len] of header.chunks as number[][]) {
    out.push({ fid, idx, ver, data: body.subarray(off, off + len) });
    off += len;
  }
  const locs = header.z === "none" ? (() => {
    let at = bodyStart;
    return out.map((c) => { const l = { fid: c.fid, idx: c.idx, ver: c.ver, off: at, len: c.data.length }; at += c.data.length; return l; });
  })() : null;
  return { fmt: header.fmt ?? 1, chunks: out, locs };
}

export async function encodeNodes(nodes: FsNode[]): Promise<Uint8Array> {
  return gzip(new TextEncoder().encode(JSON.stringify(nodes.map((n) => [n.path, n.fid, n.mode, n.size, n.mtime]))));
}

export async function decodeNodes(bytes: Uint8Array): Promise<FsNode[]> {
  const rows = JSON.parse(new TextDecoder().decode(await gunzip(bytes))) as [string, number, number, number, number][];
  return rows.map(([path, fid, mode, size, mtime]) => ({ path, fid, mode, size, mtime }));
}

/**
 * Location index: for one commit (or a whole base), where every chunk lives.
 *   "PGS3IX01" | u32 headerLen | header JSON { packs, sizes } | gzip(u32 rows: fid, idx, ver, pack, off, len, fmt)
 * `pack` indexes into header.packs. Lazy restore and forks read only these, never whole packs.
 */
const IX_MAGIC = new TextEncoder().encode("PGS3IX01");

export interface IndexRows {
  packs: string[];
  sizes: number[];
  rows: Uint32Array;
}

export async function encodeIndex(ix: IndexRows): Promise<Uint8Array> {
  const header = new TextEncoder().encode(JSON.stringify({ v: 1, packs: ix.packs, sizes: ix.sizes }));
  const z = await gzip(new Uint8Array(ix.rows.buffer, ix.rows.byteOffset, ix.rows.byteLength));
  const out = new Uint8Array(IX_MAGIC.length + 4 + header.length + z.length);
  out.set(IX_MAGIC, 0);
  new DataView(out.buffer).setUint32(IX_MAGIC.length, header.length);
  out.set(header, IX_MAGIC.length + 4);
  out.set(z, IX_MAGIC.length + 4 + header.length);
  return out;
}

export async function decodeIndex(bytes: Uint8Array): Promise<IndexRows> {
  for (let i = 0; i < IX_MAGIC.length; i++) if (bytes[i] !== IX_MAGIC[i]) throw new Error("not a pglite-s3 index");
  const hl = new DataView(bytes.buffer, bytes.byteOffset).getUint32(IX_MAGIC.length);
  const header = JSON.parse(new TextDecoder().decode(bytes.subarray(IX_MAGIC.length + 4, IX_MAGIC.length + 4 + hl)));
  const raw = await gunzip(bytes.subarray(IX_MAGIC.length + 4 + hl));
  const rows = new Uint32Array(raw.byteLength / 4);
  new Uint8Array(rows.buffer).set(raw);
  if (rows.length % 7) throw new Error("corrupt index");
  return { packs: header.packs, sizes: header.sizes ?? header.packs.map(() => 0), rows };
}
