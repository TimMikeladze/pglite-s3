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

export async function encodePack(chunks: CutChunk[]): Promise<{ bytes: Uint8Array; raw: number }> {
  const raw = chunks.reduce((s, c) => s + c.data.length, 0);
  const body = new Uint8Array(raw);
  let off = 0;
  for (const c of chunks) {
    body.set(c.data, off);
    off += c.data.length;
  }
  const header = new TextEncoder().encode(JSON.stringify({ chunks: chunks.map((c) => [c.fid, c.idx, c.ver, c.data.length]) }));
  const z = await gzip(body);
  const out = new Uint8Array(MAGIC.length + 4 + header.length + z.length);
  out.set(MAGIC, 0);
  new DataView(out.buffer).setUint32(MAGIC.length, header.length);
  out.set(header, MAGIC.length + 4);
  out.set(z, MAGIC.length + 4 + header.length);
  return { bytes: out, raw };
}

export async function decodePack(bytes: Uint8Array): Promise<CutChunk[]> {
  for (let i = 0; i < MAGIC.length; i++) if (bytes[i] !== MAGIC[i]) throw new Error("not a pglite-s3 pack");
  const hl = new DataView(bytes.buffer, bytes.byteOffset).getUint32(MAGIC.length);
  const header = JSON.parse(new TextDecoder().decode(bytes.subarray(MAGIC.length + 4, MAGIC.length + 4 + hl)));
  const body = await gunzip(bytes.subarray(MAGIC.length + 4 + hl));
  const out: CutChunk[] = [];
  let off = 0;
  for (const [fid, idx, ver, len] of header.chunks as number[][]) {
    out.push({ fid, idx, ver, data: body.subarray(off, off + len) });
    off += len;
  }
  return out;
}

export async function encodeNodes(nodes: FsNode[]): Promise<Uint8Array> {
  return gzip(new TextEncoder().encode(JSON.stringify(nodes.map((n) => [n.path, n.fid, n.mode, n.size, n.mtime]))));
}

export async function decodeNodes(bytes: Uint8Array): Promise<FsNode[]> {
  const rows = JSON.parse(new TextDecoder().decode(await gunzip(bytes))) as [string, number, number, number, number][];
  return rows.map(([path, fid, mode, size, mtime]) => ({ path, fid, mode, size, mtime }));
}
