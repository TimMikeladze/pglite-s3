/**
 * Synchronous chunk codecs. PGlite's filesystem calls are synchronous, so the async
 * CompressionStream is not an option inside the read/write path.
 *
 * Stored chunk format (fs_meta chunkFormat = 2):
 *   empty blob        -> all zeros
 *   [0x00, ...raw]    -> uncompressed
 *   [0x01, ...zstd]   -> zstd frame (content size included)
 * Format 1 (databases created before codecs existed) stores raw bytes with no header.
 */
export interface ChunkCodec {
  readonly name: string;
  compress(raw: Uint8Array): Uint8Array;
  decompress(z: Uint8Array): Uint8Array;
}

export const TAG_RAW = 0x00;
export const TAG_ZSTD = 0x01;

/** Keep the compressed form only when it saves at least this fraction. */
const MIN_SAVING = 0.1;

export function encodeChunk(raw: Uint8Array, codec: ChunkCodec | undefined): Uint8Array {
  if (codec) {
    const z = codec.compress(raw);
    if (z.length + 1 <= raw.length * (1 - MIN_SAVING)) {
      const out = new Uint8Array(z.length + 1);
      out[0] = TAG_ZSTD;
      out.set(z, 1);
      return out;
    }
  }
  const out = new Uint8Array(raw.length + 1);
  out[0] = TAG_RAW;
  out.set(raw, 1);
  return out;
}

/** Decode a stored chunk (format 2) into `into` (pre-zeroed). */
export function decodeChunkInto(stored: Uint8Array, into: Uint8Array, codec: ChunkCodec | undefined) {
  if (stored.length === 0) return;
  const tag = stored[0];
  if (tag === TAG_RAW) into.set(stored.subarray(1));
  else if (tag === TAG_ZSTD) {
    if (!codec) throw new Error("pglite-s3: chunk is zstd-compressed but no codec is configured");
    into.set(codec.decompress(stored.subarray(1)));
  } else throw new Error(`pglite-s3: unknown chunk tag ${tag}`);
}

/**
 * zstd via @bokuweb/zstd-wasm. Its WASM is instantiated once (async); compress/decompress are
 * synchronous afterwards. Level 1 measured ~4x on typical row data at ~260 MB/s compress and
 * ~690 MB/s decompress in V8.
 */
export async function createZstdCodec(level = 1, wasmBytes?: ArrayBuffer | Uint8Array): Promise<ChunkCodec> {
  const mod: any = await import("@bokuweb/zstd-wasm");
  if (wasmBytes) {
    // Workers: the library's web build fetches its .wasm by URL. Answer that one request from
    // the bundled bytes; every other fetch passes through untouched.
    const SENTINEL = "pglite-s3://zstd.wasm";
    const orig = globalThis.fetch;
    globalThis.fetch = ((input: any, init?: any) =>
      (typeof input === "string" ? input : input?.url ?? String(input)) === SENTINEL
        ? Promise.resolve(new Response(wasmBytes as BodyInit))
        : orig(input, init)) as typeof fetch;
    // Its Emscripten glue treats a Worker as a web worker and reads self.location.href, which
    // Cloudflare Workers do not define. Provide a placeholder for the duration of init only.
    const g = globalThis as any;
    const hadLocation = "location" in g && g.location;
    if (!hadLocation) Object.defineProperty(g, "location", { value: { href: "https://pglite-s3.invalid/zstd.js" }, configurable: true, writable: true });
    try {
      await mod.init(SENTINEL);
    } finally {
      globalThis.fetch = orig;
      if (!hadLocation) delete g.location;
    }
  } else await mod.init();
  return {
    name: `zstd-${level}`,
    compress: (raw) => mod.compress(raw, level),
    decompress: (z) => mod.decompress(z),
  };
}
