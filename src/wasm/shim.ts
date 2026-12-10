// Cloudflare Workers forbid compiling WebAssembly from bytes at runtime ("Wasm code generation
// disallowed by embedder"). PGlite compiles at runtime in three places:
//   1. Emscripten addFunction thunks (tiny modules built per function signature)
//   2. Postgres shared libraries (.so side modules) loaded via dlopen
//   3. Extension .so files preloaded from extension bundles
// build/build-wasm.mjs precompiles all of them; this shim returns the precompiled module by
// content key whenever PGlite asks to compile bytes. It also serves extension bundles from a
// private `pglite-ext://` URL scheme because Workers cannot fetch file:// URLs.

export type PrecompiledTable = Record<string, WebAssembly.Module>;

export const contentKey = (u8: Uint8Array): string => {
  let h = 0x811c9dc5;
  for (let i = 0; i < u8.length; i++) {
    h ^= u8[i];
    h = Math.imul(h, 0x01000193);
  }
  return (h >>> 0).toString(16).padStart(8, "0") + "_" + u8.length;
};

const toU8 = (b: any): Uint8Array =>
  b instanceof Uint8Array
    ? b
    : ArrayBuffer.isView(b)
      ? new Uint8Array(b.buffer, b.byteOffset, b.byteLength)
      : new Uint8Array(b);

export const EXT_SCHEME = "pglite-ext:";

let installed = false;

export function installWasmShim(precompiled: PrecompiledTable, extensionBundles: Record<string, ArrayBuffer> = {}) {
  if (installed) return;
  installed = true;
  const W = WebAssembly as any;
  const OrigModule = W.Module;
  const origInstantiate = W.instantiate.bind(W);

  const lookup = (b: any): WebAssembly.Module => {
    if (b instanceof OrigModule) return b;
    const key = contentKey(toU8(b));
    const m = precompiled[key];
    if (!m) {
      throw new Error(
        `pglite-s3: WASM ${key} was not precompiled. Re-run build/build-wasm.mjs ` +
          `(is the extension listed in --extensions?)`,
      );
    }
    return m;
  };

  const ShimModule = function (bytes: any) {
    return lookup(bytes);
  } as any;
  ShimModule.prototype = OrigModule.prototype;
  for (const k of ["exports", "imports", "customSections"]) ShimModule[k] = OrigModule[k];
  W.Module = ShimModule;
  W.compile = async (b: any) => lookup(b);
  W.instantiate = async (b: any, imports?: any) => {
    if (b instanceof OrigModule) return origInstantiate(b, imports);
    const module = lookup(b);
    return { module, instance: await origInstantiate(module, imports) };
  };
  if (W.compileStreaming) W.compileStreaming = async (r: any) => lookup(await (await r).arrayBuffer());
  if (W.instantiateStreaming)
    W.instantiateStreaming = async (r: any, imports?: any) => W.instantiate(await (await r).arrayBuffer(), imports);

  const origFetch = globalThis.fetch.bind(globalThis);
  globalThis.fetch = (async (input: any, init?: any) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input?.url;
    if (typeof url === "string" && url.startsWith(EXT_SCHEME)) {
      const name = url.slice(EXT_SCHEME.length).replace(/^\/+/, "");
      const bundle = extensionBundles[name];
      if (!bundle) return new Response(`extension ${name} not bundled`, { status: 404 });
      return new Response(bundle, { headers: { "content-type": "application/gzip" } });
    }
    return origFetch(input, init);
  }) as typeof fetch;
}
