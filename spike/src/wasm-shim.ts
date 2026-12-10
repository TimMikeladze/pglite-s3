// Workers forbid compiling WASM from bytes at runtime. PGlite does it for Emscripten thunks and for
// Postgres shared libraries (.so). We precompile both at build time and return them by content hash.
import { PRECOMPILED } from "./precompiled";
const fnv = (u8: Uint8Array) => { let h = 0x811c9dc5; for (let i = 0; i < u8.length; i++) { h ^= u8[i]; h = Math.imul(h, 0x01000193); } return (h >>> 0).toString(16).padStart(8, "0") + "_" + u8.length; };
const toU8 = (b: any) => b instanceof Uint8Array ? b : ArrayBuffer.isView(b) ? new Uint8Array(b.buffer, b.byteOffset, b.byteLength) : new Uint8Array(b);
const lookup = (b: any) => { if (b instanceof WebAssembly.Module) return b; const k = fnv(toU8(b)); const m = PRECOMPILED[k]; if (!m) throw new Error(`pglite-s3: no precompiled WASM for ${k}; add it to build-wasm.mjs`); return m; };

let installed = false;
export function installWasmShim() {
  if (installed) return; installed = true;
  const W = WebAssembly as any, Orig = W.Module, origInst = W.instantiate.bind(W), origCompile = W.compile?.bind(W);
  const Shim = function (bytes: any) { return lookup(bytes); } as any;
  Shim.prototype = Orig.prototype;
  for (const k of ["exports", "imports", "customSections"]) Shim[k] = Orig[k];
  W.Module = Shim;
  W.compile = async (b: any) => lookup(b);
  W.instantiate = async (b: any, imports?: any) => {
    if (b instanceof Orig) return origInst(b, imports);           // Module -> Instance
    const module = lookup(b); return { module, instance: await origInst(module, imports) };
  };
}
