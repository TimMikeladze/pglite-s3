import type { Extension } from "@electric-sql/pglite";

/** Minimal synchronous ustar reader (PGlite extension bundles are plain ustar). */
export function untar(buf: Uint8Array): { name: string; data: Uint8Array; dir: boolean }[] {
  const dec = new TextDecoder();
  const str = (a: number, b: number) => dec.decode(buf.subarray(a, b)).replace(/\0.*$/s, "");
  const out: { name: string; data: Uint8Array; dir: boolean }[] = [];
  let p = 0;
  while (p + 512 <= buf.length) {
    const name = str(p, p + 100);
    if (!name) break;
    const prefix = str(p + 345, p + 500);
    const size = parseInt(str(p + 124, p + 136).trim() || "0", 8);
    const type = String.fromCharCode(buf[p + 156]);
    const full = prefix ? `${prefix}/${name}` : name;
    out.push({ name: full, data: buf.subarray(p + 512, p + 512 + size), dir: type === "5" || full.endsWith("/") });
    p += 512 + Math.ceil(size / 512) * 512;
  }
  return out;
}

/**
 * PGlite extensions whose files are unpacked into PGlite's filesystem during preRun.
 * Their .so files are dlopen'ed synchronously at CREATE EXTENSION time, which the WASM shim
 * serves from precompiled modules — no runtime compilation, no fetch.
 */
export function bundledExtensions(names: string[], bundles: Record<string, ArrayBuffer>): Record<string, Extension> {
  const out: Record<string, Extension> = {};
  for (const name of names) {
    const bundle = bundles[name];
    if (!bundle) throw new Error(`pglite-s3: extension "${name}" is not bundled (rebuild with --extensions=...)`);
    out[name.replace(/-/g, "_")] = {
      name,
      setup: async (_pg: unknown, emscriptenOpts: any) => ({
        emscriptenOpts: {
          ...emscriptenOpts,
          preRun: [
            ...(emscriptenOpts.preRun ?? []),
            (mod: any) => {
              const root = mod.WASM_PREFIX ?? "/pglite";
              for (const f of untar(new Uint8Array(bundle))) {
                const target = `${root}/${f.name}`.replace(/\/+$/, "");
                if (f.dir) {
                  mod.FS.mkdirTree(target);
                  continue;
                }
                mod.FS.mkdirTree(target.slice(0, target.lastIndexOf("/")));
                mod.FS.writeFile(target, f.data);
              }
            },
          ],
        },
      }),
    } as Extension;
  }
  return out;
}
