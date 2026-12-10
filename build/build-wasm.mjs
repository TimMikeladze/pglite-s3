#!/usr/bin/env node
// Build step for running PGlite inside Cloudflare Workers / Durable Objects.
//
// Workers forbid compiling WebAssembly from bytes at runtime, and cap an isolate at 128MB.
// This script generates src/wasm/generated/ with:
//   - pglite.wasm   : PGlite's main module with the imported memory minimum lowered (128MB -> 32MB)
//   - initdb.wasm   : initdb module (unchanged)
//   - pglite.data   : PGlite's packaged filesystem (share/, lib/, bin/)
//   - ext/*.tar.gz  : selected extension bundles
//   - pre/*.wasm    : every WASM blob PGlite would otherwise compile at runtime, precompiled:
//                       Emscripten addFunction thunks, Postgres .so libraries, extension .so files
//   - index.ts      : static imports + lookup tables used by src/wasm/shim.ts
//
// Usage: node build/build-wasm.mjs [--extensions=vector,pg_trgm,...] [--memory-mb=32]
import { readFileSync, writeFileSync, mkdirSync, rmSync, existsSync, copyFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath } from "node:url";

const require = createRequire(import.meta.url);
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const args = Object.fromEntries(process.argv.slice(2).map((a) => a.replace(/^--/, "").split("=")));

export const DEFAULT_EXTENSIONS = [
  "vector", "pg_trgm", "uuid-ossp", "citext", "hstore", "ltree", "fuzzystrmatch",
  "btree_gin", "btree_gist", "unaccent", "tablefunc", "intarray", "cube", "earthdistance",
];
const extensions = (args.extensions ?? process.env.PGLITE_EXTENSIONS ?? DEFAULT_EXTENSIONS.join(","))
  .split(",").map((s) => s.trim()).filter(Boolean);
const memoryMb = Number(args["memory-mb"] ?? 32);

// Resolve package dirs by walking up from node_modules (package exports hide package.json).
const pkgDir = (name) => {
  for (let d = root; ; d = path.dirname(d)) {
    const c = path.join(d, "node_modules", name);
    if (existsSync(path.join(c, "package.json"))) return c;
    if (d === path.dirname(d)) throw new Error(`cannot find ${name}; run npm install`);
  }
};
const pgliteDist = path.join(pkgDir("@electric-sql/pglite"), "dist");
const vectorDist = path.join(pkgDir("@electric-sql/pglite-pgvector"), "dist");
const out = path.join(root, "src/wasm/generated");
rmSync(out, { recursive: true, force: true });
mkdirSync(path.join(out, "pre"), { recursive: true });
mkdirSync(path.join(out, "ext"), { recursive: true });

// ---------- content key (must match src/wasm/shim.ts) ----------
export const contentKey = (u8) => {
  let h = 0x811c9dc5;
  for (let i = 0; i < u8.length; i++) { h ^= u8[i]; h = Math.imul(h, 0x01000193); }
  return (h >>> 0).toString(16).padStart(8, "0") + "_" + u8.length;
};

// ---------- 1. memory-patched main module ----------
function patchMemoryMin(bytes, newMinPages) {
  const b = bytes;
  const enc = (v) => { const o = []; do { let x = v & 127; v >>>= 7; if (v) x |= 128; o.push(x); } while (v); return o; };
  const readU = (buf, p) => { let r = 0, s = 0, x; do { x = buf[p++]; r |= (x & 127) << s; s += 7; } while (x & 128); return [r >>> 0, p]; };
  const parts = [b.subarray(0, 8)];
  let p = 8, patched = null;
  while (p < b.length) {
    const id = b[p];
    const [size, q] = readU(b, p + 1);
    const body = b.subarray(q, q + size);
    if (id === 2 && !patched) {
      const o = []; let r = 0;
      const R = () => { const [v, n] = readU(body, r); r = n; return v; };
      const n = R(); o.push(...enc(n));
      for (let i = 0; i < n; i++) {
        const s0 = r; let l = R(); r += l; l = R(); r += l;
        const kind = body[r++];
        o.push(...body.subarray(s0, r));
        if (kind === 0) { const s1 = r; R(); o.push(...body.subarray(s1, r)); }
        else if (kind === 1) { const s1 = r; r++; const f = body[r++]; R(); if (f & 1) R(); o.push(...body.subarray(s1, r)); }
        else if (kind === 3) { o.push(body[r++], body[r++]); }
        else if (kind === 4) { const s1 = r; r++; R(); o.push(...body.subarray(s1, r)); }
        else if (kind === 2) {
          const f = body[r++]; const min = R(); const max = f & 1 ? R() : undefined;
          patched = { from: min, to: Math.min(min, newMinPages) };
          o.push(f, ...enc(patched.to)); if (max !== undefined) o.push(...enc(max));
        } else throw new Error("unknown import kind " + kind);
      }
      parts.push(Uint8Array.of(2, ...enc(o.length)), Uint8Array.from(o));
    } else parts.push(b.subarray(p, q + size));
    p = q + size;
  }
  if (!patched) throw new Error("memory import not found");
  return { bytes: Buffer.concat(parts), patched };
}
const mainWasm = readFileSync(path.join(pgliteDist, "pglite.wasm"));
const { bytes: patchedMain, patched } = patchMemoryMin(mainWasm, memoryMb * 16);
writeFileSync(path.join(out, "pglite.wasm"), patchedMain);
copyFileSync(path.join(pgliteDist, "initdb.wasm"), path.join(out, "initdb.wasm"));
copyFileSync(path.join(pgliteDist, "pglite.data"), path.join(out, "pglite.data"));
console.log(`pglite.wasm memory min ${patched.from} -> ${patched.to} pages (${patched.to / 16}MB)`);

// ---------- 2. precompiled blobs ----------
const pre = new Map(); // key -> label
const addPre = (bytes, label) => {
  const key = contentKey(bytes);
  if (pre.has(key)) return;
  writeFileSync(path.join(out, "pre", `${key}.wasm`), bytes);
  pre.set(key, label);
};

// Emscripten convertJsFunctionToWasm thunks (byte-for-byte what Emscripten would build).
const codes = { i: 127, p: 127, j: 126, f: 125, d: 124, e: 111 };
const uleb = (a) => [a.length % 128 | 128, a.length >> 7, ...a];
const pack = (t) => uleb(Array.from(t, (c) => codes[c]));
const thunk = (sig) => Uint8Array.of(0, 97, 115, 109, 1, 0, 0, 0, 1,
  ...uleb([1, 96, ...pack(sig.slice(1)), ...pack(sig[0] === "v" ? "" : sig[0])]),
  2, 7, 1, 1, 101, 1, 102, 0, 0, 7, 5, 1, 1, 102, 0, 0);
const sigs = new Set(["v", "i", "p", "vi", "vp", "ii", "ip", "pi", "pp", "vii", "vpp", "iii", "ipi", "ipp", "ppi", "ppp", "viii", "iiii", "pppp", "ippp", "pppi"]);
for (const f of ["pglite.js", "index.js", ...require("node:fs").readdirSync(pgliteDist).filter((f) => f.startsWith("chunk-") && f.endsWith(".js"))]) {
  const src = readFileSync(path.join(pgliteDist, f), "utf8");
  for (const m of src.matchAll(/addFunction\([^;]{0,400}?,\s*"([vipjfde]+)"\)/g)) sigs.add(m[1]);
}
for (const s of sigs) addPre(thunk(s), `thunk:${s}`);

// Postgres shared libraries inside pglite.data (Emscripten file packager metadata lives in pglite.js).
const pgliteJs = readFileSync(path.join(pgliteDist, "pglite.js"), "utf8");
const data = readFileSync(path.join(pgliteDist, "pglite.data"));
let soCount = 0;
for (const m of pgliteJs.matchAll(/filename:"([^"]+\.so)",start:(\d+),end:(\d+)/g)) {
  addPre(new Uint8Array(data.subarray(+m[2], +m[3])), m[1]); soCount++;
}

// Extensions: copy bundle, precompile each .so inside it.
const untar = (buf) => {
  const files = []; let p = 0;
  while (p + 512 <= buf.length) {
    const name = buf.subarray(p, p + 100).toString("utf8").replace(/\0.*$/s, "");
    if (!name) break;
    const prefix = buf.subarray(p + 345, p + 500).toString("utf8").replace(/\0.*$/s, "");
    const size = parseInt(buf.subarray(p + 124, p + 136).toString("utf8").replace(/\0.*$/s, "").trim() || "0", 8);
    files.push({ name: prefix ? `${prefix}/${name}` : name, data: buf.subarray(p + 512, p + 512 + size) });
    p += 512 + Math.ceil(size / 512) * 512;
  }
  return files;
};
const extFile = (name) => {
  if (name === "vector") return path.join(vectorDist, "vector.tar.gz");
  const f = path.join(pgliteDist, `${name}.tar.gz`);
  if (!existsSync(f)) throw new Error(`unknown extension "${name}" (no ${f})`);
  return f;
};
// zstd (chunk compression at rest): bytes for the library's loader + a precompiled module.
const zstdWasm = readFileSync(path.join(pkgDir("@bokuweb/zstd-wasm"), "dist/web/zstd.wasm"));
writeFileSync(path.join(out, "zstd.wasm.bin"), zstdWasm);
addPre(new Uint8Array(zstdWasm), "zstd");

const extNames = [];
for (const name of extensions) {
  // Stored as an uncompressed tar: it is unpacked synchronously during PGlite's preRun.
  // (The Worker upload is gzipped as a whole, so this costs nothing in the size limit.)
  const tar = gunzipSync(readFileSync(extFile(name)));
  writeFileSync(path.join(out, "ext", `${name}.tar.bin`), tar);
  for (const f of untar(tar)) if (f.name.endsWith(".so")) addPre(new Uint8Array(f.data), `ext:${name}:${f.name}`);
  extNames.push(name);
}

// ---------- 3. index.ts ----------
const ident = (s) => s.replace(/[^a-zA-Z0-9]/g, "_");
const lines = [
  "// GENERATED by build/build-wasm.mjs — do not edit.",
  "// @ts-nocheck",
  'import pgliteWasm from "./pglite.wasm";',
  'import initdbWasm from "./initdb.wasm";',
  'import pgliteData from "./pglite.data";',
  'import zstdWasm from "./zstd.wasm.bin";',
  ...[...pre.keys()].map((k, i) => `import p${i} from "./pre/${k}.wasm";`),
  ...extNames.map((n) => `import ext_${ident(n)} from "./ext/${n}.tar.bin";`),
  "",
  "export { pgliteWasm, initdbWasm, pgliteData, zstdWasm };",
  `export const PRECOMPILED: Record<string, WebAssembly.Module> = {`,
  ...[...pre.entries()].map(([k, label], i) => `  "${k}": p${i}, // ${label}`),
  "};",
  `export const EXTENSION_BUNDLES: Record<string, ArrayBuffer> = {`,
  ...extNames.map((n) => `  "${n}": ext_${ident(n)},`),
  "};",
  "",
];
writeFileSync(path.join(out, "index.ts"), lines.join("\n"));
writeFileSync(path.join(out, "manifest.json"), JSON.stringify({ memoryMinMb: patched.to / 16, extensions: extNames, precompiled: pre.size }, null, 2));
console.log(`precompiled ${pre.size} modules (${sigs.size} thunks, ${soCount} core .so, extensions: ${extNames.join(", ")})`);
