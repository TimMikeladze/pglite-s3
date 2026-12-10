// Build step: precompile every WASM blob PGlite would otherwise compile at runtime.
// 1) Emscripten addFunction thunks (one tiny module per signature)
// 2) Postgres shared libraries (*.so side modules) packed inside pglite.data
// 3) (later) extension tarballs
import { readFileSync, writeFileSync, mkdirSync, rmSync } from "node:fs";
const dist = new URL("../node_modules/@electric-sql/pglite/dist/", import.meta.url);
const out = "src/precompiled"; rmSync(out, { recursive: true, force: true }); mkdirSync(out, { recursive: true });

export const fnv = (u8) => { let h = 0x811c9dc5; for (let i = 0; i < u8.length; i++) { h ^= u8[i]; h = Math.imul(h, 0x01000193); } return (h >>> 0).toString(16).padStart(8, "0") + "_" + u8.length; };
const codes = { i: 127, p: 127, j: 126, f: 125, d: 124, e: 111 };
const uleb = (a) => [a.length % 128 | 128, a.length >> 7, ...a];
const pack = (t) => uleb(Array.from(t, (c) => codes[c]));
const thunk = (sig) => Uint8Array.of(0,97,115,109,1,0,0,0,1,...uleb([1,96,...pack(sig.slice(1)),...pack(sig[0]==="v"?"":sig[0])]),2,7,1,1,101,1,102,0,0,7,5,1,1,102,0,0);

const entries = []; // [key, file, label]
const add = (bytes, label) => { const key = fnv(bytes); const file = `${key}.wasm`; writeFileSync(`${out}/${file}`, bytes); entries.push([key, file, label]); };

for (const s of ["pi","ipi","ppi","ppp","v","vi","vii","viii","i","ii","iii","iiii","pp","vp","vpp","ip","ipp"]) add(thunk(s), `thunk:${s}`);

const js = readFileSync(new URL("pglite.js", dist), "utf8");
const data = readFileSync(new URL("pglite.data", dist));
for (const m of js.matchAll(/filename:"([^"]+\.so)",start:(\d+),end:(\d+)/g)) add(new Uint8Array(data.subarray(+m[2], +m[3])), m[1]);

writeFileSync(`${out}/index.ts`,
  entries.map(([k, f], i) => `// @ts-ignore\nimport m${i} from "./${f}";`).join("\n") +
  `\nexport const PRECOMPILED: Record<string, WebAssembly.Module> = {\n${entries.map(([k,,l], i) => `  "${k}": m${i}, // ${l}`).join("\n")}\n};\n`);
console.log(`precompiled ${entries.length} modules`);
