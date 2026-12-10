// Lower the declared minimum of the imported linear memory in an Emscripten MAIN_MODULE.
// The binary declares initial=2048 pages (128MB) which alone exceeds a Durable Object's 128MB isolate cap.
import { readFileSync, writeFileSync } from "node:fs";
const [, , src, dst, pagesStr] = process.argv; const newMin = +pagesStr;
const b = readFileSync(src);
const rd = (p) => { let r = 0, s = 0, x; do { x = b[p++]; r |= (x & 127) << s; s += 7; } while (x & 128); return [r >>> 0, p]; };
const enc = (v) => { const o = []; do { let x = v & 127; v >>>= 7; if (v) x |= 128; o.push(x); } while (v); return o; };
let p = 8, out = [b.subarray(0, 8)], done = false;
while (p < b.length) {
  const id = b[p]; let [size, q] = rd(p + 1); const body = b.subarray(q, q + size);
  if (id === 2 && !done) { // import section
    const o = []; let r = 0; const R = () => { let v = 0, s = 0, x; do { x = body[r++]; v |= (x & 127) << s; s += 7; } while (x & 128); return v >>> 0; };
    const n = R(); o.push(...enc(n));
    for (let i = 0; i < n; i++) {
      const s0 = r; let l = R(); r += l; l = R(); r += l; const kind = body[r++];
      o.push(...body.subarray(s0, r));
      if (kind === 0) { const s1 = r; R(); o.push(...body.subarray(s1, r)); }
      else if (kind === 1) { const s1 = r; r++; const f = body[r++]; R(); if (f & 1) R(); o.push(...body.subarray(s1, r)); }
      else if (kind === 3) { o.push(body[r++], body[r++]); }
      else if (kind === 4) { o.push(body[r++], ...(()=>{const s1=r; R(); return body.subarray(s1,r);})()); }
      else if (kind === 2) { const f = body[r++]; const min = R(); const max = f & 1 ? R() : undefined;
        console.log(`memory import: flags=${f} min=${min} max=${max} -> min=${newMin}`);
        o.push(f, ...enc(newMin)); if (max !== undefined) o.push(...enc(max)); done = true; }
      else throw new Error("unknown import kind " + kind);
    }
    out.push(Uint8Array.of(2, ...enc(o.length)), Uint8Array.from(o));
  } else out.push(b.subarray(p, q + size));
  p = q + size;
}
writeFileSync(dst, Buffer.concat(out)); console.log("wrote", dst, done ? "" : "(no memory import found!)");
