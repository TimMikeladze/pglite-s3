import { test, expect } from "bun:test";
import { DOStorageFS, CHUNK_SIZE } from "../src/fs/do-storage-fs";
import { sqliteStorage } from "./helpers";

// Randomized model test: DOStorageFS (tiny cache, frequent flushes, reopen) vs a Map<string, Uint8Array>.
function rng(seed: number) { return () => ((seed = (Math.imul(seed ^ (seed >>> 15), 2246822519) + 0x9e3779b9) >>> 0) / 2 ** 32); }

const zstdCodec = await (await import("../src/fs/codec")).createZstdCodec(1);
for (const seed of Array.from({ length: 40 }, (_, i) => i + 1)) {
  test(`model seed ${seed}`, () => {
    const r = rng(seed);
    const storage = sqliteStorage();
    const codec = seed % 2 === 0 ? zstdCodec : undefined;
    let fs = new DOStorageFS(storage, { cacheBytes: 3 * CHUNK_SIZE, maxDirtyBytes: 2 * CHUNK_SIZE, codec });
    const model = new Map<string, Uint8Array>();
    fs.mkdir("/d");
    const names = ["/d/a", "/d/b", "/d/c", "/d/e"];
    const heap = new Uint8Array(4 * CHUNK_SIZE + 10);
    for (let step = 0; step < 1500; step++) {
      const name = names[Math.floor(r() * names.length)];
      const op = r();
      if (!model.has(name) || op < 0.05) {
        fs.writeFile(name, "");
        model.set(name, new Uint8Array(0));
      } else if (op < 0.6) {
        const pos = Math.floor(r() * 3 * CHUNK_SIZE);
        const len = 1 + Math.floor(r() * (r() < 0.5 ? 9000 : 2 * CHUNK_SIZE));
        for (let i = 0; i < len; i++) heap[i + 7] = Math.floor(r() * 256);
        const fd = fs.open(name);
        fs.write(fd, heap.buffer as any, 7, len, pos);
        fs.close(fd);
        const cur = model.get(name)!;
        const next = new Uint8Array(Math.max(cur.length, pos + len));
        next.set(cur); next.set(heap.subarray(7, 7 + len), pos);
        model.set(name, next);
      } else if (op < 0.68) {
        const len = Math.floor(r() * 3 * CHUNK_SIZE);
        fs.truncate(name, len);
        const cur = model.get(name)!;
        const next = new Uint8Array(len); next.set(cur.subarray(0, Math.min(len, cur.length)));
        model.set(name, next);
      } else if (op < 0.72) {
        const to = names[Math.floor(r() * names.length)];
        fs.rename(name, to);
        model.set(to, model.get(name)!);
        if (to !== name) model.delete(name);
      } else if (op < 0.75) {
        fs.unlink(name); model.delete(name);
      } else if (op < 0.8) {
        fs.flush();
        fs = new DOStorageFS(storage, { cacheBytes: 3 * CHUNK_SIZE, maxDirtyBytes: 2 * CHUNK_SIZE, codec });
      }
      // verify a random file fully
      const check = names[Math.floor(r() * names.length)];
      const want = model.get(check);
      if (!want) { expect(() => fs.lstat(check)).toThrow(); continue; }
      expect(fs.lstat(check).size).toBe(want.length);
      const out = new Uint8Array(want.length + 5);
      const fd = fs.open(check);
      const n = fs.read(fd, out, 5, want.length, 0);
      fs.close(fd);
      expect(n).toBe(want.length);
      const got = out.subarray(5);
      let bad = -1; for (let i = 0; i < want.length; i++) if (got[i] !== want[i]) { bad = i; break; }
      if (bad >= 0) throw new Error(`seed ${seed} step ${step}: ${check} differs at byte ${bad} (size ${want.length})`);
    }
  });
}

test("open fd survives rename; writes to an unlinked open file leave no orphan chunks", () => {
  const storage = sqliteStorage();
  const fs = new DOStorageFS(storage, { cacheBytes: 4 * CHUNK_SIZE, maxDirtyBytes: 2 * CHUNK_SIZE });
  fs.writeFile("/a", "");
  const fd = fs.open("/a");
  const buf = new Uint8Array(3 * CHUNK_SIZE).fill(7);
  fs.write(fd, buf.buffer as any, 0, buf.length, 0);
  fs.rename("/a", "/b");
  fs.write(fd, buf.buffer as any, 0, 10, buf.length); // still the same file
  fs.close(fd);
  expect(fs.lstat("/b").size).toBe(buf.length + 10);
  const fd2 = fs.open("/b");
  fs.unlink("/b");
  fs.write(fd2, buf.buffer as any, 0, buf.length, 0); // writes to a deleted file are discarded
  fs.flush();
  const orphans = storage.sql.exec<{ c: number }>(`SELECT COUNT(*) c FROM fs_chunk WHERE fid NOT IN (SELECT fid FROM fs_node)`).toArray()[0].c;
  expect(Number(orphans)).toBe(0);
});

test("truncate with a tiny cache (re-key path flushes mid-copy) keeps data", () => {
  const storage = sqliteStorage();
  const fs = new DOStorageFS(storage, { cacheBytes: 2 * CHUNK_SIZE, maxDirtyBytes: CHUNK_SIZE });
  fs.writeFile("/f", "");
  const fd = fs.open("/f");
  const data = new Uint8Array(10 * CHUNK_SIZE);
  for (let i = 0; i < data.length; i++) data[i] = (i * 31) & 255;
  fs.write(fd, data.buffer as any, 0, data.length, 0);
  fs.truncate("/f", 3 * CHUNK_SIZE + 123); // keep 4 of 10 chunks -> re-key path
  const out = new Uint8Array(3 * CHUNK_SIZE + 123);
  fs.read(fd, out, 0, out.length, 0);
  expect(Buffer.compare(Buffer.from(out), Buffer.from(data.subarray(0, out.length)))).toBe(0);
  const reopened = new DOStorageFS(storage);
  const fd2 = reopened.open("/f");
  const out2 = new Uint8Array(out.length);
  reopened.read(fd2, out2, 0, out2.length, 0);
  expect(Buffer.compare(Buffer.from(out2), Buffer.from(out))).toBe(0);
  const stray = storage.sql.exec<{ c: number }>(`SELECT COUNT(*) c FROM fs_chunk WHERE fid NOT IN (SELECT fid FROM fs_node)`).toArray()[0].c;
  expect(Number(stray)).toBe(0);
});
