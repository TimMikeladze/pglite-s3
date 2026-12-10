import { DurableObject } from "cloudflare:workers";
import { installWasmShim } from "./wasm-shim";
installWasmShim();
import { PGlite } from "@electric-sql/pglite";
// @ts-ignore
import pgliteWasm from "./pglite.wasm";
// @ts-ignore
import initdbWasm from "./initdb.wasm";
// @ts-ignore
import pgliteData from "./pglite.data";

export class PgDO extends DurableObject {
  pg?: PGlite;
  cfg?: any;
  log: string[] = [];
  async get() {
    if (!this.pg) {
      const t = Date.now();
      this.pg = await PGlite.create({
        pgliteWasmModule: pgliteWasm,
        initdbWasmModule: initdbWasm,
        fsBundle: new Blob([pgliteData]),
        initialMemory: 32 * 1024 * 1024,
        postgresqlconf: ["shared_buffers=8MB", "work_mem=2MB", "maintenance_work_mem=8MB", "wal_buffers=1MB"],
        ...(this.cfg ?? {}),
        onStderr: (s) => { this.log.push(s); return true; },
      });
      this.log.push(`boot ${Date.now() - t}ms`);
    }
    return this.pg;
  }
  async fetch(req: Request) {
    try {
      const u = new URL(req.url); if (u.searchParams.get("cfg") && !this.pg) this.cfg = JSON.parse(u.searchParams.get("cfg")!);
      const pg = await this.get();
      const q = new URL(req.url).searchParams.get("q") ?? "select version()";
      const r = await pg.exec(q);
      const mod: any = (pg as any).mod; return Response.json({ r: r.map((x) => x.rows).slice(-1), wasmHeapMB: mod?.HEAPU8?.byteLength/1048576, log: this.log.slice(-3) });
    } catch (e: any) {
      return Response.json({ error: String(e?.stack ?? e), log: this.log.slice(-40) }, { status: 500 });
    }
  }
}
export default {
  fetch(req: Request, env: any) {
    const id = env.DB.idFromName(new URL(req.url).searchParams.get("t") ?? "tenant1");
    return env.DB.get(id).fetch(req);
  },
};
