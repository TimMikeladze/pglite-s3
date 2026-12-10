import { Database } from "bun:sqlite";
import type { SyncStorage } from "../src/fs/storage";

/** bun:sqlite with the same synchronous surface as Durable Object storage. */
export function sqliteStorage(path = ":memory:"): SyncStorage & { db: Database } {
  const db = new Database(path);
  db.exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;");
  let depth = 0;
  return {
    db,
    sql: {
      exec(q: string, ...b: unknown[]) {
        const stmt = db.query(q);
        const rows = /^\s*(SELECT|WITH|PRAGMA)/i.test(q) ? (stmt.all(...(b as any[])) as any[]) : (stmt.run(...(b as any[])), []);
        return { toArray: () => rows };
      },
    },
    transactionSync<T>(fn: () => T): T {
      if (depth > 0) { depth++; try { return fn(); } finally { depth--; } }
      depth++;
      db.exec("BEGIN");
      try { const r = fn(); db.exec("COMMIT"); return r; }
      catch (e) { db.exec("ROLLBACK"); throw e; }
      finally { depth--; }
    },
  };
}

export { DEFAULT_POSTGRESQL_CONF as PG_CONF } from "../src/config";
