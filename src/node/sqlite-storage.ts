import { Database } from "bun:sqlite";
import type { SyncStorage } from "../fs/storage";

/** bun:sqlite with the same synchronous surface as Durable Object storage. ":memory:" for ephemeral. */
export function bunSqliteStorage(path = ":memory:"): SyncStorage & { db: Database; dropAll(): void } {
  const db = new Database(path, { create: true });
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
    } as SyncStorage["sql"],
    transactionSync<T>(fn: () => T): T {
      if (depth > 0) {
        depth++;
        try {
          return fn();
        } finally {
          depth--;
        }
      }
      depth++;
      db.exec("BEGIN");
      try {
        const r = fn();
        db.exec("COMMIT");
        return r;
      } catch (e) {
        db.exec("ROLLBACK");
        throw e;
      } finally {
        depth--;
      }
    },
    dropAll() {
      for (const r of db.query(`SELECT name FROM sqlite_master WHERE type='table'`).all() as { name: string }[]) {
        db.exec(`DROP TABLE IF EXISTS "${r.name}"`);
      }
    },
  };
}
