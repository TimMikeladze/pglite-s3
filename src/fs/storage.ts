/**
 * The minimal synchronous SQL surface we need. Matches Cloudflare Durable Object
 * `ctx.storage.sql` + `ctx.storage.transactionSync`, and is easy to back with bun:sqlite
 * or better-sqlite3 for tests and non-Cloudflare hosts.
 */
export interface SqlCursor<T = Record<string, unknown>> {
  toArray(): T[];
}

export interface SyncSqlStorage {
  exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]): SqlCursor<T>;
}

export interface SyncStorage {
  sql: SyncSqlStorage;
  transactionSync<T>(fn: () => T): T;
  /** Billed SQLite rows so far, where the backend reports them (Durable Objects). */
  billing?: { rowsRead: number; rowsWritten: number };
}

type DOCursor = { toArray(): any[]; rowsRead?: number; rowsWritten?: number };

/** Durable Object storage → SyncStorage. Counts billed rows from the cursors. */
export function fromDurableObjectStorage(storage: {
  sql: { exec(q: string, ...b: any[]): DOCursor };
  transactionSync<T>(fn: () => T): T;
}): SyncStorage {
  const billing = { rowsRead: 0, rowsWritten: 0 };
  return {
    billing,
    sql: {
      exec: (q, ...b) => {
        const c = storage.sql.exec(q, ...b);
        // Writes without RETURNING are complete once exec returns; reads finish in toArray().
        let r = c.rowsRead ?? 0;
        let w = c.rowsWritten ?? 0;
        billing.rowsRead += r;
        billing.rowsWritten += w;
        return {
          toArray: () => {
            const rows = c.toArray();
            billing.rowsRead += (c.rowsRead ?? 0) - r;
            billing.rowsWritten += (c.rowsWritten ?? 0) - w;
            r = c.rowsRead ?? 0;
            w = c.rowsWritten ?? 0;
            return rows;
          },
        } as any;
      },
    },
    transactionSync: (fn) => storage.transactionSync(fn),
  };
}

/** Normalize SQLite BLOB values (ArrayBuffer on Cloudflare, Uint8Array on bun/node). */
export const blob = (v: unknown): Uint8Array =>
  v instanceof Uint8Array
    ? v
    : v instanceof ArrayBuffer
      ? new Uint8Array(v)
      : ArrayBuffer.isView(v)
        ? new Uint8Array((v as ArrayBufferView).buffer, (v as ArrayBufferView).byteOffset, (v as ArrayBufferView).byteLength)
        : new Uint8Array(0);
