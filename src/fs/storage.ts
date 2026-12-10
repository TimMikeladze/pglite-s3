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
}

/** Durable Object storage → SyncStorage. */
export function fromDurableObjectStorage(storage: {
  sql: { exec(q: string, ...b: any[]): { toArray(): any[] } };
  transactionSync<T>(fn: () => T): T;
}): SyncStorage {
  return {
    sql: { exec: (q, ...b) => storage.sql.exec(q, ...b) as any },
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
