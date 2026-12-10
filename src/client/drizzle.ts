import { drizzle, type PgRemoteDatabase } from "drizzle-orm/pg-proxy";
import { migrate as proxyMigrate } from "drizzle-orm/pg-proxy/migrator";
import type { DrizzleConfig } from "drizzle-orm";
import type { MigrationConfig } from "drizzle-orm/migrator";
import type { TenantClient } from "./index";

/**
 * Drizzle database for one tenant:
 *
 *   const client = createClient({ url, token });
 *   const db = drizzleTenant(client.tenant("acme"), { schema });
 *   await db.select().from(users);
 *
 * Note: drizzle's pg-proxy driver has no interactive transactions. Use
 * `tenant.transaction([...])` for atomic batches.
 */
export function drizzleTenant<TSchema extends Record<string, unknown> = Record<string, never>>(
  tenant: TenantClient,
  config?: DrizzleConfig<TSchema>,
): PgRemoteDatabase<TSchema> {
  return drizzle<TSchema>(async (sql, params, method) => {
    const r = await tenant.query(sql, params, { rowMode: method === "all" ? "array" : "object" });
    return { rows: r.rows };
  }, config);
}

/** Apply drizzle-kit migrations to one tenant, atomically. */
export async function migrateTenant(db: PgRemoteDatabase<any>, tenant: TenantClient, config: MigrationConfig) {
  await proxyMigrate(db, async (queries) => {
    await tenant.transaction(queries.map((sql) => ({ sql })));
  }, config);
}
