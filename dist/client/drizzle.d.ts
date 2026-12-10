import { type PgRemoteDatabase } from "drizzle-orm/pg-proxy";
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
export declare function drizzleTenant<TSchema extends Record<string, unknown> = Record<string, never>>(tenant: TenantClient, config?: DrizzleConfig<TSchema>): PgRemoteDatabase<TSchema>;
/** Apply drizzle-kit migrations to one tenant, atomically. */
export declare function migrateTenant(db: PgRemoteDatabase<any>, tenant: TenantClient, config: MigrationConfig): Promise<void>;
