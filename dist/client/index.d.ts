import type { QueryResult, RowMode, Statement, TenantStatus, RpcError } from "../types";
export type { QueryResult, RowMode, Statement, TenantStatus, RpcError } from "../types";
export interface ClientOptions {
    /** Base URL of the deployed Worker, e.g. https://pglite.example.workers.dev */
    url: string;
    /** PGLITE_TOKEN shared secret. */
    token: string;
    fetch?: typeof fetch;
}
export declare class PgliteS3Error extends Error {
    code?: string;
    detail?: string;
    hint?: string;
    position?: string;
    fenced?: boolean;
    status: number;
    constructor(status: number, e: RpcError);
}
/** HTTP client for one tenant database. Safe to use from Vercel, Node, Bun, browsers, Workers. */
export declare class TenantClient {
    private o;
    readonly tenant: string;
    constructor(o: ClientOptions, tenant: string);
    private call;
    query<T = Record<string, unknown>>(sql: string, params?: unknown[], opts?: {
        rowMode?: RowMode;
    }): Promise<QueryResult<T>>;
    /** Run several statements (no params) in one round trip. */
    exec(sql: string): Promise<QueryResult<any>[]>;
    /** Run statements atomically in one round trip. */
    transaction(statements: Statement[], opts?: {
        rowMode?: RowMode;
    }): Promise<QueryResult<any>[]>;
    status(): Promise<TenantStatus>;
    /** Force an immediate replication to object storage (optionally a full base snapshot). */
    replicate(opts?: {
        base?: boolean;
    }): Promise<Record<string, unknown>>;
    collectGarbage(opts?: {
        minAgeMs?: number;
    }): Promise<{
        deleted: number;
    }>;
    /** Permanently delete this tenant (local storage + bucket objects). */
    destroy(): Promise<{
        destroyed: string;
        objectsDeleted: number;
    }>;
    resetFromRemote(): Promise<Record<string, unknown>>;
}
export declare function createClient(o: ClientOptions): {
    tenant: (id: string) => TenantClient;
};
