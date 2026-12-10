import type { QueryResult, RowMode, Statement, TenantStatus, RpcError, History } from "../types";
export type { QueryResult, RowMode, Statement, TenantStatus, RpcError, ForkResult, History } from "../types";
export interface ClientOptions {
    /** Base URL of the deployed Worker, e.g. https://pglite.example.workers.dev */
    url: string;
    /** PGLITE_TOKEN, or a tenant token from tenantToken() (limited to one tenant's queries). */
    token: string;
    fetch?: typeof fetch;
    /** Per-request timeout. Default 60s; 0 disables. */
    timeoutMs?: number;
}
/**
 * Derive a token that can only query one tenant (query, exec, transaction, status, history).
 * Run this on your server with PGLITE_TOKEN; hand the result to code you trust less.
 */
export declare function tenantToken(adminToken: string, tenant: string): Promise<string>;
export declare class PgliteS3Error extends Error {
    code?: string;
    detail?: string;
    hint?: string;
    position?: string;
    fenced?: boolean;
    conflict?: boolean;
    invalid?: boolean;
    /** Cold data was fetched while running the request; sending it again will succeed. */
    retryable?: boolean;
    status: number;
    constructor(status: number, e: RpcError);
}
/** HTTP client for one tenant database. Safe to use from Vercel, Node, Bun, browsers, Workers. */
export declare class TenantClient {
    private o;
    readonly tenant: string;
    constructor(o: ClientOptions, tenant: string);
    private call;
    private callOnce;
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
        detach?: boolean;
    }): Promise<Record<string, unknown>>;
    /**
     * Drop cold data from the tenant's local storage now (it stays in object storage and is
     * fetched back on first read). Commits pending changes first. Mostly for testing; the server
     * evicts on its own past PGLITE_LOCAL_MAX_MB.
     */
    evict(opts?: {
        bytes?: number;
    }): Promise<{
        freed: number;
        chunks: number;
    }>;
    collectGarbage(opts?: {
        minAgeMs?: number;
    }): Promise<{
        deleted: number;
    }>;
    /**
     * Fork this tenant into `to`. Data is shared by reference, so it is fast regardless of size;
     * the fork loads its data on first query. `at` picks a version from history().
     */
    fork(to: string, opts?: {
        at?: number;
    }): Promise<TenantClient & {
        version: number;
    }>;
    /**
     * Stop sharing data with the database this one was forked from by writing a full snapshot of
     * its own. Afterwards the parent can garbage-collect or be destroyed independently.
     */
    detach(): Promise<Record<string, unknown>>;
    /** Versions that can be forked from, and forks that currently share this tenant's data. */
    history(): Promise<History>;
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
