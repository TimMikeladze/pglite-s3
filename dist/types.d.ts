export type RowMode = "object" | "array";
export interface Field {
    name: string;
    dataTypeID: number;
}
export interface QueryResult<T = any> {
    rows: T[];
    fields: Field[];
    affectedRows: number;
}
export interface Statement {
    sql: string;
    params?: unknown[];
}
export interface RpcError {
    message: string;
    code?: string;
    detail?: string;
    hint?: string;
    position?: string;
    fenced?: boolean;
    /** The request conflicts with existing state (fork target exists, live forks, ...). */
    conflict?: boolean;
    /** The request is invalid (e.g. a fork version that is not in history). */
    invalid?: boolean;
    /** Data was fetched from object storage while running it; the request is safe to retry now. */
    retryable?: boolean;
}
export type RpcResult<T> = {
    ok: true;
    result: T;
} | {
    ok: false;
    error: RpcError;
};
export interface TenantStatus {
    tenant: string;
    booted: boolean;
    wasmHeapBytes: number | null;
    bootMs: number;
    databaseBytes: number | null;
    storedBytes: number;
    fs: {
        flushes: number;
        chunkReads: number;
        chunkWrites: number;
        cacheHits: number;
    };
    fenced: string | null;
    replication: Record<string, unknown> | null;
    /** Local vs object-storage placement of data (null when replication is not configured). */
    tiering: {
        localMaxBytes: number;
        remoteChunks: number;
        fetch: {
            faults: number;
            requests: number;
            chunks: number;
            bytes: number;
            ms: number;
        };
        evictions: number;
        evictedBytes: number;
    } | null;
}
export interface ForkResult {
    tenant: string;
    from: string;
    version: number;
}
export interface History {
    versions: {
        hi: number;
        kind: "base" | "delta";
        at: string | null;
    }[];
    forks: string[];
}
