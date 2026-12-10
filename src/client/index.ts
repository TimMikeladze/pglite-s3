import type { QueryResult, RowMode, Statement, TenantStatus, RpcError } from "../types";
export type { QueryResult, RowMode, Statement, TenantStatus, RpcError } from "../types";

export interface ClientOptions {
  /** Base URL of the deployed Worker, e.g. https://pglite.example.workers.dev */
  url: string;
  /** PGLITE_TOKEN shared secret. */
  token: string;
  fetch?: typeof fetch;
}

export class PgliteS3Error extends Error {
  code?: string;
  detail?: string;
  hint?: string;
  position?: string;
  fenced?: boolean;
  status: number;
  constructor(status: number, e: RpcError) {
    super(e.message);
    this.name = "PgliteS3Error";
    Object.assign(this, e);
    this.status = status;
  }
}

/** HTTP client for one tenant database. Safe to use from Vercel, Node, Bun, browsers, Workers. */
export class TenantClient {
  constructor(private o: ClientOptions, readonly tenant: string) {}

  private async call<T>(method: "GET" | "POST", action: string, body?: unknown): Promise<T> {
    const f = this.o.fetch ?? fetch;
    const res = await f(`${this.o.url.replace(/\/+$/, "")}/v1/tenants/${encodeURIComponent(this.tenant)}/${action}`, {
      method,
      headers: { authorization: `Bearer ${this.o.token}`, ...(body ? { "content-type": "application/json" } : {}) },
      body: body ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    let data: any;
    try {
      data = JSON.parse(text);
    } catch {
      throw new PgliteS3Error(res.status, { message: `non-JSON response (${res.status}): ${text.slice(0, 200)}` });
    }
    if (!res.ok) throw new PgliteS3Error(res.status, data?.error ?? { message: `HTTP ${res.status}` });
    return data as T;
  }

  query<T = Record<string, unknown>>(sql: string, params: unknown[] = [], opts: { rowMode?: RowMode } = {}) {
    return this.call<QueryResult<T>>("POST", "query", { sql, params, rowMode: opts.rowMode });
  }

  /** Run several statements (no params) in one round trip. */
  exec(sql: string) {
    return this.call<QueryResult[]>("POST", "exec", { sql });
  }

  /** Run statements atomically in one round trip. */
  transaction(statements: Statement[], opts: { rowMode?: RowMode } = {}) {
    return this.call<QueryResult[]>("POST", "transaction", { statements, rowMode: opts.rowMode });
  }

  status() {
    return this.call<TenantStatus>("GET", "status");
  }

  /** Force an immediate replication to object storage (optionally a full base snapshot). */
  replicate(opts: { base?: boolean } = {}) {
    return this.call<Record<string, unknown>>("POST", "replicate", opts);
  }

  collectGarbage(opts: { minAgeMs?: number } = {}) {
    return this.call<{ deleted: number }>("POST", "gc", opts);
  }

  /** Permanently delete this tenant (local storage + bucket objects). */
  destroy() {
    return this.call<{ destroyed: string; objectsDeleted: number }>("POST", "destroy", { confirm: this.tenant });
  }

  resetFromRemote() {
    return this.call<Record<string, unknown>>("POST", "reset-from-remote", {});
  }
}

export function createClient(o: ClientOptions) {
  return {
    tenant: (id: string) => new TenantClient(o, id),
  };
}
