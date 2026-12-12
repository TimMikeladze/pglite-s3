import type { QueryResult, RowMode, Statement, TenantStatus, RpcError, ForkResult, History } from "../types";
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
export async function tenantToken(adminToken: string, tenant: string): Promise<string> {
  const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(adminToken), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const sig = new Uint8Array(await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(`tenant:${tenant}`)));
  let bin = "";
  for (const b of sig) bin += String.fromCharCode(b);
  return "t1." + btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

export class PgliteS3Error extends Error {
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
  constructor(status: number, e: RpcError) {
    super(e.message);
    this.name = "PgliteS3Error";
    Object.assign(this, e);
    this.status = status;
  }
}

// JSON.stringify writes a Float32Array as {"0":…}: send embeddings as plain arrays.
const floatArrays = (_: string, v: unknown) => (v instanceof Float32Array || v instanceof Float64Array ? Array.from(v) : v);

/** HTTP client for one tenant database. Safe to use from Vercel, Node, Bun, browsers, Workers. */
export class TenantClient {
  constructor(private o: ClientOptions, readonly tenant: string) {}

  private async call<T>(method: "GET" | "POST", action: string, body?: unknown): Promise<T> {
    try {
      return await this.callOnce<T>(method, action, body);
    } catch (e) {
      // "retryable" means the server did not run the request and it is safe to send again (cold
      // data was fetched meanwhile): retry once.
      if (e instanceof PgliteS3Error && e.retryable) return this.callOnce<T>(method, action, body);
      throw e;
    }
  }

  private async callOnce<T>(method: "GET" | "POST", action: string, body?: unknown): Promise<T> {
    const f = this.o.fetch ?? fetch;
    const timeout = this.o.timeoutMs ?? 60_000;
    let res: Response;
    try {
      res = await f(`${this.o.url.replace(/\/+$/, "")}/v1/tenants/${encodeURIComponent(this.tenant)}/${action}`, {
        method,
        headers: { authorization: `Bearer ${this.o.token}`, ...(body ? { "content-type": "application/json" } : {}) },
        body: body ? JSON.stringify(body, floatArrays) : undefined,
        signal: timeout > 0 ? AbortSignal.timeout(timeout) : undefined,
      });
    } catch (e: any) {
      if (e?.name === "TimeoutError") throw new PgliteS3Error(0, { message: `request timed out after ${timeout}ms (${method} ${action})` });
      throw e;
    }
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
  replicate(opts: { base?: boolean; detach?: boolean } = {}) {
    return this.call<Record<string, unknown>>("POST", "replicate", opts);
  }

  /**
   * Drop cold data from the tenant's local storage now (it stays in object storage and is
   * fetched back on first read). Commits pending changes first. Mostly for testing; the server
   * evicts on its own past PGLITE_LOCAL_MAX_MB.
   */
  evict(opts: { bytes?: number } = {}) {
    return this.call<{ freed: number; chunks: number }>("POST", "evict", opts);
  }

  collectGarbage(opts: { minAgeMs?: number } = {}) {
    return this.call<{ deleted: number }>("POST", "gc", opts);
  }

  /**
   * Fork this tenant into `to`. Data is shared by reference, so it is fast regardless of size;
   * the fork loads its data on first query. `at` picks a version from history().
   */
  async fork(to: string, opts: { at?: number } = {}) {
    const r = await this.call<ForkResult>("POST", "fork", { to, at: opts.at });
    return Object.assign(new TenantClient(this.o, r.tenant), { version: r.version });
  }

  /**
   * Stop sharing data with the database this one was forked from by writing a full snapshot of
   * its own. Afterwards the parent can garbage-collect or be destroyed independently.
   */
  detach() {
    return this.replicate({ base: true, detach: true });
  }

  /** Versions that can be forked from, and forks that currently share this tenant's data. */
  history() {
    return this.call<History>("GET", "history");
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
