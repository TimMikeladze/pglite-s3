/**
 * Derive a token that can only query one tenant (query, exec, transaction, status, history).
 * Run this on your server with PGLITE_TOKEN; hand the result to code you trust less.
 */
export async function tenantToken(adminToken, tenant) {
    const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(adminToken), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    const sig = new Uint8Array(await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(`tenant:${tenant}`)));
    let bin = "";
    for (const b of sig)
        bin += String.fromCharCode(b);
    return "t1." + btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
export class PgliteS3Error extends Error {
    code;
    detail;
    hint;
    position;
    fenced;
    conflict;
    invalid;
    /** Cold data was fetched while running the request; sending it again will succeed. */
    retryable;
    status;
    constructor(status, e) {
        super(e.message);
        this.name = "PgliteS3Error";
        Object.assign(this, e);
        this.status = status;
    }
}
// JSON.stringify writes a Float32Array as {"0":…}: send embeddings as plain arrays.
const floatArrays = (_, v) => (v instanceof Float32Array || v instanceof Float64Array ? Array.from(v) : v);
/** HTTP client for one tenant database. Safe to use from Vercel, Node, Bun, browsers, Workers. */
export class TenantClient {
    o;
    tenant;
    constructor(o, tenant) {
        this.o = o;
        this.tenant = tenant;
    }
    async call(method, action, body) {
        try {
            return await this.callOnce(method, action, body);
        }
        catch (e) {
            // "retryable" means the server did not run the request and it is safe to send again (cold
            // data was fetched meanwhile): retry once.
            if (e instanceof PgliteS3Error && e.retryable)
                return this.callOnce(method, action, body);
            throw e;
        }
    }
    async callOnce(method, action, body) {
        const f = this.o.fetch ?? fetch;
        const timeout = this.o.timeoutMs ?? 60_000;
        let res;
        try {
            res = await f(`${this.o.url.replace(/\/+$/, "")}/v1/tenants/${encodeURIComponent(this.tenant)}/${action}`, {
                method,
                headers: { authorization: `Bearer ${this.o.token}`, ...(body ? { "content-type": "application/json" } : {}) },
                body: body ? JSON.stringify(body, floatArrays) : undefined,
                signal: timeout > 0 ? AbortSignal.timeout(timeout) : undefined,
            });
        }
        catch (e) {
            if (e?.name === "TimeoutError")
                throw new PgliteS3Error(0, { message: `request timed out after ${timeout}ms (${method} ${action})` });
            throw e;
        }
        const text = await res.text();
        let data;
        try {
            data = JSON.parse(text);
        }
        catch {
            throw new PgliteS3Error(res.status, { message: `non-JSON response (${res.status}): ${text.slice(0, 200)}` });
        }
        if (!res.ok)
            throw new PgliteS3Error(res.status, data?.error ?? { message: `HTTP ${res.status}` });
        return data;
    }
    query(sql, params = [], opts = {}) {
        return this.call("POST", "query", { sql, params, rowMode: opts.rowMode });
    }
    /** Run several statements (no params) in one round trip. */
    exec(sql) {
        return this.call("POST", "exec", { sql });
    }
    /** Run statements atomically in one round trip. */
    transaction(statements, opts = {}) {
        return this.call("POST", "transaction", { statements, rowMode: opts.rowMode });
    }
    status() {
        return this.call("GET", "status");
    }
    /** Force an immediate replication to object storage (optionally a full base snapshot). */
    replicate(opts = {}) {
        return this.call("POST", "replicate", opts);
    }
    /**
     * Drop cold data from the tenant's local storage now (it stays in object storage and is
     * fetched back on first read). Commits pending changes first. Mostly for testing; the server
     * evicts on its own past PGLITE_LOCAL_MAX_MB.
     */
    evict(opts = {}) {
        return this.call("POST", "evict", opts);
    }
    collectGarbage(opts = {}) {
        return this.call("POST", "gc", opts);
    }
    /**
     * Fork this tenant into `to`. Data is shared by reference, so it is fast regardless of size;
     * the fork loads its data on first query. `at` picks a version from history().
     */
    async fork(to, opts = {}) {
        const r = await this.call("POST", "fork", { to, at: opts.at });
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
        return this.call("GET", "history");
    }
    /** Permanently delete this tenant (local storage + bucket objects). */
    destroy() {
        return this.call("POST", "destroy", { confirm: this.tenant });
    }
    resetFromRemote() {
        return this.call("POST", "reset-from-remote", {});
    }
}
export function createClient(o) {
    return {
        tenant: (id) => new TenantClient(o, id),
    };
}
