export class PgliteS3Error extends Error {
    code;
    detail;
    hint;
    position;
    fenced;
    status;
    constructor(status, e) {
        super(e.message);
        this.name = "PgliteS3Error";
        Object.assign(this, e);
        this.status = status;
    }
}
/** HTTP client for one tenant database. Safe to use from Vercel, Node, Bun, browsers, Workers. */
export class TenantClient {
    o;
    tenant;
    constructor(o, tenant) {
        this.o = o;
        this.tenant = tenant;
    }
    async call(method, action, body) {
        const f = this.o.fetch ?? fetch;
        const res = await f(`${this.o.url.replace(/\/+$/, "")}/v1/tenants/${encodeURIComponent(this.tenant)}/${action}`, {
            method,
            headers: { authorization: `Bearer ${this.o.token}`, ...(body ? { "content-type": "application/json" } : {}) },
            body: body ? JSON.stringify(body) : undefined,
        });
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
    collectGarbage(opts = {}) {
        return this.call("POST", "gc", opts);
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
