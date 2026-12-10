import type { PgliteEnv, TenantDatabase } from "./tenant-database";
import type { RpcResult } from "../types";

/**
 * HTTP API (all JSON, all require `Authorization: Bearer <PGLITE_TOKEN>`):
 *
 *   POST /v1/tenants/:tenant/query        { sql, params?, rowMode? }   -> QueryResult
 *   POST /v1/tenants/:tenant/exec         { sql }                       -> QueryResult[]
 *   POST /v1/tenants/:tenant/transaction  { statements, rowMode? }      -> QueryResult[]
 *   GET  /v1/tenants/:tenant/status                                      -> TenantStatus
 *   POST /v1/tenants/:tenant/replicate    { base?, detach? }             -> replication status
 *   POST /v1/tenants/:tenant/evict        { bytes? }                     -> { freed, chunks }
 *   POST /v1/tenants/:tenant/gc           { minAgeMs? }                  -> { deleted }
 *   POST /v1/tenants/:tenant/reset-from-remote                           -> replication status
 *   POST /v1/tenants/:tenant/destroy      { confirm: <tenant> }          -> { destroyed, objectsDeleted }
 *   POST /v1/tenants/:tenant/fork         { to, at? }                    -> { tenant, from, version }
 *   GET  /v1/tenants/:tenant/history                                     -> { versions, forks }
 *   GET  /healthz
 *
 * Auth: PGLITE_TOKEN may call everything. A tenant token (tenantToken(PGLITE_TOKEN, id)) may call
 * query, exec, transaction, status and history for that one tenant only (403 otherwise).
 *
 * Errors: { error: { message, code?, detail?, hint?, position?, fenced? } } with 400 (SQL),
 * 401 (auth), 404, 409 (fenced, or a conflict such as an existing fork target), 503 with
 * retryable: true (the request did not run and is safe to send again; the client does so once)
 * or 500.
 */

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

/** Routes a tenant-scoped token may call. Everything else needs PGLITE_TOKEN. */
const TENANT_ROUTES = new Set(["POST query", "POST exec", "POST transaction", "GET status", "GET history"]);

/**
 * Token scoped to one tenant: base64url(HMAC-SHA256(PGLITE_TOKEN, "tenant:" + id)). Derived, so
 * nothing is stored; rotating PGLITE_TOKEN revokes every tenant token.
 */
export async function tenantToken(secret: string, tenant: string): Promise<string> {
  const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const sig = new Uint8Array(await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(`tenant:${tenant}`)));
  let bin = "";
  for (const b of sig) bin += String.fromCharCode(b);
  return "t1." + btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

async function safeEqual(a: string, b: string) {
  const enc = new TextEncoder();
  const [x, y] = await Promise.all([crypto.subtle.digest("SHA-256", enc.encode(a)), crypto.subtle.digest("SHA-256", enc.encode(b))]);
  const ua = new Uint8Array(x), ub = new Uint8Array(y);
  let diff = 0;
  for (let i = 0; i < ua.length; i++) diff |= ua[i] ^ ub[i];
  return diff === 0;
}

function reply<T>(r: RpcResult<T>) {
  if (r.ok) return json(r.result);
  const status = r.error.retryable ? 503 : r.error.invalid ? 400 : r.error.fenced || r.error.conflict ? 409 : r.error.code ? 400 : /invalid tenant|holds tenant|refusing to destroy/.test(r.error.message) ? 400 : 500;
  return json({ error: r.error }, status);
}

export function tenantStub(env: PgliteEnv, tenant: string): DurableObjectStub<TenantDatabase> {
  const ns = env.TENANT_DB as unknown as DurableObjectNamespace<TenantDatabase>;
  return ns.get(ns.idFromName(tenant));
}

/** What a route needs from a tenant: the Durable Object stub, or an in-process TenantEngine. */
export type TenantApi = Pick<
  TenantDatabase,
  "query" | "exec" | "transaction" | "status" | "replicate" | "evict" | "collectGarbage" | "resetFromRemote" | "destroy" | "fork" | "history"
>;

export function handleRequest(req: Request, env: PgliteEnv): Promise<Response> {
  return routeRequest(req, env.PGLITE_TOKEN, (tenant) => tenantStub(env, tenant) as unknown as TenantApi);
}

/** The HTTP API over any tenant implementation (shared by the Worker and the Bun host). */
export async function routeRequest(req: Request, secret: string | undefined, api: (tenant: string) => TenantApi): Promise<Response> {
  const url = new URL(req.url);
  if (url.pathname === "/healthz") return json({ ok: true });

  if (!secret) return json({ error: { message: "PGLITE_TOKEN is not configured" } }, 500);
  const auth = req.headers.get("authorization") ?? "";
  const token = auth.startsWith("Bearer ") ? auth.slice(7) : "";
  if (!token) return json({ error: { message: "unauthorized" } }, 401);

  const m = /^\/v1\/tenants\/([^/]+)\/([a-z-]+)$/.exec(url.pathname);
  if (!m) return json({ error: { message: "not found" } }, 404);
  let tenant: string;
  try {
    tenant = decodeURIComponent(m[1]);
  } catch {
    return json({ error: { message: "invalid tenant id" } }, 400);
  }
  const action = m[2];

  if (!(await safeEqual(token, secret))) {
    const scoped = token.startsWith("t1.") && (await safeEqual(token, await tenantToken(secret, tenant)));
    if (!scoped) return json({ error: { message: "unauthorized" } }, 401);
    if (!TENANT_ROUTES.has(`${req.method} ${action}`))
      return json({ error: { message: `a tenant token cannot call ${req.method} ${action}` } }, 403);
  }
  const stub = api(tenant);
  let body: any = {};
  if (req.method === "POST") {
    try {
      body = await req.json();
    } catch {
      body = {};
    }
  }
  const need = (k: string) => {
    if (body[k] === undefined) throw new Error(`missing "${k}"`);
    return body[k];
  };

  try {
    switch (`${req.method} ${action}`) {
      case "POST query":
        return reply(await stub.query(tenant, need("sql"), body.params ?? [], { rowMode: body.rowMode }));
      case "POST exec":
        return reply(await stub.exec(tenant, need("sql")));
      case "POST transaction": {
        const st = need("statements");
        if (!Array.isArray(st) || st.some((x: any) => typeof x?.sql !== "string"))
          return json({ error: { message: `"statements" must be an array of { sql, params? }` } }, 400);
        return reply(await stub.transaction(tenant, st, { rowMode: body.rowMode }));
      }
      case "GET status":
        return reply(await stub.status(tenant));
      case "POST replicate":
        return reply(await stub.replicate(tenant, { base: !!body.base, detach: !!body.detach }));
      case "POST evict":
        return reply(await stub.evict(tenant, { bytes: body.bytes === undefined ? undefined : Number(body.bytes) }));
      case "POST gc":
        return reply(await stub.collectGarbage(tenant, { minAgeMs: body.minAgeMs }));
      case "POST reset-from-remote":
        return reply(await stub.resetFromRemote(tenant));
      case "POST destroy":
        return reply(await stub.destroy(tenant, need("confirm")));
      case "POST fork": {
        const at = body.at === undefined || body.at === null ? undefined : Number(body.at);
        if (at !== undefined && !Number.isInteger(at)) return json({ error: { message: `"at" must be a version number from /history` } }, 400);
        return reply(await stub.fork(tenant, need("to"), { at }));
      }
      case "GET history":
        return reply(await stub.history(tenant));
      default:
        return json({ error: { message: `unknown route ${req.method} ${action}` } }, 404);
    }
  } catch (e: any) {
    return json({ error: { message: String(e?.message ?? e) } }, /missing/.test(String(e?.message)) ? 400 : 500);
  }
}

export default { fetch: handleRequest } satisfies ExportedHandler<PgliteEnv>;
