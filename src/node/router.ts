import type { BlobStore } from "../replication/blobstore";
import { TENANT_RE } from "../engine/tenant-engine";
import { tenantToken } from "../server/worker";

/**
 * Routes tenant requests to one host per tenant (one Lambda MicroVM each, or one local process
 * in tests), starting hosts on demand.
 *
 * Which host owns a tenant is recorded in `<prefix>/<tenant>/OWNER` with conditional writes, so
 * several routers agree. The registry only routes: safety comes from the commit journal, whose
 * seal fences any previous host the moment a new one opens the tenant. A router that routes to a
 * stale host gets a "fenced" error and simply re-resolves.
 */

export interface HostRef {
  id: string;
  /** Base URL, e.g. https://abc.lambda-microvm.us-east-1.on.aws or http://127.0.0.1:4100 */
  endpoint: string;
  startedAt: number;
}

export interface Spawner {
  /** Start a host for this tenant; resolves once it accepts requests. */
  spawn(tenant: string): Promise<HostRef>;
  /** Extra headers for requests to this host (e.g. the MicroVM auth token). */
  headers?(ref: HostRef): Promise<Record<string, string>>;
  stop?(ref: HostRef): Promise<void>;
  /** Hosts older than this are replaced proactively (MicroVMs live at most 8 hours). */
  maxAgeMs?: number;
}

export interface RouterOptions {
  store: BlobStore;
  spawner: Spawner;
  /** Key prefix for tenants (same as PGLITE_PREFIX). Default "tenants". */
  prefix?: string;
  /** PGLITE_TOKEN: requests are checked before a host is started for them. */
  secret: string;
  /** Per-request timeout to a host. Default 60s. */
  timeoutMs?: number;
  log?: (msg: string, extra?: Record<string, unknown>) => void;
}

type Owner = { ref: HostRef; etag: string | null };

export class Router {
  private cache = new Map<string, Owner>();
  private starting = new Map<string, Promise<Owner>>();
  readonly prefix: string;
  stats = { spawned: 0, forwarded: 0, replaced: 0 };

  constructor(readonly o: RouterOptions) {
    this.prefix = (o.prefix ?? "tenants").replace(/\/+$/, "");
  }

  private ownerKey(tenant: string) {
    return `${this.prefix}/${tenant}/OWNER`;
  }

  private log(msg: string, extra?: Record<string, unknown>) {
    this.o.log?.(msg, extra);
  }

  private async readOwner(tenant: string): Promise<Owner | null> {
    const got = await this.o.store.get(this.ownerKey(tenant));
    if (!got) return null;
    return { ref: JSON.parse(new TextDecoder().decode(got.body)), etag: got.etag };
  }

  /**
   * The tenant's host: cached, else the registry's, else a new one. `replace` names a host that
   * failed: if the registry still points at it, a new host takes its place.
   */
  async owner(tenant: string, replace?: HostRef): Promise<Owner> {
    if (!replace) {
      const c = this.cache.get(tenant);
      if (c && !this.tooOld(c.ref)) {
        // Replace hosts nearing their maximum age in the background, before a request has to
        // wait for one. The new host seals the journal before it is registered, so requests still
        // in flight on the old one can no longer commit: resending them to the new one is safe.
        if (this.tooOld(c.ref, 0.9) && !this.starting.has(tenant)) {
          void this.owner(tenant, c.ref).catch((e) => this.log("background replacement failed", { tenant, error: String(e) }));
        }
        return c;
      }
    }
    const inflight = this.starting.get(tenant);
    if (inflight) return inflight;
    const p = (async (): Promise<Owner> => {
      const cur = await this.readOwner(tenant);
      const stale = !cur || (replace && cur.ref.id === replace.id) || this.tooOld(cur.ref);
      if (cur && !stale) {
        this.cache.set(tenant, cur);
        return cur;
      }
      const ref = await this.o.spawner.spawn(tenant);
      this.stats.spawned++;
      if (cur) this.stats.replaced++;
      const etag = await this.o.store.put(
        this.ownerKey(tenant),
        new TextEncoder().encode(JSON.stringify(ref)),
        cur?.etag ? { ifMatch: cur.etag } : { ifNoneMatch: "*" },
      );
      if (!etag) {
        // Another router registered a host first: use theirs, stop ours.
        await this.o.spawner.stop?.(ref).catch(() => {});
        const winner = await this.readOwner(tenant);
        if (!winner) throw new Error(`could not register a host for ${tenant}`);
        this.cache.set(tenant, winner);
        return winner;
      }
      if (cur) await this.o.spawner.stop?.(cur.ref).catch(() => {});
      this.log("host registered", { tenant, id: ref.id, replaced: cur?.ref.id ?? null });
      const own = { ref, etag };
      this.cache.set(tenant, own);
      return own;
    })().finally(() => this.starting.delete(tenant));
    this.starting.set(tenant, p);
    return p;
  }

  private tooOld(ref: HostRef, fraction = 1) {
    const max = this.o.spawner.maxAgeMs;
    return max !== undefined && Date.now() - ref.startedAt > max * fraction;
  }

  private async authorized(req: Request, tenant: string) {
    const auth = req.headers.get("authorization") ?? "";
    const token = auth.startsWith("Bearer ") ? auth.slice(7) : "";
    if (!token) return false;
    if (token === this.o.secret) return true;
    return token.startsWith("t1.") && token === (await tenantToken(this.o.secret, tenant));
  }

  fetch = async (req: Request): Promise<Response> => {
    const url = new URL(req.url);
    if (url.pathname === "/healthz") return Response.json({ ok: true, router: true });
    const m = /^\/v1\/tenants\/([^/]+)\/([a-z-]+)$/.exec(url.pathname);
    if (!m) return Response.json({ error: { message: "not found" } }, { status: 404 });
    let tenant: string;
    try {
      tenant = decodeURIComponent(m[1]);
    } catch {
      return Response.json({ error: { message: "invalid tenant id" } }, { status: 400 });
    }
    if (!TENANT_RE.test(tenant)) return Response.json({ error: { message: "invalid tenant id" } }, { status: 400 });
    // Never start a host for a request that would be refused anyway.
    if (!(await this.authorized(req, tenant))) return Response.json({ error: { message: "unauthorized" } }, { status: 401 });

    const body = req.method === "GET" || req.method === "HEAD" ? undefined : new Uint8Array(await req.arrayBuffer());
    let owner = await this.owner(tenant);
    for (let attempt = 0; ; attempt++) {
      let res: Response | null = null;
      try {
        res = await this.forward(owner.ref, req, url, body);
      } catch (e: any) {
        // A timeout may have run the request: never resend it.
        if (e?.name === "AbortError" || e?.name === "TimeoutError") {
          return Response.json({ error: { message: "tenant host timed out; the request may or may not have run" } }, { status: 504 });
        }
        // Could not connect: nothing ran, safe to send to a new host.
        this.log("host unreachable", { tenant, id: owner.ref.id, error: String(e) });
      }
      // A dead host, or one that was fenced (another host took the tenant over), or a host that
      // serves a different tenant: re-resolve once.
      const retry = !res || res.status === 502 || res.status === 421 || (res.status === 409 && (await this.isFenced(res)));
      if (!retry) {
        this.stats.forwarded++;
        if (m[2] === "destroy" && res!.ok) {
          this.cache.delete(tenant);
          await this.o.spawner.stop?.(owner.ref).catch(() => {});
        }
        return res!;
      }
      if (attempt >= 1) return res ?? Response.json({ error: { message: "tenant host unavailable" } }, { status: 503 });
      this.cache.delete(tenant);
      // Unreachable or misrouted: replace it if the registry still names it. Fenced: another
      // host owns the tenant now; follow the registry (it may take a moment to be updated).
      if (res && res.status === 409) {
        let next = await this.owner(tenant);
        for (let i = 0; i < 20 && next.ref.id === owner.ref.id; i++) {
          await new Promise((r) => setTimeout(r, 250));
          this.cache.delete(tenant);
          next = await this.owner(tenant);
        }
        owner = next.ref.id === owner.ref.id ? await this.owner(tenant, owner.ref) : next;
      } else {
        owner = await this.owner(tenant, owner.ref);
      }
    }
  };

  private async isFenced(res: Response) {
    try {
      const j: any = await res.clone().json();
      return !!j?.error?.fenced;
    } catch {
      return false;
    }
  }

  private async forward(ref: HostRef, req: Request, url: URL, body: Uint8Array | undefined) {
    const headers = new Headers();
    for (const h of ["authorization", "content-type", "accept"]) {
      const v = req.headers.get(h);
      if (v) headers.set(h, v);
    }
    for (const [k, v] of Object.entries((await this.o.spawner.headers?.(ref)) ?? {})) headers.set(k, v);
    const ac = new AbortController();
    const t = setTimeout(() => ac.abort(), this.o.timeoutMs ?? 60_000);
    try {
      const r = await fetch(`${ref.endpoint.replace(/\/+$/, "")}${url.pathname}${url.search}`, { method: req.method, headers, body: body as BodyInit | undefined, signal: ac.signal });
      return new Response(await r.arrayBuffer(), { status: r.status, headers: { "content-type": r.headers.get("content-type") ?? "application/json" } });
    } finally {
      clearTimeout(t);
    }
  }
}
