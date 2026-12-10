import { AwsClient } from "aws4fetch";

/**
 * Object storage surface used by replication. Only one strong primitive is required:
 * conditional writes (If-Match / If-None-Match: *) on the HEAD object, which gives both
 * an atomic commit point and fencing against a second writer.
 */
export interface BlobStore {
  get(key: string): Promise<{ body: Uint8Array; etag: string } | null>;
  /**
   * Append to an object only if its current size is exactly `offset` (0 creates it). False when
   * the precondition fails. Only S3 Express One Zone supports this; optional.
   */
  append?(key: string, offset: number, body: Uint8Array): Promise<boolean>;
  /** Bytes [offset, offset + length) of an object, or null if it does not exist. */
  getRange(key: string, offset: number, length: number): Promise<Uint8Array | null>;
  /** Returns the new etag, or null when the precondition failed. */
  put(key: string, body: Uint8Array, cond?: { ifMatch?: string; ifNoneMatch?: "*" }): Promise<string | null>;
  delete(keys: string[]): Promise<void>;
  list(prefix: string): Promise<{ key: string; lastModified: number }[]>;
}

export class PreconditionFailed extends Error {}

// ------------------------------------------------------------------ S3 (and S3-compatible: R2, Tigris, MinIO)

export interface S3StoreOptions {
  /** e.g. https://s3.us-east-1.amazonaws.com or https://<account>.r2.cloudflarestorage.com */
  endpoint: string;
  bucket: string;
  region?: string;
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  /** Concurrency for multi-key deletes. Default 8. */
  deleteConcurrency?: number;
  /**
   * Address the bucket as a subdomain (https://<bucket>.<host>) instead of a path. Tigris buckets
   * created since Feb 2025 accept only this. Default: on for *.tigris.dev, off elsewhere.
   */
  virtualHosted?: boolean;
}

export class S3Store implements BlobStore {
  private aws: AwsClient;
  private base: string;
  private deleteConcurrency: number;

  constructor(o: S3StoreOptions) {
    this.aws = new AwsClient({
      accessKeyId: o.accessKeyId,
      secretAccessKey: o.secretAccessKey,
      sessionToken: o.sessionToken,
      service: "s3",
      region: o.region ?? "auto",
      retries: 3,
    });
    const endpoint = new URL(o.endpoint);
    const virtual = o.virtualHosted ?? endpoint.hostname.endsWith(".tigris.dev");
    this.base = virtual
      ? `${endpoint.protocol}//${o.bucket}.${endpoint.host}`
      : `${o.endpoint.replace(/\/+$/, "")}/${o.bucket}`;
    this.deleteConcurrency = o.deleteConcurrency ?? 8;
  }

  private url(key: string, query = "") {
    return `${this.base}/${key.split("/").map(encodeURIComponent).join("/")}${query}`;
  }

  async get(key: string) {
    const res = await this.aws.fetch(this.url(key));
    if (res.status === 404) return null;
    if (!res.ok) throw new Error(`S3 GET ${key}: ${res.status} ${await res.text()}`);
    return { body: new Uint8Array(await res.arrayBuffer()), etag: res.headers.get("etag") ?? "" };
  }

  async getRange(key: string, offset: number, length: number) {
    if (length === 0) return new Uint8Array(0);
    const res = await this.aws.fetch(this.url(key), { headers: { range: `bytes=${offset}-${offset + length - 1}` } });
    if (res.status === 404) return null;
    if (!res.ok) throw new Error(`S3 GET range ${key}: ${res.status} ${await res.text()}`);
    const body = new Uint8Array(await res.arrayBuffer());
    // A server that ignores Range returns the whole object (200): slice it ourselves.
    return res.status === 206 ? body : body.subarray(offset, offset + length);
  }

  async put(key: string, body: Uint8Array, cond?: { ifMatch?: string; ifNoneMatch?: "*" }) {
    const headers: Record<string, string> = { "content-type": "application/octet-stream" };
    if (cond?.ifMatch) headers["if-match"] = cond.ifMatch;
    if (cond?.ifNoneMatch) headers["if-none-match"] = cond.ifNoneMatch;
    const res = await this.aws.fetch(this.url(key), { method: "PUT", body: body as unknown as BodyInit, headers });
    if (res.status === 412 || res.status === 409) {
      await res.body?.cancel();
      return null;
    }
    if (!res.ok) throw new Error(`S3 PUT ${key}: ${res.status} ${await res.text()}`);
    await res.body?.cancel();
    return res.headers.get("etag") ?? "";
  }

  async delete(keys: string[]) {
    let i = 0;
    const worker = async () => {
      while (i < keys.length) {
        const key = keys[i++];
        const res = await this.aws.fetch(this.url(key), { method: "DELETE" });
        await res.body?.cancel();
        if (!res.ok && res.status !== 404) throw new Error(`S3 DELETE ${key}: ${res.status}`);
      }
    };
    await Promise.all(Array.from({ length: Math.min(this.deleteConcurrency, keys.length) }, worker));
  }

  async list(prefix: string) {
    const out: { key: string; lastModified: number }[] = [];
    let token: string | undefined;
    do {
      const q = new URLSearchParams({ "list-type": "2", prefix });
      if (token) q.set("continuation-token", token);
      const res = await this.aws.fetch(`${this.base}?${q}`);
      if (!res.ok) throw new Error(`S3 LIST ${prefix}: ${res.status} ${await res.text()}`);
      const xml = await res.text();
      for (const m of xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
        const key = decodeXml(/<Key>([\s\S]*?)<\/Key>/.exec(m[1])?.[1] ?? "");
        const lm = Date.parse(/<LastModified>([\s\S]*?)<\/LastModified>/.exec(m[1])?.[1] ?? "") || 0;
        out.push({ key, lastModified: lm });
      }
      token = /<IsTruncated>true<\/IsTruncated>/.test(xml)
        ? decodeXml(/<NextContinuationToken>([\s\S]*?)<\/NextContinuationToken>/.exec(xml)?.[1] ?? "")
        : undefined;
    } while (token);
    return out;
  }
}

const decodeXml = (s: string) =>
  s.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, "&");

// ------------------------------------------------------------------ Cloudflare R2 binding

/** Minimal shape of an R2Bucket binding (avoids a hard dependency on workers-types). */
export interface R2BucketLike {
  get(key: string, options?: any): Promise<{ arrayBuffer(): Promise<ArrayBuffer>; etag: string; httpEtag: string } | null>;
  put(key: string, value: ArrayBuffer | Uint8Array, options?: any): Promise<{ etag: string; httpEtag: string } | null>;
  delete(keys: string | string[]): Promise<void>;
  list(options?: { prefix?: string; cursor?: string; limit?: number }): Promise<{
    objects: { key: string; uploaded: Date }[];
    truncated: boolean;
    cursor?: string;
  }>;
}

export class R2Store implements BlobStore {
  constructor(private bucket: R2BucketLike) {}

  async get(key: string) {
    const obj = await this.bucket.get(key);
    if (!obj) return null;
    return { body: new Uint8Array(await obj.arrayBuffer()), etag: obj.etag };
  }

  async getRange(key: string, offset: number, length: number) {
    if (length === 0) return new Uint8Array(0);
    const obj = await this.bucket.get(key, { range: { offset, length } });
    if (!obj) return null;
    return new Uint8Array(await obj.arrayBuffer());
  }

  async put(key: string, body: Uint8Array, cond?: { ifMatch?: string; ifNoneMatch?: "*" }) {
    let onlyIf: any;
    if (cond?.ifMatch) onlyIf = { etagMatches: cond.ifMatch };
    else if (cond?.ifNoneMatch) onlyIf = new Headers({ "if-none-match": "*" });
    const res = await this.bucket.put(key, body, onlyIf ? { onlyIf } : undefined);
    return res ? res.etag : null;
  }

  async delete(keys: string[]) {
    for (let i = 0; i < keys.length; i += 1000) await this.bucket.delete(keys.slice(i, i + 1000));
  }

  async list(prefix: string) {
    const out: { key: string; lastModified: number }[] = [];
    let cursor: string | undefined;
    do {
      const r = await this.bucket.list({ prefix, cursor, limit: 1000 });
      for (const o of r.objects) out.push({ key: o.key, lastModified: o.uploaded.getTime() });
      cursor = r.truncated ? r.cursor : undefined;
    } while (cursor);
    return out;
  }
}

// ------------------------------------------------------------------ In-memory (tests)

export class MemoryStore implements BlobStore {
  objects = new Map<string, { body: Uint8Array; etag: string; lastModified: number }>();
  private n = 0;
  ops = { get: 0, put: 0, delete: 0, list: 0, range: 0 };
  /** Inject failures: called before every operation. */
  hook?: (op: "get" | "put" | "delete" | "list", key: string) => void;

  async get(key: string) {
    this.ops.get++;
    this.hook?.("get", key);
    const o = this.objects.get(key);
    return o ? { body: o.body.slice(), etag: o.etag } : null;
  }

  /** Emulates S3 Express One Zone appends (WriteOffsetBytes). Enabled with `appendable`. */
  appendable = false;
  private appendBufs = new Map<string, Uint8Array>();
  get append() {
    if (!this.appendable) return undefined;
    return async (key: string, offset: number, body: Uint8Array) => {
      this.ops.put++;
      this.hook?.("put", key);
      const cur = this.objects.get(key);
      if ((cur?.body.length ?? 0) !== offset || (!cur && offset !== 0)) return false;
      // Grow a backing buffer geometrically: appends stay O(appended bytes), like the real thing.
      let buf = this.appendBufs.get(key);
      if (!buf || buf.buffer !== cur?.body.buffer || buf.length < offset + body.length) {
        const grown = new Uint8Array(Math.max(1024, (offset + body.length) * 2));
        if (cur) grown.set(cur.body);
        buf = grown;
        this.appendBufs.set(key, buf);
      }
      buf.set(body, offset);
      this.objects.set(key, { body: buf.subarray(0, offset + body.length), etag: `"${++this.n}"`, lastModified: Date.now() });
      return true;
    };
  }

  async getRange(key: string, offset: number, length: number) {
    this.ops.range++;
    this.hook?.("get", key);
    const o = this.objects.get(key);
    return o ? o.body.slice(offset, offset + length) : null;
  }

  async put(key: string, body: Uint8Array, cond?: { ifMatch?: string; ifNoneMatch?: "*" }) {
    this.ops.put++;
    this.hook?.("put", key);
    const cur = this.objects.get(key);
    if (cond?.ifNoneMatch && cur) return null;
    if (cond?.ifMatch && cur?.etag !== cond.ifMatch) return null;
    const etag = `"e${++this.n}"`;
    this.objects.set(key, { body: body.slice(), etag, lastModified: Date.now() });
    return etag;
  }

  async delete(keys: string[]) {
    this.ops.delete++;
    for (const k of keys) {
      this.hook?.("delete", k);
      this.objects.delete(k);
    }
  }

  async list(prefix: string) {
    this.ops.list++;
    this.hook?.("list", prefix);
    return [...this.objects.entries()]
      .filter(([k]) => k.startsWith(prefix))
      .map(([key, o]) => ({ key, lastModified: o.lastModified }));
  }
}
