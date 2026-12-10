import { test, expect } from "bun:test";
import { S3Store } from "../src/replication/blobstore";

const base = (o: Partial<ConstructorParameters<typeof S3Store>[0]> & { endpoint: string }) =>
  (new S3Store({ bucket: "b", accessKeyId: "k", secretAccessKey: "s", ...o }) as any).url("t/a b");

test("bucket addressing: path style by default, subdomain for Tigris or when asked", () => {
  expect(base({ endpoint: "http://127.0.0.1:9000/" })).toBe("http://127.0.0.1:9000/b/t/a%20b");
  expect(base({ endpoint: "https://fly.storage.tigris.dev" })).toBe("https://b.fly.storage.tigris.dev/t/a%20b");
  expect(base({ endpoint: "https://fly.storage.tigris.dev", virtualHosted: false })).toBe("https://fly.storage.tigris.dev/b/t/a%20b");
  expect(base({ endpoint: "https://s3.us-east-1.amazonaws.com", virtualHosted: true })).toBe("https://b.s3.us-east-1.amazonaws.com/t/a%20b");
});
