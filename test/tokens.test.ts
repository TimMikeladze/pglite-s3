import { test, expect } from "bun:test";
import { tenantToken as clientToken } from "../src/client/index";

// The Worker's copy is imported directly (no cloudflare: imports in worker.ts).
const { tenantToken: workerToken } = await import("../src/server/worker");

test("client and worker derive identical tenant tokens", async () => {
  for (const t of ["acme", "a.b-c_d", "x"]) expect(await clientToken("secret", t)).toBe(await workerToken("secret", t));
  expect(await clientToken("secret", "acme")).not.toBe(await clientToken("secret", "acme2"));
  expect(await clientToken("secret", "acme")).not.toBe(await clientToken("other", "acme"));
  expect((await clientToken("s", "acme")).startsWith("t1.")).toBe(true);
});
