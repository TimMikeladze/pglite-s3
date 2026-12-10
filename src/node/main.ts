#!/usr/bin/env bun
/**
 *   bun src/node/main.ts host     serve tenants (PORT, default 8080)
 *   bun src/node/main.ts router   route tenants to one host each (PORT, default 8787)
 *
 * Configuration is read from environment variables; see README ("Running on AWS").
 */
import { TenantHost, storesFromEnv, type HostEnv } from "./host";
import { Router } from "./router";
import { LocalProcessSpawner, MicrovmSpawner } from "./spawners";

const env = process.env as HostEnv & Record<string, string | undefined>;
const mode = process.argv[2];

if (mode === "host") {
  const host = new TenantHost(env, undefined, () => process.exit(0));
  const server = Bun.serve({ port: Number(env.PORT ?? 8080), fetch: host.fetch, idleTimeout: 255 });
  console.log(`LISTENING ${server.port}`);
} else if (mode === "router") {
  const { store } = storesFromEnv(env);
  if (!store) throw new Error("the router needs S3_BUCKET (it keeps the tenant -> host registry there)");
  if (!env.PGLITE_TOKEN) throw new Error("PGLITE_TOKEN is required");
  const spawner =
    env.PGLITE_SPAWNER === "microvm"
      ? new MicrovmSpawner({
          imageIdentifier: env.MICROVM_IMAGE ?? (() => { throw new Error("MICROVM_IMAGE is required"); })(),
          imageVersion: env.MICROVM_IMAGE_VERSION,
          executionRoleArn: env.MICROVM_ROLE_ARN,
          region: env.S3_REGION ?? env.AWS_REGION,
          idleSeconds: env.MICROVM_IDLE_SECONDS ? Number(env.MICROVM_IDLE_SECONDS) : undefined,
          ingressNetworkConnectors: env.MICROVM_INGRESS?.split(","),
          egressNetworkConnectors: env.MICROVM_EGRESS?.split(","),
        })
      : new LocalProcessSpawner({ entry: import.meta.path, env: {} });
  const router = new Router({ store, spawner, prefix: env.PGLITE_PREFIX, secret: env.PGLITE_TOKEN, log: (m, x) => console.log(`[router] ${m}`, x ?? "") });
  const server = Bun.serve({ port: Number(env.PORT ?? 8787), fetch: router.fetch, idleTimeout: 255 });
  console.log(`LISTENING ${server.port}`);
} else {
  console.error("usage: main.ts host | router");
  process.exit(2);
}
