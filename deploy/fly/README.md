# Running pglite-s3 on Fly.io

```bash
bun run deploy:fly                                   # app, volume, Tigris bucket, token; prints PGLITE_URL
PGLITE_FLY_REGION=fra PGLITE_FLY_MEMORY=1024 bun run deploy:fly
PGLITE_TOKEN=... bun run deploy:fly                  # set or rotate the token
```

`scripts/deploy-fly.sh` creates, if missing: the app (`pglite-s3-<random>`, kept in `deploy/fly/.app`), a
1GB volume `pglite_data` (`PGLITE_FLY_VOLUME_GB`), a Tigris bucket named after the app (`fly storage
create`, which sets `AWS_ENDPOINT_URL_S3` and the `AWS_*` keys as secrets), and the `PGLITE_TOKEN`
secret, printed once. Then it deploys `deploy/fly/Dockerfile` with `deploy/fly/fly.toml` to one Machine
in `iad` (`PGLITE_FLY_REGION`, `PGLITE_FLY_ORG`, default `personal`). Re-running it deploys the current
code. The endpoint is `https://<app>.fly.dev` on Fly's shared IPv4, which is free.

The Machine suspends when Fly's proxy sees no traffic and resumes on the next request with memory
intact, so Bun and Postgres's code are already loaded. Tenants idle for 60 s were closed before that
and reopen from the volume. If Fly can't resume it, the Machine cold-starts: SQLite files are on
the volume and every commit is in the Tigris journal (`PGLITE_JOURNAL=objects`), so nothing is lost
either way. Snapshots ship every 5 minutes.

## Cost

From Fly's pricing page (Dec 2026), `iad`:

| | Monthly |
|---|---|
| shared-cpu-1x, 512MB (default), if it ran all month | $3.69 |
| Same, suspended (rootfs only, $0.15/GB) | about $0.10 |
| 1GB volume | $0.15 |
| Shared IPv4, `fly.dev` certificate | $0 |
| Egress to the internet | $0.02/GB |

You pay for the Machine only while it runs, so an app used a few hours a day costs well under $1 plus
Tigris (storage and requests at Tigris's list price, on the Fly invoice). Fly's Free plan includes $5 of
usage a month once a card is on the account.

## Limits

- One Machine. Tenants are single-writer; don't `fly scale count` past 1.
- 512MB fits about 4 tenants active at once. A tenant is closed after 60 s without requests
  (`PGLITE_TENANT_IDLE_MS`); one with changes not yet in a snapshot ships them first.
  Use `PGLITE_FLY_MEMORY=1024` for about 9.
- The first request after a cold start waits for the Machine, Bun and the tenant's Postgres to boot.
  A resume from suspend skips most of that.
- Tigris buckets are global; reads from another region can briefly be stale. The host only talks to
  the bucket from its own region, where conditional writes are consistent.
