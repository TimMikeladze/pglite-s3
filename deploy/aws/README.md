# Running pglite-s3 on AWS

```
client ──HTTPS──▶ router ──X-aws-proxy-auth──▶ MicroVM (one per tenant): Bun + PGlite
                    │                              │
                    │ OWNER registry               ├─ every commit ─▶ S3 Express One Zone  (journal, appends)
                    └──────────────▶ S3 ◀──────────┴─ snapshots, indexes, cold data ─▶ S3 Standard
```

- **Hosts** run `bun src/node/main.ts host`. Local disk is a cache: a commit is acknowledged only
  after it is appended to the tenant's journal in S3 Express One Zone. The append offset must
  equal the object's size, so a host that lost ownership can never append again (fencing).
- **Snapshots** (packs, indexes, HEAD) go to a general purpose bucket in the background, as on
  Cloudflare; the journal is trimmed behind them. Cold data is evicted and fetched back by range.
- **The router** (`bun src/node/main.ts router`) is stateless. It keeps `tenants/<id>/OWNER` in S3
  (conditional writes), starts a MicroVM per tenant on first use, and replaces hosts that die,
  hit the 8-hour MicroVM limit, or were fenced. Several routers can run side by side.
- **Idle tenants cost storage only**: MicroVMs suspend after `MICROVM_IDLE_SECONDS` without
  traffic and resume on the next request, with memory intact.

## 1. Buckets

```bash
REGION=us-east-1
aws s3api create-bucket --bucket pglite-s3-data --region $REGION
# Journal: a directory bucket in one Availability Zone (name ends in --<az-id>--x-s3).
aws s3api create-bucket --bucket pglite-s3-journal--use1-az4--x-s3 \
  --create-bucket-configuration 'Location={Type=AvailabilityZone,Name=use1-az4},Bucket={DataRedundancy=SingleAvailabilityZone,Type=Directory}'
```

Run the routers and hosts in the journal's Availability Zone for the lowest commit latency.
Express One Zone keeps data in one AZ: losing that AZ can lose commits not yet in a snapshot
(at most a few seconds with the default 2s replication delay). For multi-AZ durability of every
commit, use `PGLITE_JOURNAL=objects` with the general purpose bucket instead (slower commits).

## 2. Host image

The host needs: S3 read/write/list/delete on `pglite-s3-data`, and `s3express:CreateSession` on the
journal bucket (the SDK handles Express session auth). Build `deploy/aws/Dockerfile` into a
MicroVM image (see the Lambda MicroVMs image guide: `aws lambda-microvms create-microvm-image`
with the Dockerfile and code as the artifact), with these environment variables:

| Var | Value |
|---|---|
| `PGLITE_TOKEN` | shared secret (same as the router) |
| `S3_BUCKET` | `pglite-s3-data` |
| `S3_JOURNAL_BUCKET` | `pglite-s3-journal--use1-az4--x-s3` |
| `S3_REGION` | `us-east-1` |
| `PGLITE_JOURNAL` | `append` (set in the Dockerfile) |
| `PGLITE_MICROVM` | `1` (set in the Dockerfile): answer `/run`, which names the tenant |

The `/validate` build hook boots a throwaway Postgres so the image snapshot already has PGlite
paged in; `/run` recovers the tenant (snapshot + journal) before the VM takes traffic.

## 3. Router

Run anywhere that can reach S3 and the Lambda MicroVMs API (an ECS/Fargate service behind a load
balancer, or a container on EC2), with IAM permission for S3 on `pglite-s3-data` and the MicroVM
actions RunMicrovm, GetMicrovm, CreateMicrovmAuthToken and TerminateMicrovm.

```bash
PGLITE_TOKEN=... S3_BUCKET=pglite-s3-data S3_REGION=us-east-1 \
PGLITE_SPAWNER=microvm MICROVM_IMAGE=arn:aws:lambda:us-east-1:123456789012:microvm-image:pglite-s3-host \
MICROVM_ROLE_ARN=arn:aws:iam::123456789012:role/pglite-s3-host MICROVM_IDLE_SECONDS=300 \
bun src/node/main.ts router
```

Clients use the same API and client library as on Cloudflare (`createClient({ url: <router> })`).

## Without MicroVMs

```bash
bun run deploy:aws                                   # region from `aws configure`, else us-east-1
AWS_REGION=eu-west-1 PGLITE_NAME=pglite-staging bun run deploy:aws
PGLITE_TOKEN=... bun run deploy:aws                  # set or rotate the token
bun run deploy:aws --dry-run                         # build the image, print the request, create nothing
```

`scripts/deploy-aws.sh` runs the root `Dockerfile` as one Fargate task (x86_64, 1 vCPU / 2GB, override with
`PGLITE_CPU` / `PGLITE_MEMORY`) through ECS Express Mode, which provisions the load balancer and HTTPS
endpoint. Commits go to the journal in `s3://<name>-<account>-<region>` before they are acknowledged,
so a replaced task loses nothing and recovers each tenant on its first request. It creates, if missing:
the bucket, the SSM parameter `/<name>/token`, the roles `<name>-infra`, `<name>-execution` and
`<name>-task` (S3 access to that bucket only), the ECR repository, the `default` cluster and, if the
region has none, a default VPC. The service stays at exactly one task; tenants are single-writer.

Without the script:

`main.ts host` serves any number of tenants per process. On ECS/EC2 with EBS, set
`PGLITE_DATA_DIR` (local SQLite files) and you can drop the journal entirely (`PGLITE_JOURNAL`
unset), since EBS is durable; route tenants to hosts with your own sharding, or keep the journal
and let any host take over any tenant.

## Locally

```bash
moto_server -p 5055 &                       # or real S3 / MinIO
PGLITE_TOKEN=dev S3_BUCKET=dev S3_ENDPOINT=http://127.0.0.1:5055 S3_ACCESS_KEY_ID=x S3_SECRET_ACCESS_KEY=x \
PGLITE_JOURNAL=objects bun src/node/main.ts router     # starts one host process per tenant
```

`test/aws-local.test.ts` runs exactly this: kill -9 a host (no acknowledged write lost), a
takeover fences the old host, idle hosts exit and come back from S3, forks get their own host.
