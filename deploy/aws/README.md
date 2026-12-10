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

### One EC2 instance (`bun run deploy:aws`)

```bash
bun run deploy:aws                                   # region from `aws configure`, else us-east-1
PGLITE_DOMAIN=db.example.com bun run deploy:aws      # your own domain instead of the bare IP
PGLITE_TOKEN=... bun run deploy:aws                  # set or rotate the token
PGLITE_SPOT=1 PGLITE_INSTANCE_TYPE=t4g.micro PGLITE_DISK_GB=8 bun run deploy:aws   # cheapest
AWS_REGION=eu-west-1 PGLITE_NAME=pglite-staging bun run deploy:aws
bun run deploy:aws --dry-run                         # build the image, check the launch request, create nothing
```

`scripts/deploy-aws.sh` builds the image for arm64, pushes it to ECR and runs it on a t4g.small
(`PGLITE_INSTANCE_TYPE` to change) with Amazon Linux 2023, Docker and Caddy. The endpoint is
`https://<elastic-ip>` with a Let's Encrypt IP certificate (6-day, renewed by Caddy), or
`https://$PGLITE_DOMAIN` once its A record points at the printed IP. It creates, if missing: the bucket
`<name>-<account>-<region>`, the SSM parameters `/<name>/token` and `/<name>/image`, the role and
instance profile `<name>-ec2` (S3 on that bucket, `/<name>/*` parameters, pulls from that repository,
the SSM agent's own calls; not the managed policies, which read every parameter and repository), the ECR
repository, the security group `<name>` (80 and 443), an Elastic IP and, if the region has none, a
default VPC. A re-run pushes the new image and runs `deploy/aws/ec2/up.sh` on the instance over SSM,
which removes the old container before starting the new one.

Fixed monthly cost, us-east-1, Elastic IP ($3.65) and disk ($0.08/GB-month) included. Spot prices were
$0.0066–0.0096/h for t4g.small and $0.0029–0.0047/h for t4g.micro in Dec 2026; they move.

| | Memory | On-demand | Spot (`PGLITE_SPOT=1`) | Active tenants at once |
|---|---|---|---|---|
| t4g.small, 20GB (default) | 2GB | $17.50 | $10–12 | about 15 |
| t4g.micro, 20GB | 1GB | $11.40 | $7.50–9 | about 5 |
| t4g.micro, 8GB (`PGLITE_DISK_GB=8`) | 1GB | $10.40 | $6.50–8 | about 5 |

Usage on top: one S3 PUT per commit for the journal ($5 per million commits) and S3 storage
($0.023/GB, data is about 4× compressed). With the journal on, snapshots ship every 5 minutes instead
of every 2 seconds (`PGLITE_REPLICATION_DELAY_MS`, 3–4 PUTs each): the journal already holds every
commit, so snapshots only bound how much a new instance replays. A tenant with unshipped changes stays
open until its snapshot ships. Caddy compresses responses (`encode zstd gzip`), which cuts egress for
clients outside AWS by 2–4×.

Spot uses a persistent request that stops the instance on interruption. The disk and Elastic IP stay,
EC2 starts the same instance when capacity returns, and Docker brings the containers back; requests
fail until then. To delete a spot instance, cancel its spot request first, or EC2 launches a
replacement.

`PGLITE_JOURNAL=off bun run deploy:aws` drops the per-commit PUT; commits are then durable on the EBS
volume only, and snapshots still ship every few seconds.

Limits:
- One instance, no automatic replacement. If it dies, re-run the script: a new instance recovers each
  tenant from the bucket on its first request.
- The container gets the instance's memory minus 400MB, plus 2GB of swap. An open tenant takes about
  80–100MB. A tenant is closed after 60 s without requests (`PGLITE_TENANT_IDLE_MS`), shipping any
  changes not yet in a snapshot first, so the limit is on tenants active at once.
- Instance type, spot and disk size apply when the instance is launched. To change them, terminate the
  instance (cancel its spot request first) and re-run; tenants recover from the bucket.
- Standard CPU credits: sustained load above 20% of the two vCPUs is throttled instead of billed.

### One Fargate task (`bun run deploy:aws:fargate`)

```bash
bun run deploy:aws:fargate
bun run deploy:aws:fargate --dry-run                 # build the image, print the request, create nothing
```

`scripts/deploy-aws-fargate.sh` runs the root `Dockerfile` as one Fargate task (x86_64, 1 vCPU / 2GB,
override with `PGLITE_CPU` / `PGLITE_MEMORY`) through ECS Express Mode, which provisions the load
balancer and HTTPS endpoint, and replaces the task if it dies. It creates, if missing: the bucket, the
SSM parameter `/<name>/token`, the roles `<name>-infra`, `<name>-execution` and `<name>-task`, the ECR
repository, the `default` cluster and, if the region has none, a default VPC. About $65–70/month fixed
(task $36, load balancer $16–22, public IPv4 about $11), plus the same S3 costs. The service runs one
task. Express Mode deploys canary by default, which would run the old and new task side by side and
have them fence each other's tenants, so the script sets the service to a rolling deployment that
stops the old task first (`minimumHealthyPercent=0, maximumPercent=100`): each deploy has a short
outage instead. I haven't run this against Express Mode, so check the first deploy.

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
