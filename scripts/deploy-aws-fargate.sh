#!/usr/bin/env bash
# Deploys the Bun host (root Dockerfile) as one Fargate task behind a load balancer, using
# ECS Express Mode. Safe to re-run: creates what is missing, then rolls out the new image.
#   bun run deploy:aws:fargate
#   AWS_REGION=eu-west-1 PGLITE_NAME=pglite-staging bun run deploy:aws:fargate
#   bun run deploy:aws:fargate --dry-run    # build the image and print the service request, create nothing
#
# Every commit is appended to S3 before it is acknowledged (PGLITE_JOURNAL=objects), so the task
# needs no durable disk; a replaced task recovers each tenant from the bucket on first request.
set -euo pipefail
cd "$(dirname "$0")/.."

dry=0
for a in "$@"; do [[ $a == --dry-run ]] && dry=1; done

name=${PGLITE_NAME:-pglite-s3}
region=${AWS_REGION:-$(aws configure get region || true)}
region=${region:-us-east-1}
account=$(aws sts get-caller-identity --query Account --output text)
bucket=${PGLITE_BUCKET:-$name-$account-$region}
repo=$account.dkr.ecr.$region.amazonaws.com/$name
tag=$(git rev-parse --short HEAD)$(git diff --quiet -- src Dockerfile package.json || echo -dirty)-$(date +%s)
param=/$name/token
cpu=${PGLITE_CPU:-1024}
memory=${PGLITE_MEMORY:-2048}
export AWS_REGION=$region AWS_PAGER=""

log() { printf '\n== %s\n' "$*"; }

# Write the token through a 0600 file, so it never appears in a process listing.
put_token() {
  local f; f=$(umask 077; mktemp)
  NAME="$param" VALUE="$1" bun -e 'console.log(JSON.stringify({ Name: process.env.NAME, Value: process.env.VALUE, Type: "SecureString", Overwrite: true }))' > "$f"
  aws ssm put-parameter --cli-input-json "file://$f" >/dev/null
  rm -f "$f"
}

# Express Mode deploys canary by default: old and new task run side by side for minutes, and two
# hosts serving one tenant fence each other. Stop the old task before starting the new one.
one_at_a_time() {
  aws ecs update-service --cluster default --service "$name" \
    --deployment-configuration 'strategy=ROLLING,minimumHealthyPercent=0,maximumPercent=100' >/dev/null
}

# Fargate in Express Mode runs x86_64.
log "build $repo:$tag"
docker buildx build --platform linux/amd64 -t "$repo:$tag" --load .

role_arn() { echo "arn:aws:iam::$account:role/$1"; }
ecs_trust='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ecs-tasks.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
infra_trust='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ecs.amazonaws.com"},"Action":"sts:AssumeRole"}]}'

request() {
  cat <<JSON
{
  "serviceName": "$name",
  "cluster": "default",
  "infrastructureRoleArn": "$(role_arn "$name-infra")",
  "executionRoleArn": "$(role_arn "$name-execution")",
  "taskRoleArn": "$(role_arn "$name-task")",
  "healthCheckPath": "/healthz",
  "cpu": "$cpu",
  "memory": "$memory",
  "primaryContainer": {
    "image": "$repo:$tag",
    "containerPort": 8080,
    "environment": [
      { "name": "PGLITE_JOURNAL", "value": "objects" },
      { "name": "PGLITE_REPLICATION_DELAY_MS", "value": "${PGLITE_REPLICATION_DELAY_MS:-300000}" },
      { "name": "S3_BUCKET", "value": "$bucket" },
      { "name": "S3_REGION", "value": "$region" },
      { "name": "PGLITE_DATA_DIR", "value": "/data" }
    ],
    "secrets": [{ "name": "PGLITE_TOKEN", "valueFrom": "arn:aws:ssm:$region:$account:parameter$param" }]
  },
  "scalingTarget": { "minTaskCount": 1, "maxTaskCount": 1 }
}
JSON
}

if (( dry )); then
  log "dry run: service request (nothing created)"
  request
  exit 0
fi

log "bucket s3://$bucket"
if ! aws s3api head-bucket --bucket "$bucket" 2>/dev/null; then
  if [[ $region == us-east-1 ]]; then aws s3api create-bucket --bucket "$bucket" >/dev/null
  else aws s3api create-bucket --bucket "$bucket" --create-bucket-configuration "LocationConstraint=$region" >/dev/null; fi
fi

log "token (SSM $param)"
generated=""
if [[ -n ${PGLITE_TOKEN:-} ]]; then
  put_token "$PGLITE_TOKEN"
elif ! aws ssm get-parameter --name "$param" >/dev/null 2>&1; then
  generated=$(openssl rand -hex 32)
  put_token "$generated"
fi

log "IAM roles"
ensure_role() { # name trust
  aws iam get-role --role-name "$1" >/dev/null 2>&1 || {
    aws iam create-role --role-name "$1" --assume-role-policy-document "$2" >/dev/null
    created_role=1
  }
}
created_role=""
ensure_role "$name-infra" "$infra_trust"
aws iam attach-role-policy --role-name "$name-infra" \
  --policy-arn arn:aws:iam::aws:policy/service-role/AmazonECSInfrastructureRoleforExpressGatewayServices
ensure_role "$name-execution" "$ecs_trust"
aws iam attach-role-policy --role-name "$name-execution" \
  --policy-arn arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy
aws iam put-role-policy --role-name "$name-execution" --policy-name token --policy-document \
  "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"ssm:GetParameters\",\"Resource\":\"arn:aws:ssm:$region:$account:parameter$param\"}]}"
ensure_role "$name-task" "$ecs_trust"
aws iam put-role-policy --role-name "$name-task" --policy-name bucket --policy-document \
  "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\",\"s3:PutObject\",\"s3:DeleteObject\"],\"Resource\":\"arn:aws:s3:::$bucket/*\"},{\"Effect\":\"Allow\",\"Action\":\"s3:ListBucket\",\"Resource\":\"arn:aws:s3:::$bucket\"}]}"
# New roles take a few seconds before ECS can assume them.
[[ -n $created_role ]] && sleep 15

log "network"
if [[ -z $(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text | grep -v None) ]]; then
  # Express Mode places the service in the default VPC.
  aws ec2 create-default-vpc >/dev/null
fi
aws ecs create-cluster --cluster-name default >/dev/null

log "push image"
aws ecr describe-repositories --repository-names "$name" >/dev/null 2>&1 ||
  aws ecr create-repository --repository-name "$name" >/dev/null
aws ecr get-login-password | docker login --username AWS --password-stdin "${repo%%/*}" >/dev/null
docker push -q "$repo:$tag"

service_arn="arn:aws:ecs:$region:$account:service/default/$name"
req=$(mktemp); trap 'rm -f "$req"' EXIT
if aws ecs describe-express-gateway-service --service-arn "$service_arn" --query 'service.status.statusCode' --output text 2>/dev/null | grep -qv INACTIVE; then
  log "update service $name"
  one_at_a_time
  request | bun -e '
    const r = JSON.parse(await Bun.stdin.text());
    for (const k of ["serviceName", "cluster", "infrastructureRoleArn"]) delete r[k];
    console.log(JSON.stringify({ serviceArn: process.argv[1], ...r }));' "$service_arn" > "$req"
  aws ecs update-express-gateway-service --cli-input-json "file://$req" >/dev/null
else
  log "create service $name"
  request > "$req"
  aws ecs create-express-gateway-service --cli-input-json "file://$req" >/dev/null
  one_at_a_time
fi

log "waiting for the service (a first deploy provisions a load balancer)"
url=""
for _ in $(seq 1 90); do
  url=$(aws ecs describe-express-gateway-service --service-arn "$service_arn" \
    --query 'service.activeConfigurations[0].ingressPaths[0].endpoint' --output text 2>/dev/null || true)
  if [[ -n $url && $url != None ]]; then
    [[ $url == http* ]] || url="https://$url"
    curl -sf "$url/healthz" >/dev/null 2>&1 && break
  fi
  sleep 10
done
if ! curl -sf "$url/healthz" >/dev/null 2>&1; then
  echo "${url:-the service} is not answering /healthz after 15 minutes; check the service in the ECS console"
  exit 1
fi

echo
echo "PGLITE_URL=$url"
if [[ -n $generated ]]; then
  echo "PGLITE_TOKEN=$generated"
  echo "Generated on first deploy, stored in SSM $param. Put both in your app's env."
fi
