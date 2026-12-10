#!/usr/bin/env bash
# Deploys the Bun host to one ARM EC2 instance (t4g.small by default) with Caddy in front for HTTPS.
# Safe to re-run: creates what is missing, then rolls out the new image over SSM.
#   bun run deploy:aws
#   PGLITE_DOMAIN=db.example.com bun run deploy:aws   # your own domain (A record -> the printed IP)
#   PGLITE_SPOT=1 PGLITE_INSTANCE_TYPE=t4g.micro bun run deploy:aws   # cheapest: spot, 1GB
#   bun run deploy:aws --dry-run                      # build the image, check the launch request, create nothing
#
# Without PGLITE_DOMAIN the endpoint is https://<elastic-ip> with a 6-day Let's Encrypt IP
# certificate that Caddy renews. Every commit is appended to S3 before it is acknowledged
# (PGLITE_JOURNAL=objects), so a lost instance or disk loses nothing: re-run this script.
set -euo pipefail
cd "$(dirname "$0")/.."

dry=0
for a in "$@"; do [[ $a == --dry-run ]] && dry=1; done

name=${PGLITE_NAME:-pglite-s3}
region=${AWS_REGION:-$(aws configure get region || true)}
region=${region:-us-east-1}
export AWS_REGION=$region AWS_PAGER=""
account=$(aws sts get-caller-identity --query Account --output text)
bucket=${PGLITE_BUCKET:-$name-$account-$region}
repo=$account.dkr.ecr.$region.amazonaws.com/$name
tag=$(git rev-parse --short HEAD)$(git diff --quiet -- src Dockerfile package.json || echo -dirty)-$(date +%s)
type=${PGLITE_INSTANCE_TYPE:-t4g.small}
journal=${PGLITE_JOURNAL:-objects}
[[ $journal == off ]] && journal=""
domain=${PGLITE_DOMAIN:-}
# With the journal, snapshots only bound recovery time: ship every 5 minutes, not every 2 seconds
# (3-4 PUTs each). Without it, snapshots are the off-box copy: keep the default.
ship_ms=${PGLITE_REPLICATION_DELAY_MS:-$([[ -n $journal ]] && echo 300000 || echo 2000)}

log() { printf '\n== %s\n' "$*"; }

# Write the token through a 0600 file, so it never appears in a process listing.
put_token() {
  local f; f=$(umask 077; mktemp)
  NAME="/$name/token" VALUE="$1" bun -e 'console.log(JSON.stringify({ Name: process.env.NAME, Value: process.env.VALUE, Type: "SecureString", Overwrite: true }))' > "$f"
  aws ssm put-parameter --cli-input-json "file://$f" >/dev/null
  rm -f "$f"
}

instance=$(aws ec2 describe-instances --filters Name=tag:Name,Values="$name" Name=instance-state-name,Values=pending,running,stopping,stopped \
  --query 'Reservations[0].Instances[0].InstanceId' --output text)
if [[ $instance != None ]]; then
  # Type, spot and disk are fixed at launch: size the container for the instance that exists.
  current=$(aws ec2 describe-instances --instance-ids "$instance" --query 'Reservations[0].Instances[0].InstanceType' --output text)
  if [[ -n ${PGLITE_INSTANCE_TYPE:-} && $PGLITE_INSTANCE_TYPE != "$current" ]] || [[ -n ${PGLITE_SPOT:-}${PGLITE_DISK_GB:-} ]]; then
    echo "note: $instance already exists ($current); PGLITE_INSTANCE_TYPE, PGLITE_SPOT and PGLITE_DISK_GB apply only to a new instance (terminate it first)"
  fi
  type=$current
fi

log "build $repo:$tag (arm64)"
docker buildx build --platform linux/arm64 -t "$repo:$tag" --load .

ami=$(aws ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64 --query Parameter.Value --output text)
launch_args=(
  --image-id "$ami" --instance-type "$type"
  --metadata-options "HttpTokens=required,HttpPutResponseHopLimit=2,HttpEndpoint=enabled"
  --credit-specification CpuCredits=standard
  --block-device-mappings "DeviceName=/dev/xvda,Ebs={VolumeSize=${PGLITE_DISK_GB:-20},VolumeType=gp3,DeleteOnTermination=true}"
)
spot=${PGLITE_SPOT:-}
if [[ $spot == 1 ]]; then
  # Persistent request, stop on interruption: the disk and Elastic IP stay, and EC2 starts the
  # same instance again when capacity returns. Docker restarts both containers on boot.
  launch_args+=(--instance-market-options 'MarketType=spot,SpotOptions={SpotInstanceType=persistent,InstanceInterruptionBehavior=stop}')
fi
# Leave about 400MB for the OS, Docker and Caddy; the rest goes to the pglite container.
mem_mib=$(aws ec2 describe-instance-types --instance-types "$type" --query 'InstanceTypes[0].MemoryInfo.SizeInMiB' --output text)
container_mem=$(( mem_mib - 400 ))m

if (( dry )); then
  log "dry run: launch request (nothing created)"
  out=$(aws ec2 run-instances --dry-run "${launch_args[@]}" 2>&1 || true)
  echo "$out"
  [[ $out == *DryRunOperation* ]] && exit 0
  # The real run creates the default VPC first; the dry run can't launch without one.
  [[ $out == *VPCIdNotSpecified* ]] && { echo "(no default VPC yet: the real run creates one)"; exit 0; }
  exit 1
fi

log "bucket s3://$bucket"
if ! aws s3api head-bucket --bucket "$bucket" 2>/dev/null; then
  if [[ $region == us-east-1 ]]; then aws s3api create-bucket --bucket "$bucket" >/dev/null
  else aws s3api create-bucket --bucket "$bucket" --create-bucket-configuration "LocationConstraint=$region" >/dev/null; fi
fi

log "token (SSM /$name/token)"
generated=""
if [[ -n ${PGLITE_TOKEN:-} ]]; then
  put_token "$PGLITE_TOKEN"
elif ! aws ssm get-parameter --name "/$name/token" >/dev/null 2>&1; then
  generated=$(openssl rand -hex 32)
  put_token "$generated"
fi

log "push image"
aws ecr describe-repositories --repository-names "$name" >/dev/null 2>&1 ||
  aws ecr create-repository --repository-name "$name" >/dev/null
aws ecr get-login-password | docker login --username AWS --password-stdin "${repo%%/*}" >/dev/null
docker push -q "$repo:$tag"

log "IAM role $name-ec2"
role=$name-ec2
if ! aws iam get-role --role-name "$role" >/dev/null 2>&1; then
  aws iam create-role --role-name "$role" --assume-role-policy-document \
    '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}' >/dev/null
fi
# Scoped by hand instead of AmazonSSMManagedInstanceCore and AmazonEC2ContainerRegistryReadOnly,
# which allow reading every SSM parameter and every ECR repository in the account. Both
# containers can reach these credentials through the instance metadata service.
for managed in AmazonSSMManagedInstanceCore AmazonEC2ContainerRegistryReadOnly; do
  aws iam detach-role-policy --role-name "$role" --policy-arn "arn:aws:iam::aws:policy/$managed" 2>/dev/null || true
done
aws iam put-role-policy --role-name "$role" --policy-name pglite --policy-document "$(cat <<JSON
{"Version":"2012-10-17","Statement":[
  {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject"],"Resource":"arn:aws:s3:::$bucket/*"},
  {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::$bucket"},
  {"Effect":"Allow","Action":"ssm:GetParameter","Resource":"arn:aws:ssm:$region:$account:parameter/$name/*"},
  {"Effect":"Allow","Action":"ecr:GetAuthorizationToken","Resource":"*"},
  {"Effect":"Allow","Action":["ecr:BatchGetImage","ecr:GetDownloadUrlForLayer","ecr:BatchCheckLayerAvailability"],"Resource":"arn:aws:ecr:$region:$account:repository/$name"},
  {"Effect":"Allow","Action":["ssm:UpdateInstanceInformation","ssm:ListInstanceAssociations","ssm:DescribeAssociation","ssm:UpdateInstanceAssociationStatus","ssm:GetDocument","ssm:DescribeDocument","ssmmessages:CreateControlChannel","ssmmessages:CreateDataChannel","ssmmessages:OpenControlChannel","ssmmessages:OpenDataChannel","ec2messages:AcknowledgeMessage","ec2messages:DeleteMessage","ec2messages:FailMessage","ec2messages:GetEndpoint","ec2messages:GetMessages","ec2messages:SendReply"],"Resource":"*"}
]}
JSON
)"
if ! aws iam get-instance-profile --instance-profile-name "$role" >/dev/null 2>&1; then
  aws iam create-instance-profile --instance-profile-name "$role" >/dev/null
  aws iam add-role-to-instance-profile --instance-profile-name "$role" --role-name "$role"
fi

log "network"
vpc=$(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
if [[ $vpc == None ]]; then
  vpc=$(aws ec2 create-default-vpc --query Vpc.VpcId --output text)
fi
sg=$(aws ec2 describe-security-groups --filters Name=vpc-id,Values="$vpc" Name=group-name,Values="$name" --query 'SecurityGroups[0].GroupId' --output text)
if [[ $sg == None ]]; then
  sg=$(aws ec2 create-security-group --vpc-id "$vpc" --group-name "$name" --description "$name: HTTP and HTTPS" --query GroupId --output text)
  for port in 80 443; do
    aws ec2 authorize-security-group-ingress --group-id "$sg" --ip-permissions \
      "IpProtocol=tcp,FromPort=$port,ToPort=$port,IpRanges=[{CidrIp=0.0.0.0/0}],Ipv6Ranges=[{CidrIpv6=::/0}]" >/dev/null
  done
fi
alloc=$(aws ec2 describe-addresses --filters Name=tag:Name,Values="$name" --query 'Addresses[0].AllocationId' --output text)
if [[ $alloc == None ]]; then
  alloc=$(aws ec2 allocate-address --domain vpc --tag-specifications "ResourceType=elastic-ip,Tags=[{Key=Name,Value=$name}]" --query AllocationId --output text)
fi
ip=$(aws ec2 describe-addresses --allocation-ids "$alloc" --query 'Addresses[0].PublicIp' --output text)
host=${domain:-$ip}
[[ -n $domain ]] && echo "Point an A record for $domain at $ip (Caddy needs it to get a certificate)."

aws ssm put-parameter --name "/$name/image" --type String --value "$repo:$tag" --overwrite >/dev/null
envfile=$(cat <<ENV
NAME=$name
HOST=$host
IMAGE=$repo:$tag
CADDY_TLS=$([[ -n $domain ]] && echo domain || echo ip)
S3_BUCKET=$bucket
S3_REGION=$region
PGLITE_JOURNAL=$journal
PGLITE_REPLICATION_DELAY_MS=$ship_ms
MEMORY=$container_mem
ENV
)
up=$(base64 < deploy/aws/ec2/up.sh | tr -d '\n')
env64=$(printf '%s\n' "$envfile" | base64 | tr -d '\n')
install="mkdir -p /opt/pglite && echo $env64 | base64 -d > /opt/pglite/env && echo $up | base64 -d > /opt/pglite/up.sh && chmod +x /opt/pglite/up.sh && /opt/pglite/up.sh"

if [[ $instance == None ]]; then
  log "launch $type"
  userdata=$(mktemp); trap 'rm -f "$userdata" "$userdata.err"' EXIT
  cat > "$userdata" <<UD
#!/bin/bash
set -euxo pipefail
dnf install -y docker
systemctl enable --now docker
# Swap absorbs a burst of tenants opening at once instead of the OOM killer.
if [[ ! -f /swapfile ]]; then fallocate -l 2G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile && echo '/swapfile none swap sw 0 0' >> /etc/fstab; fi
$install
UD
  for attempt in 1 2 3 4 5 6; do
    # A new instance profile takes a few seconds before EC2 accepts it.
    if instance=$(aws ec2 run-instances "${launch_args[@]}" --security-group-ids "$sg" \
        --iam-instance-profile Name="$role" --user-data "file://$userdata" \
        --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=$name}]" \
        --query 'Instances[0].InstanceId' --output text 2>"$userdata.err"); then break; fi
    grep -q "Invalid IAM Instance Profile" "$userdata.err" || { cat "$userdata.err"; exit 1; }
    sleep 10
  done
  aws ec2 wait instance-running --instance-ids "$instance"
  aws ec2 associate-address --allocation-id "$alloc" --instance-id "$instance" >/dev/null
else
  log "redeploy to $instance"
  state=$(aws ec2 describe-instances --instance-ids "$instance" --query 'Reservations[0].Instances[0].[State.Name,InstanceLifecycle]' --output text)
  if [[ $state != running* ]]; then
    if [[ $state == *spot* ]]; then
      # An interrupted spot instance can't be started by hand; EC2 starts it when capacity returns.
      echo "$instance is a stopped spot instance ($state); waiting for EC2 to start it"
    else
      aws ec2 start-instances --instance-ids "$instance" >/dev/null
    fi
    aws ec2 wait instance-running --instance-ids "$instance"
  fi
  aws ec2 associate-address --allocation-id "$alloc" --instance-id "$instance" >/dev/null
  # After a start, the SSM agent needs a moment to register before it accepts commands.
  for _ in $(seq 1 60); do
    [[ $(aws ssm describe-instance-information --filters "Key=InstanceIds,Values=$instance" \
      --query 'InstanceInformationList[0].PingStatus' --output text) == Online ]] && break
    sleep 5
  done
  cmd=$(aws ssm send-command --instance-ids "$instance" --document-name AWS-RunShellScript \
    --parameters "$(bun -e 'console.log(JSON.stringify({ commands: [process.argv[1]] }))' "$install")" \
    --query Command.CommandId --output text)
  status=Pending
  for _ in $(seq 1 120); do
    status=$(aws ssm get-command-invocation --command-id "$cmd" --instance-id "$instance" --query Status --output text 2>/dev/null || echo Pending)
    [[ $status == Pending || $status == InProgress || $status == Delayed ]] || break
    sleep 5
  done
  aws ssm get-command-invocation --command-id "$cmd" --instance-id "$instance" \
    --query '[StandardOutputContent,StandardErrorContent]' --output text
  [[ $status == Success ]] || { echo "redeploy failed on $instance: $status"; exit 1; }
fi

log "waiting for https://$host (first boot installs Docker and gets a certificate)"
for _ in $(seq 1 60); do
  curl -sf -m 5 "https://$host/healthz" >/dev/null 2>&1 && break
  sleep 10
done
if ! curl -sf -m 5 "https://$host/healthz" >/dev/null 2>&1; then
  echo "https://$host/healthz is not answering. Last console output:"
  aws ec2 get-console-output --instance-id "$instance" --latest --query Output --output text | tail -40
  exit 1
fi

echo
echo "PGLITE_URL=https://$host"
if [[ -n $generated ]]; then
  echo "PGLITE_TOKEN=$generated"
  echo "Generated on first deploy, stored in SSM /$name/token. Put both in your app's env."
fi
