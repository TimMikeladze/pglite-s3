#!/usr/bin/env bash
# Runs on the instance (first boot via user-data, redeploys via SSM): pulls the image, replaces
# the pglite container, keeps Caddy in front of it for HTTPS. Settings come from
# /opt/pglite/env (written by scripts/deploy-aws.sh); the token is read from SSM, never stored
# in user-data.
set -euo pipefail
[[ -f /opt/pglite/env ]] && . /opt/pglite/env

: "${NAME:?}" "${HOST:?}" "${IMAGE:?}"
CADDY_TLS=${CADDY_TLS:-ip}            # ip: Let's Encrypt IP certificate; domain: normal certificate; internal: local CA
DATA=${DATA:-/var/lib/pglite}
HTTP_PORT=${HTTP_PORT:-80}
HTTPS_PORT=${HTTPS_PORT:-443}
MEMORY=${MEMORY:-1600m}
CADDY_IMAGE=${CADDY_IMAGE:-caddy:2.11.9}  # IP certificates need a release after caddyserver/caddy#7399 (fixed Apr 2026)

if [[ -z ${PGLITE_TOKEN:-} ]]; then
  PGLITE_TOKEN=$(aws ssm get-parameter --with-decryption --name "/$NAME/token" --query Parameter.Value --output text)
fi
if [[ $IMAGE == *.dkr.ecr.* ]]; then
  region=${IMAGE#*.dkr.ecr.}; region=${region%%.*}
  aws ecr get-login-password --region "$region" | docker login --username AWS --password-stdin "${IMAGE%%/*}" >/dev/null
fi
[[ ${SKIP_PULL:-} == 1 ]] || docker pull -q "$IMAGE"

mkdir -p "$DATA/pglite" "$DATA/caddy"
chown 1000:1000 "$DATA/pglite" 2>/dev/null || true
docker network inspect pglite >/dev/null 2>&1 || docker network create pglite >/dev/null

# One writer per tenant: the old container is gone before the new one starts.
docker rm -f pglite >/dev/null 2>&1 || true
env_args=(-e PGLITE_TOKEN="$PGLITE_TOKEN" -e PGLITE_DATA_DIR=/data)
for v in PGLITE_JOURNAL S3_BUCKET S3_REGION S3_ENDPOINT S3_ACCESS_KEY_ID S3_SECRET_ACCESS_KEY PGLITE_TENANT_IDLE_MS PGLITE_EXTENSIONS PGLITE_REPLICATION_DELAY_MS; do
  [[ -n ${!v:-} ]] && env_args+=(-e "$v=${!v}")
done
docker run -d --name pglite --network pglite --restart unless-stopped --memory "$MEMORY" \
  "${env_args[@]}" -v "$DATA/pglite:/data" "$IMAGE" >/dev/null

case $CADDY_TLS in
  ip) tls=$'tls {\n    issuer acme {\n      profile shortlived\n    }\n  }' ;;
  internal) tls="tls internal" ;;
  *) tls="" ;;
esac
cat > "$DATA/Caddyfile" <<CADDY
{
  default_sni $HOST
}

$HOST {
  $tls
  # JSON rows compress about 4x: less egress for clients outside AWS.
  encode zstd gzip
  reverse_proxy pglite:8080
}
CADDY

if [[ $(docker inspect -f '{{.Config.Image}}' caddy 2>/dev/null) == "$CADDY_IMAGE" ]]; then
  docker exec caddy caddy reload --config /etc/caddy/Caddyfile >/dev/null
else
  docker rm -f caddy >/dev/null 2>&1 || true
  docker run -d --name caddy --network pglite --restart unless-stopped \
    -p "$HTTP_PORT:80" -p "$HTTPS_PORT:443" \
    -v "$DATA/Caddyfile:/etc/caddy/Caddyfile:ro" -v "$DATA/caddy:/data" "$CADDY_IMAGE" >/dev/null
fi
docker image prune -f >/dev/null
echo "up: $IMAGE behind https://$HOST"
