#!/usr/bin/env bash
# Deploys the Worker in example/. Safe to re-run: creates the R2 bucket and PGLITE_TOKEN only if
# they are missing. Extra args go to `wrangler deploy` (e.g. --dry-run, --env staging).
#   bun run deploy
#   PGLITE_TOKEN=... bun run deploy    # set or rotate the token
set -euo pipefail
cd "$(dirname "$0")/.."

dry=0
for a in "$@"; do [[ $a == --dry-run ]] && dry=1; done

bun run build:wasm
cd example

bucket=$(sed -n 's/.*"bucket_name": *"\([^"]*\)".*/\1/p' wrangler.jsonc | head -1)
worker=$(sed -n 's/^ *"name": *"\([^"]*\)".*/\1/p' wrangler.jsonc | head -1)

if (( dry )); then
  exec bunx wrangler deploy "$@"
fi

bunx wrangler whoami >/dev/null 2>&1 || bunx wrangler login

if [[ -n $bucket ]] && ! bunx wrangler r2 bucket info "$bucket" >/dev/null 2>&1; then
  bunx wrangler r2 bucket create "$bucket"
fi

secrets_args=()
new_token=""
if [[ -n ${PGLITE_TOKEN:-} ]]; then
  new_token=$PGLITE_TOKEN
elif ! bunx wrangler secret list --name "$worker" 2>/dev/null | grep -q PGLITE_TOKEN; then
  new_token=$(openssl rand -hex 32)
  generated=1
fi
if [[ -n $new_token ]]; then
  secrets=$(mktemp)
  trap 'rm -f "$secrets"' EXIT
  printf '{"PGLITE_TOKEN":"%s"}' "$new_token" > "$secrets"
  secrets_args=(--secrets-file "$secrets")
fi

bunx wrangler deploy "${secrets_args[@]}" "$@"

if [[ -n ${generated:-} ]]; then
  echo
  echo "PGLITE_TOKEN=$new_token"
  echo "Generated on first deploy and not stored anywhere else. Put it in your app's env."
fi
