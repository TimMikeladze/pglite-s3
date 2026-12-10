#!/usr/bin/env bash
# Deploys the Worker in example/. Safe to re-run: creates the R2 bucket and PGLITE_TOKEN only if
# they are missing. Extra args go to `wrangler deploy` (e.g. --dry-run, --env staging).
#   bun run deploy
#   PGLITE_TOKEN=... bun run deploy    # set or rotate the token
set -euo pipefail
cd "$(dirname "$0")/.."

dry=0
env_args=()
prev=""
for a in "$@"; do
  [[ $a == --dry-run ]] && dry=1
  # `wrangler secret list` must look at the same environment's worker as the deploy.
  [[ $prev == --env || $prev == -e ]] && env_args=(--env "$a")
  [[ $a == --env=* ]] && env_args=(--env "${a#--env=}")
  prev=$a
done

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
else
  # Only a missing worker means "first deploy". Any other failure (network, auth) must not
  # generate a new token: that would replace the one every client uses.
  if listed=$(bunx wrangler secret list --name "$worker" ${env_args[@]+"${env_args[@]}"} 2>&1); then
    grep -q PGLITE_TOKEN <<<"$listed" || { new_token=$(openssl rand -hex 32); generated=1; }
  elif grep -qi "not found" <<<"$listed"; then
    new_token=$(openssl rand -hex 32)
    generated=1
  else
    echo "$listed"
    echo "could not list the worker's secrets; not touching PGLITE_TOKEN"
    exit 1
  fi
fi
if [[ -n $new_token ]]; then
  secrets=$(umask 077; mktemp)
  trap 'rm -f "$secrets"' EXIT
  TOKEN=$new_token bun -e 'console.log(JSON.stringify({ PGLITE_TOKEN: process.env.TOKEN }))' > "$secrets"
  secrets_args=(--secrets-file "$secrets")
fi

# ${a[@]+...}: macOS ships bash 3.2, where an empty array under `set -u` is an error.
bunx wrangler deploy ${secrets_args[@]+"${secrets_args[@]}"} "$@"

if [[ -n ${generated:-} ]]; then
  echo
  echo "PGLITE_TOKEN=$new_token"
  echo "Generated on first deploy and not stored anywhere else. Put it in your app's env."
fi
