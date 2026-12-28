#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD
(cd sdk && bun install --frozen-lockfile && bun run typecheck && bun test && bun run build)
(cd runtime && bun install --frozen-lockfile && bun run typecheck && bun test && bun run check)
node runtime/scripts/smoke-self-host.mjs
node runtime/scripts/smoke-functions.mjs
consumer=$(mktemp -d)
trap 'rm -rf -- "$consumer"' EXIT
(cd sdk && bun pm pack --ignore-scripts --filename "$consumer/andromedus.tgz" --quiet)
node scripts/test-onboarding.mjs --packed "$consumer/andromedus.tgz" --templates
node sdk/examples/agent-benchmark.mjs --packed "$consumer/andromedus.tgz" --trials 2
cd "$consumer"
echo '{"private":true,"dependencies":{"andromedus":"file:./andromedus.tgz","pg":"8.23.1"}}' >package.json
bun install --ignore-scripts
node "$root/runtime/scripts/smoke-managed-scopes.mjs"
if [[ -n ${TEST_PG_URL:-} ]]; then
  node "$root/runtime/scripts/smoke-scoped.mjs"
fi
