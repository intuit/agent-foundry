#!/usr/bin/env bash
# Run the release checks against a disposable PostgreSQL server on loopback.
set -euo pipefail
cd "$(dirname "$0")/.."

# Check formatting
cargo fmt --all --check

# Build
cargo build --locked --workspace

# Lint
cargo clippy --locked --workspace --all-targets -- -D warnings

# Check dependency sources and license declarations
packages=$(mktemp)
cleanup() {
  rm -f "$packages"
  if [[ -n "$db" ]]; then
    docker stop --time 2 "$db" >/dev/null
  fi
}
db=''
trap cleanup EXIT
cargo metadata --locked --format-version 1 --all-features > "$packages"
jq -e 'all(.packages[];
  (.license | length > 0) and
  (if .source == null then .license == "Apache-2.0"
   else .source == "registry+https://github.com/rust-lang/crates.io-index" end)
)' "$packages"

# Test with disposable PostgreSQL
db=$(docker run -d --rm -e POSTGRES_HOST_AUTH_METHOD=trust -p 127.0.0.1::5432 postgres:16-alpine)
port=$(docker port "$db" 5432/tcp | cut -d: -f2)
for attempt in {1..60}; do
  if docker exec "$db" pg_isready -q -h 127.0.0.1 -U postgres; then break; fi
  sleep 1
done
docker exec "$db" pg_isready -h 127.0.0.1 -U postgres
export FOUNDRY_TEST_POSTGRES="postgres://postgres@127.0.0.1:$port/postgres"
cargo test --locked --workspace
