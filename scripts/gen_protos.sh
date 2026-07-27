#!/usr/bin/env bash
set -euo pipefail

API_TAG="v1.63.4"
API_CLOUD_TAG="v0.19.0"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="$ROOT/apps/temporal_proto/lib"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

# api-cloud exports an older copy of temporal/api, so keep the exports separate
# and give the requested server API tree import precedence.
echo "==> exporting temporalio/api $API_TAG"
buf export "https://github.com/temporalio/api.git#tag=$API_TAG" -o "$WORK/api"
echo "==> exporting temporalio/api-cloud $API_CLOUD_TAG"
buf export "https://github.com/temporalio/api-cloud.git#tag=$API_CLOUD_TAG" -o "$WORK/cloud"

mapfile -t SOURCES < <(
  cd "$WORK/api" && find temporal -name '*.proto' | sort
)
mapfile -t CLOUD_SOURCES < <(
  cd "$WORK/cloud" && find temporal/api/cloud -name '*.proto' | sort
)
SOURCES+=("${CLOUD_SOURCES[@]}")

echo "==> generating ${#SOURCES[@]} protos"
mkdir -p "$WORK/stage"
protoc -I "$WORK/api" -I "$WORK/cloud" \
  --elixir_out=plugins=grpc:"$WORK/stage" "${SOURCES[@]}"

# protoc-gen-elixir 0.17.0 prefixes source paths with the package path.
echo "==> flattening output"
cd "$WORK/stage"
mkdir -p "$WORK/flat"
while IFS= read -r generated; do
  destination="$WORK/flat/temporal/${generated##*/temporal/}"
  mkdir -p "$(dirname "$destination")"
  mv "$generated" "$destination"
done < <(find . -name '*.pb.ex')

echo "==> writing to $OUT/temporal"
rm -rf "${OUT:?}/temporal"
mv "$WORK/flat/temporal" "$OUT/temporal"

cd "$ROOT"
mix format "apps/temporal_proto/lib/temporal/**/*.ex"
