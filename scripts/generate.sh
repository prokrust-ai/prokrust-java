#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

# The immutable Buf commit and matching Git release are recorded in sdk.lock.json.
schema=$(jq -er '.control.module + ":" + .control.commit' sdk.lock.json)
[ "$(buf --version)" = 1.76.0 ] && [ "$(protoc --version)" = 'libprotoc 37.0' ] || {
  echo 'Install Buf 1.76.0 and protoc 37.0 first.' >&2
  exit 1
}

python3 -B scripts/generate_models.py "$@"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
buf generate "$schema" --template buf.gen.yaml -o "$tmp"
dest=src/main/java/ai/prokrust/api
case "${1:-}" in
  --check) diff -ru "$dest" "$tmp/ai/prokrust/api" ;;
  '') mkdir -p "$dest"; cp -R "$tmp/ai/prokrust/api/." "$dest/" ;;
  *) echo 'usage: scripts/generate.sh [--check]' >&2; exit 2 ;;
esac
