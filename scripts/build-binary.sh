#!/usr/bin/env sh
# Static Go build used by Makefile/CI. CGO is disabled by default so the
# resulting binaries run on musl (Alpine) and glibc hosts for both amd64 and arm64.
set -eu

cd "$(dirname "$0")/.."

GOOS="${GOOS:-$(go env GOOS)}"
GOARCH="${GOARCH:-$(go env GOARCH)}"
CGO_ENABLED="${CGO_ENABLED:-0}"
OUTPUT="${1:-axonhub}"
LDFLAGS="${LDFLAGS:--s -w}"
TAGS="${TAGS:-nomsgpack}"

echo "Building $OUTPUT (GOOS=$GOOS GOARCH=$GOARCH CGO_ENABLED=$CGO_ENABLED)..."
CGO_ENABLED="$CGO_ENABLED" GOOS="$GOOS" GOARCH="$GOARCH" go build \
  -ldflags "$LDFLAGS" -tags "$TAGS" -o "$OUTPUT" ./cmd/axonhub
