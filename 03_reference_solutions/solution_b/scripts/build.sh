#!/bin/sh
set -eu

OUT_DIR="${1:-./bin}"
mkdir -p "$OUT_DIR"

# D1 fix (Solution B): Pure static build with netgo/osusergo tags and CGO_ENABLED=0.
export CGO_ENABLED=0
export GOOS="${GOOS:-linux}"
export GOARCH="${GOARCH:-amd64}"

go build -tags "netgo,osusergo" -trimpath -ldflags="-s -w -extldflags '-static'" -o "$OUT_DIR/risk-engine" ./cmd/risk-engine
go build -tags "netgo,osusergo" -trimpath -ldflags="-s -w -extldflags '-static'" -o "$OUT_DIR/billing-ledger" ./cmd/billing-ledger
