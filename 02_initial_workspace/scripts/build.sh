#!/bin/sh
set -eu

OUT_DIR="${1:-./bin}"
mkdir -p "$OUT_DIR"

# BUG (D1): Forces CGO_ENABLED=1, producing glibc dynamically linked binaries
# that crash in minimal/distroless/alpine runtime images.
export CGO_ENABLED=1
go build -o "$OUT_DIR/risk-engine" ./cmd/risk-engine
go build -o "$OUT_DIR/billing-ledger" ./cmd/billing-ledger
