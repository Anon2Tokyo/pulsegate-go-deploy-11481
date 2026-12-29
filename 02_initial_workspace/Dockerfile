# BUG (D1 & D6): Builds with CGO_ENABLED=1 on Debian glibc, then copies into Alpine (musl)
# and runs as root without a read-only-safe runtime directory.
FROM golang:1.21-bookworm AS builder
WORKDIR /src
COPY . .
ENV CGO_ENABLED=1
RUN go build -o /out/risk-engine ./cmd/risk-engine && \
    go build -o /out/billing-ledger ./cmd/billing-ledger

FROM alpine:3.19
WORKDIR /app
COPY --from=builder /out/risk-engine /app/risk-engine
COPY --from=builder /out/billing-ledger /app/billing-ledger
COPY migrations /app/migrations
EXPOSE 8081 8082
ENTRYPOINT ["/app/risk-engine"]
