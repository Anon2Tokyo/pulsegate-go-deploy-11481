# D1 & D6 fix: Multi-stage static Go build (CGO_ENABLED=0) running as non-root user
# with read-only root filesystem compatibility and writable /tmp runtime dir.
FROM golang:1.21-bookworm AS builder
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
ENV CGO_ENABLED=0 GOOS=linux GOARCH=amd64
RUN go build -trimpath -ldflags="-s -w" -o /out/risk-engine ./cmd/risk-engine && \
    go build -trimpath -ldflags="-s -w" -o /out/billing-ledger ./cmd/billing-ledger

FROM alpine:3.19
RUN addgroup -S -g 10001 pulsegate && adduser -S -u 10001 -G pulsegate pulsegate
WORKDIR /app
COPY --from=builder /out/risk-engine /app/risk-engine
COPY --from=builder /out/billing-ledger /app/billing-ledger
COPY migrations /app/migrations
RUN chmod -R a-w /app
ENV PULSEGATE_RUNTIME_DIR=/tmp/pulsegate
USER 10001:10001
EXPOSE 8081 8082
ENTRYPOINT ["/app/risk-engine"]
