# D1 & D6 fix (Solution B): Multi-stage static netgo build with non-root Alpine runtime.
FROM golang:1.21-bookworm AS builder
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
ENV CGO_ENABLED=0 GOOS=linux GOARCH=amd64
RUN go build -tags "netgo,osusergo" -trimpath -ldflags="-s -w" -o /out/risk-engine ./cmd/risk-engine && \
    go build -tags "netgo,osusergo" -trimpath -ldflags="-s -w" -o /out/billing-ledger ./cmd/billing-ledger

FROM alpine:3.19
RUN addgroup -S -g 10002 pulsegate && adduser -S -u 10002 -G pulsegate pulsegate
WORKDIR /app
COPY --from=builder /out/risk-engine /app/risk-engine
COPY --from=builder /out/billing-ledger /app/billing-ledger
COPY migrations /app/migrations
RUN chmod -R a-w /app
USER 10002:10002
EXPOSE 8081 8082
ENTRYPOINT ["/app/risk-engine"]
