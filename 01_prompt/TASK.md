# PulseGate — Go Microservices Production Deployment Troubleshooting Benchmark

## 1. Background & Architecture

**PulseGate** is a real-time risk control and idempotent billing microservices cluster written in pure Go (zero external Go module dependencies) backed by **PostgreSQL 15**, **Redis 7**, and an **Nginx 1.22** API gateway:

- **Nginx Gateway (`deploy/nginx/nginx.conf.tmpl`; optional container config `deploy/nginx/nginx.docker.conf`)**: Routes `/api/v1/risk/*` across two `risk-engine` replicas and `/api/v1/billing/*` to `billing-ledger`, exposing `/healthz`.
- **`risk-engine` (`cmd/risk-engine`)**: Connects to Redis for sliding-window rate checks and evaluates transaction risk (`POST /api/v1/risk/evaluate`, `POST /api/v1/risk/reset`, `GET /healthz`, `GET /readyz`).
- **`billing-ledger` (`cmd/billing-ledger`)**: Runs SQL schema migrations (`migrations/001_init.sql`, `migrations/002_audit_index.sql`) against PostgreSQL, calls `risk-engine`, and atomically records idempotent charges (`POST /api/v1/billing/charge`, `GET /api/v1/billing/accounts/{account_id}`, `POST /api/v1/billing/reset`, `GET /healthz`, `GET /readyz`).

## 2. Production Deployment Defects to Diagnose & Fix (D1–D6)

Starting from `02_initial_workspace/`, diagnose and fix all **6 production deployment defects** while preserving all existing API contracts:

1. **D1 — CGO / glibc Dynamic Linkage Crash**:
   - **Symptom**: `scripts/build.sh` and `Dockerfile` build with `CGO_ENABLED=1` and `internal/sysinfo` links glibc via CGO, producing dynamically linked ELF binaries (`PT_INTERP` + `libc.so.6`) that fail to execute in minimal Alpine/distroless/scratch images.
   - **Requirement**: Remove unnecessary CGO usage and build pure static Linux ELF binaries (`CGO_ENABLED=0`, zero `PT_INTERP`, zero `libc.so` linkage) in both `scripts/build.sh` and multi-stage `Dockerfile`.

2. **D2 — Nginx Upstream Keepalive & Rolling-Restart 502**:
   - **Symptom**: `deploy/nginx/nginx.conf.tmpl` disables `proxy_next_upstream`, omits `keepalive` pools, HTTP/1.1 keepalive headers, and passive health checks (`max_fails`/`fail_timeout`). When one `risk-engine` replica terminates abruptly (`SIGKILL`) during active `POST /api/v1/risk/evaluate` traffic, clients receive `502 Bad Gateway`.
   - **Requirement**: Configure HTTP/1.1 upstream keepalive pools, `max_fails`/`fail_timeout`, and `proxy_next_upstream` (including `non_idempotent` retry for `POST` failover) so abruptly killing one `risk-engine` instance yields **0% 502 errors** and seamless failover to the healthy replica.

3. **D3 — Cold-Start & Multi-Replica Migration Race**:
   - **Symptom**: `billing-ledger` exits immediately if PostgreSQL is not yet accepting connections, and executes non-idempotent DDL (`CREATE TABLE`, `CREATE INDEX` without `IF NOT EXISTS` or concurrency control). Starting 3 replicas concurrently against a fresh delayed PostgreSQL instance causes DDL collisions and crash loops.
   - **Requirement**: Add bounded startup backoff waiting for PostgreSQL readiness, make all SQL migrations idempotent, and coordinate concurrent schema migrations across replicas (e.g., via PostgreSQL advisory lock or transactional table lock + `schema_migrations` tracking) so all replicas become `/readyz` `200 OK`.

4. **D4 — `SIGTERM` Graceful Shutdown Drops In-Flight Requests**:
   - **Symptom**: Both services call `http.ListenAndServe` directly without handling `SIGTERM`/`SIGINT`. Sending `SIGTERM` while 600ms billing requests are in flight drops active connections, loses PostgreSQL writes, and exits with non-zero signal status.
   - **Requirement**: Intercept `SIGTERM`/`SIGINT`, immediately transition `/readyz` to non-200 (`503`), call `http.Server.Shutdown(ctx)` to drain all in-flight requests to completion (100% HTTP 200 and persisted in PostgreSQL), close pools cleanly, and exit with status `0`.

5. **D5 — Connection Pool Leaks & `ulimit -n` Exhaustion**:
   - **Symptom**: `pgwire.Pool` and `rediswire.Pool` open unbounded sockets without pooling/closing, and `billing-ledger` allocates a fresh `http.Client` per request without closing `resp.Body`. Under `RLIMIT_NOFILE=64` (`ulimit -n 64`), concurrent load quickly exhausts file descriptors.
   - **Requirement**: Implement bounded, reusable PostgreSQL and Redis connection pools, reuse a single pooled `http.Client`/`http.Transport`, and always drain and close HTTP response bodies. All 80 concurrent cross-service charges must succeed (`200 OK`) under `RLIMIT_NOFILE=64` with bounded open FDs (`< 55`).

6. **D6 — Non-Root Read-Only Filesystem Write Failure**:
   - **Symptom**: Both services write PID files and audit logs directly into `./` (the application working directory). Running as a non-root user with the application directory mounted read-only (`chmod -R a-w` / Docker `read_only: true`) crashes startup and request handling.
   - **Requirement**: Never write to the application/code directory. Direct any PID or runtime audit files exclusively to `PULSEGATE_RUNTIME_DIR` (falling back to `os.TempDir()`) or structured stdout JSON logging. Update `Dockerfile` to run as a non-root `USER` and `docker-compose.yml` to enforce `read_only: true`, `tmpfs`, and `service_healthy` dependencies.

## 3. Public Interface Contracts

- **Build Entrypoint**: `sh scripts/build.sh <out_dir>` must produce executable `<out_dir>/risk-engine` and `<out_dir>/billing-ledger`.
- **Environment Variables**:
  - `risk-engine`: `RISK_PORT`, `REDIS_ADDR`, `INSTANCE_ID`, `RISK_RATE_LIMIT`, `PULSEGATE_RUNTIME_DIR`.
  - `billing-ledger`: `BILLING_PORT`, `RISK_ENGINE_URL`, `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`, `MIGRATIONS_DIR`, `INSTANCE_ID`, `PULSEGATE_RUNTIME_DIR`.
- **Nginx Template Placeholders (`deploy/nginx/nginx.conf.tmpl`)**: `__RUN_DIR__`, `__LISTEN_ADDR__`, `__RISK_UPSTREAM_1__`, `__RISK_UPSTREAM_2__`, `__BILLING_UPSTREAM__`.
- **HTTP Endpoints**:
  - `GET /healthz` -> `200 OK`
  - `GET /readyz` -> `200 OK` when ready; `503 Service Unavailable` when draining or local dependency unavailable (`risk-engine` checks Redis; `billing-ledger` checks PostgreSQL only, not downstream `risk-engine`)
  - `POST /api/v1/risk/evaluate` -> `{"account_id","amount_cents","simulate_work_ms"}` -> `200 OK` with `decision` (`allow` when `amount_cents <= 1000000` and window count `<= RISK_RATE_LIMIT`, else `deny`) and `instance_id`
  - **Redis Rate-Limit State**: `risk-engine` tracks per-account rolling window counts under Redis key `risk:count:<account_id>` with a 60-second TTL (`1 <= TTL <= 60`, initialized when the counter starts and not reset on subsequent increments).
  - `POST /api/v1/billing/charge` -> `{"account_id","amount_cents","idempotency_key","simulate_work_ms"}` -> `200 OK` with `balance_cents`, `replayed` (`false` on first apply, `true` on duplicate key), `risk_decision`; `403` with `{"error":"risk_denied"}` on deny; `400` on invalid input
  - `GET /api/v1/billing/accounts/{account_id}` -> `200 OK` with `account_id`, `balance_cents`, `charge_count`; `404` if absent
