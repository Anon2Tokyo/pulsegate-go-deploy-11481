# PulseGate Acceptance Rubric

Verification is executed strictly via the black-box verifier (`python3 04_verifier/verify.py --target <dir>`) against real PostgreSQL 15, Redis 7, Nginx 1.22, and compiled Go binaries.

| Check ID | Defect / Dimension | Pass Criteria |
| --- | --- | --- |
| `T1_build_static_d1` | D1: CGO/glibc static build | `sh scripts/build.sh` builds both binaries with zero ELF `PT_INTERP`, zero `libc.so` dynamic linkage, and `Dockerfile` uses `CGO_ENABLED=0` |
| `T2_functional_regression` | Functional & Regression | End-to-end charge, idempotent replay (`replayed: true`), high-amount risk deny (`403`), invalid input (`400`), and exact PostgreSQL ledger parity via `psql` |
| `T3_nginx_failover_d2` | D2: Nginx Keepalive / 502 | Zero `502`/`503`/`504` responses across 70 `POST /api/v1/risk/evaluate` requests under concurrent load (60 concurrent + 10 post-kill) while abruptly `SIGKILL`-ing `risk-1` |
| `T4_startup_migration_race_d3` | D3: Startup & Migration Race | 3 concurrent `billing-ledger` replicas launched before delayed PostgreSQL startup all reach `/readyz` `200 OK` with schema tables & index verified in PG |
| `T5_sigterm_graceful_d4` | D4: SIGTERM Graceful Drain | 6 concurrent 600ms charges all finish `200 OK` and persist in PG after mid-flight `SIGTERM`; `/readyz` leaves `200`; process exits `0` within 5s |
| `T6_pool_ulimit_d5` | D5: Pool & `ulimit -n` Bounds | 80/80 concurrent cross-service charges succeed under `RLIMIT_NOFILE=64` with open FDs `< 55` for both services |
| `T7_readonly_fs_d6` | D6: Non-Root Read-Only FS | Both services start and process charges with app directory `chmod -R a-w` (`0555`/`0444`), zero writes to read-only app dir |
| `T8_docker_hygiene` | Container Production Spec | `Dockerfile` specifies non-root `USER`; `docker-compose.yml` specifies `service_healthy`, `read_only: true`, and `tmpfs` |

## Overall Passing Rule

- All 8 checks (`T1`–`T8`) MUST pass (`OVERALL: PASS`, exit code `0`).
- No solution may rely on internal verifier details, hardcoded responses, or disabling real PostgreSQL/Redis/Nginx interactions.
