# PulseGate Verification Matrix (`05_evidence/VERIFICATION_MATRIX.md`)

Executed against real local **PostgreSQL 15.20**, **Redis 7.0.15**, **Nginx 1.22.1**, and **Go 1.19.8 linux/amd64**.

## 9/9 Matrix Summary

| Target | Expected | Actual | Failed Checks | Status |
| --- | --- | --- | --- | --- |
| `02_initial_workspace` | `FAIL` | `FAIL` | `T1_build_static_d1`, `T3_nginx_failover_d2`, `T4_startup_migration_race_d3`, `T5_sigterm_graceful_d4`, `T6_pool_ulimit_d5`, `T7_readonly_fs_d6`, `T8_docker_hygiene` | `MATCH` |
| `03_reference_solutions/solution_a` | `PASS` | `PASS` | None (`8/8 PASS`) | `MATCH` |
| `03_reference_solutions/solution_b` | `PASS` | `PASS` | None (`8/8 PASS`) | `MATCH` |
| `04_verifier/neg_samples/neg_1_cgo_glibc` | `FAIL` | `FAIL` | `T1_build_static_d1` | `MATCH` |
| `04_verifier/neg_samples/neg_2_nginx_502` | `FAIL` | `FAIL` | `T3_nginx_failover_d2` | `MATCH` |
| `04_verifier/neg_samples/neg_3_migration_race` | `FAIL` | `FAIL` | `T4_startup_migration_race_d3` | `MATCH` |
| `04_verifier/neg_samples/neg_4_sigterm_drop` | `FAIL` | `FAIL` | `T5_sigterm_graceful_d4` | `MATCH` |
| `04_verifier/neg_samples/neg_5_pool_ulimit` | `FAIL` | `FAIL` | `T6_pool_ulimit_d5` | `MATCH` |
| `04_verifier/neg_samples/neg_6_readonly_fs` | `FAIL` | `FAIL` | `T7_readonly_fs_d6` | `MATCH` |

## Go Race Detector & Static Vet Verification

- `gofmt -l 02_initial_workspace 03_reference_solutions 04_verifier/neg_samples`: `0` unformatted files.
- `go vet ./...` on `solution_a` and `solution_b`: exit `0`.
- `go test -race -count=1 -v ./...` on `solution_a` and `solution_b`: `4/4 PASS`, `0` data races.
