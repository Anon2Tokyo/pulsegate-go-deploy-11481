# Task Specification & Acceptance Criteria Alignment (`#20494` / `#11481`)

## Acceptance Criteria Alignment (AC-1 – AC-5)

| Criterion | Requirement | Delivered Evidence |
| --- | --- | --- |
| **AC-1** | Complete "Go Microservices Deployment Troubleshooting" benchmark (task spec, initial workspace, reference solutions, verifier) | `01_prompt/{TASK,ACCEPTANCE_RUBRIC}.md`, `02_initial_workspace/`, `03_reference_solutions/{solution_a,solution_b}/`, `04_verifier/{verify.py,neg_samples/}` |
| **AC-2** | Independent boot & stable reproduction | Pure Go stdlib (zero external module download); `verify.py` boots isolated real PostgreSQL 15 + Redis 7 + Nginx 1.22 + Go processes cleanly in `/tmp`; production `Dockerfile` & `docker-compose.yml` also provided |
| **AC-3** | Engineer-designed verifier covering functional + regression + correctness (+ stress/concurrency) | `04_verifier/verify.py` executes 8 real-runtime checks (`T1`–`T8`): static ELF inspection, randomized PG+Redis+Nginx charge/replay/deny, `SIGKILL` Nginx failover, 3-replica delayed-PG migration race, in-flight `SIGTERM` drain, `RLIMIT_NOFILE=64` concurrency stress, read-only FS isolation, and Docker hygiene |
| **AC-4** | Incomplete/evasive implementations fail; distinct valid implementations pass | `02_initial_workspace` fails `T1,T3–T8`; all 6 single-defect negative samples (`neg_1`–`neg_6`) fail exclusively on their target check (`100%` 1:1 kill rate); both architecturally distinct reference solutions (`solution_a` and `solution_b`) pass `8/8` |
| **AC-5** | Traceable provenance & licensing covering AI training, evaluation, and derivative modification | `LICENSE` (MIT + explicit AI grant), `PROVENANCE.md`, and `uniqueness_check.json` (SHA-256 fingerprints, zero PII/production data) |

## Defect Coverage (D1 – D6)

| Defect | Description | Initial Workspace | Solution A | Solution B | Isolated Neg Sample |
| --- | --- | --- | --- | --- | --- |
| **D1** | CGO/glibc dynamic link crash | `FAIL` (`T1`) | `PASS` (pure Go + `CGO_ENABLED=0`) | `PASS` (`-tags netgo,osusergo` static) | `neg_1_cgo_glibc` (`FAIL T1` only) |
| **D2** | Nginx upstream keepalive / 502 | `FAIL` (`T3`) | `PASS` (`keepalive 32` + retry) | `PASS` (`least_conn` + `keepalive 16`) | `neg_2_nginx_502` (`FAIL T3` only) |
| **D3** | Startup & migration race | `FAIL` (`T4`) | `PASS` (`pg_advisory_lock` + backoff) | `PASS` (`LOCK TABLE` + retry) | `neg_3_migration_race` (`FAIL T4` only) |
| **D4** | `SIGTERM` drops in-flight reqs | `FAIL` (`T5`) | `PASS` (`lifecycle.Manager` drain) | `PASS` (`signal.NotifyContext` state machine) | `neg_4_sigterm_drop` (`FAIL T5` only) |
| **D5** | Pool leak & `ulimit -n` exhaustion | `FAIL` (`T6`) | `PASS` (bounded channel pool) | `PASS` (`Mutex+Cond` bounded pool) | `neg_5_pool_ulimit` (`FAIL T6` only) |
| **D6** | Non-root read-only FS write crash | `FAIL` (`T7`) | `PASS` (`PULSEGATE_RUNTIME_DIR` JSONL) | `PASS` (zero-disk stdout JSON) | `neg_6_readonly_fs` (`FAIL T7` only) |
