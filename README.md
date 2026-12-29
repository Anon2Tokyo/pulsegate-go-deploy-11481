# PulseGate — Go Microservices Deployment Troubleshooting Benchmark (`#11481`)

A clean-room, expert-level **Go Microservices Deployment Troubleshooting** benchmark featuring a real-time risk control and idempotent billing cluster (`Go + Nginx 1.22 + PostgreSQL 15 + Redis 7`) with **6 production deployment defects (D1–D6)**, **2 architecturally distinct reference solutions**, a **100% black-box verifier**, and **6 isolated single-defect negative samples**.

## Repository Layout

- `01_prompt/TASK.md` — Complete problem specification and public interface contracts.
- `01_prompt/ACCEPTANCE_RUBRIC.md` — Objective rubric mapping `T1`–`T8` checks to `D1`–`D6`.
- `02_initial_workspace/` — Broken initial workspace exhibiting all 6 deployment defects (`D1`–`D6`).
- `03_reference_solutions/solution_a/` — Reference Solution A (bounded channel-semaphore pools, `pg_advisory_lock` migration, centralized `lifecycle.Manager`, `PULSEGATE_RUNTIME_DIR` JSONL audit).
- `03_reference_solutions/solution_b/` — Reference Solution B (`sync.Mutex + sync.Cond` pools, transactional `LOCK TABLE schema_migrations` + retry, `signal.NotifyContext` state machine, pure stdout JSON audit, `least_conn` Nginx).
- `04_verifier/verify.py` — Zero-dependency Python 3 black-box verifier driving real PostgreSQL 15, Redis 7, Nginx 1.22, and compiled Go binaries.
- `04_verifier/neg_samples/neg_1..neg_6/` — Six isolated single-defect negative samples (1:1 defect kill verification).
- `05_evidence/VERIFICATION_MATRIX.md` — Full 9/9 real-runtime verification matrix and Go `-race` test results.
- `TASK_SPEC_AND_ALIGNMENT.md` — 1-to-1 alignment against acceptance criteria (`AC-1`–`AC-5`).
- `LICENSE` & `PROVENANCE.md` — MIT License + explicit AI training/evaluation/modification grant and clean-room provenance.
- `uniqueness_check.json` — SHA-256 fingerprints of all repository files.
- `.github/workflows/docker-smoke.yml` — Automated GitHub Actions live Docker Engine / Docker Compose v2 smoke test workflow.

## Quick Start

### Mode 1: Native Linux Black-Box Verification (Zero Docker Required, Default)

Requires `go >= 1.19`, `python3`, `nginx`, `postgresql` (`initdb`/`pg_ctl`/`psql`), `redis-server`, and `binutils` (`readelf`/`ldd`).

```bash
# Verify initial workspace (expected: FAIL on D1-D6, PASS on T2)
python3 04_verifier/verify.py --target 02_initial_workspace

# Verify Reference Solution A (expected: 8/8 PASS)
python3 04_verifier/verify.py --target 03_reference_solutions/solution_a

# Verify Reference Solution B (expected: 8/8 PASS)
python3 04_verifier/verify.py --target 03_reference_solutions/solution_b
```

### Mode 2: Production Docker Compose Stack

```bash
cd 03_reference_solutions/solution_a
docker compose up --build -d
curl -s http://127.0.0.1:8080/healthz
curl -s -X POST http://127.0.0.1:8080/api/v1/billing/charge \
  -H 'Content-Type: application/json' \
  -d '{"account_id":"demo-1","amount_cents":250,"idempotency_key":"demo-k1"}'
docker compose down -v
```
