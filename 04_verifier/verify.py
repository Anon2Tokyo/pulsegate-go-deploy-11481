#!/usr/bin/env python3
"""
PulseGate Black-Box Deployment Troubleshooting Verifier (Order #20494 / B5 #11481)

Runs 100% black-box verification against real PostgreSQL 15, real Redis 7, real Nginx 1.22,
and compiled Go service binaries, covering functional/idempotency/regression checks plus all
6 production deployment troubleshooting defects (D1-D6).

Usage:
    python3 04_verifier/verify.py --target <workspace_dir> [--json-out <report.json>]
"""

import argparse
import concurrent.futures
import json
import os
import random
import re
import resource
import shutil
import signal
import socket
import string
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request


PG_BIN_CANDIDATES = [
    "/usr/lib/postgresql/15/bin",
    "/usr/lib/postgresql/16/bin",
    "/usr/lib/postgresql/14/bin",
    "/usr/bin",
]


def find_pg_bin(name: str) -> str:
    for d in PG_BIN_CANDIDATES:
        p = os.path.join(d, name)
        if os.path.isfile(p) and os.access(p, os.X_OK):
            return p
    found = shutil.which(name)
    if found:
        return found
    raise RuntimeError(f"Required PostgreSQL binary not found: {name}")


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def rand_id(prefix: str) -> str:
    suffix = "".join(random.choices(string.ascii_lowercase + string.digits, k=8))
    return f"{prefix}-{suffix}"


def http_json(method: str, url: str, payload=None, timeout: float = 5.0):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                body = json.loads(raw) if raw else {}
            except Exception:
                body = {"raw": raw}
            return resp.status, body
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw) if raw else {}
        except Exception:
            body = {"raw": raw}
        return e.code, body
    except Exception as e:
        return 0, {"error": str(e)}


def wait_http_ok(url: str, timeout: float = 12.0, proc: subprocess.Popen = None) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc is not None and proc.poll() is not None:
            return False
        code, _ = http_json("GET", url, timeout=1.5)
        if code == 200:
            return True
        time.sleep(0.15)
    return False


class RealPostgres:
    def __init__(self, base_dir: str):
        self.base_dir = base_dir
        self.pgdata = os.path.join(base_dir, "pgdata")
        self.pgsock = os.path.join(base_dir, "pgsock")
        self.pglog = os.path.join(base_dir, "pg.log")
        self.port = free_port()
        self.initdb = find_pg_bin("initdb")
        self.pg_ctl = find_pg_bin("pg_ctl")
        self.psql = find_pg_bin("psql")
        self.started = False

    def init_cluster(self):
        os.makedirs(self.pgsock, exist_ok=True)
        subprocess.run(
            [self.initdb, "-D", self.pgdata, "-A", "trust", "-U", "pulsegate", "--encoding=UTF8", "--no-locale"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )

    def start(self):
        if not os.path.exists(self.pgdata):
            self.init_cluster()
        subprocess.run(
            [
                self.pg_ctl,
                "-D",
                self.pgdata,
                "-l",
                self.pglog,
                "-o",
                f"-p {self.port} -k {self.pgsock} -h 127.0.0.1 -c listen_addresses=127.0.0.1 -c max_connections=100",
                "start",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        self.started = True

    def query(self, sql: str) -> str:
        out = subprocess.check_output(
            [self.psql, "-h", "127.0.0.1", "-p", str(self.port), "-U", "pulsegate", "-d", "postgres", "-tAc", sql],
            stderr=subprocess.PIPE,
        )
        return out.decode("utf-8").strip()

    def stop(self):
        if self.started:
            subprocess.run(
                [self.pg_ctl, "-D", self.pgdata, "-m", "immediate", "stop"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.started = False


class RealRedis:
    def __init__(self, base_dir: str):
        self.base_dir = base_dir
        self.port = free_port()
        self.proc = None

    def start(self):
        self.proc = subprocess.Popen(
            ["redis-server", "--port", str(self.port), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no", "--dir", self.base_dir],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.time() + 8.0
        while time.time() < deadline:
            try:
                out = subprocess.check_output(
                    ["redis-cli", "-h", "127.0.0.1", "-p", str(self.port), "PING"],
                    stderr=subprocess.DEVNULL,
                ).decode().strip()
                if out == "PONG":
                    return
            except Exception:
                pass
            time.sleep(0.1)
        raise RuntimeError("Redis failed to start")

    def cli(self, *args: str) -> str:
        out = subprocess.check_output(
            ["redis-cli", "-h", "127.0.0.1", "-p", str(self.port), *args],
            stderr=subprocess.PIPE,
        )
        return out.decode("utf-8").strip()

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=4)
            except subprocess.TimeoutExpired:
                self.proc.kill()


class RealNginx:
    def __init__(self, base_dir: str, template_path: str, risk1_port: int, risk2_port: int, billing_port: int):
        self.base_dir = base_dir
        self.run_dir = os.path.join(base_dir, "nginx_run")
        os.makedirs(self.run_dir, exist_ok=True)
        for sub in ("body", "proxy", "fastcgi", "uwsgi", "scgi"):
            os.makedirs(os.path.join(self.run_dir, sub), exist_ok=True)
        self.port = free_port()
        self.conf_path = os.path.join(self.run_dir, "nginx.conf")
        raw = open(template_path, "r", encoding="utf-8").read()
        rendered = (
            raw.replace("__RUN_DIR__", self.run_dir)
            .replace("__LISTEN_ADDR__", f"127.0.0.1:{self.port}")
            .replace("__RISK_UPSTREAM_1__", f"127.0.0.1:{risk1_port}")
            .replace("__RISK_UPSTREAM_2__", f"127.0.0.1:{risk2_port}")
            .replace("__BILLING_UPSTREAM__", f"127.0.0.1:{billing_port}")
        )
        with open(self.conf_path, "w", encoding="utf-8") as f:
            f.write(rendered)
        self.started = False

    def start(self):
        res = subprocess.run(
            ["nginx", "-c", self.conf_path, "-p", self.run_dir],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        if res.returncode != 0:
            raise RuntimeError(f"nginx start failed: {res.stderr}")
        self.started = True
        if not wait_http_ok(f"http://127.0.0.1:{self.port}/healthz", timeout=6.0):
            raise RuntimeError("nginx /healthz did not become ready")

    def stop(self):
        if self.started:
            subprocess.run(
                ["nginx", "-c", self.conf_path, "-p", self.run_dir, "-s", "stop"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.started = False


def terminate_procs(procs):
    for p in procs:
        if p and p.poll() is None:
            try:
                p.terminate()
            except Exception:
                pass
    for p in procs:
        if p and p.poll() is None:
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()


def make_rlimit_preexec(nofile: int):
    def _set():
        resource.setrlimit(resource.RLIMIT_NOFILE, (nofile, nofile))
    return _set


def chmod_tree_writable(path: str):
    for root, dirs, files in os.walk(path):
        try:
            os.chmod(root, 0o755)
        except Exception:
            pass
        for d in dirs:
            try:
                os.chmod(os.path.join(root, d), 0o755)
            except Exception:
                pass
        for f in files:
            try:
                os.chmod(os.path.join(root, f), 0o755)
            except Exception:
                pass


def run_suite(target_dir: str) -> dict:
    target_dir = os.path.abspath(target_dir)
    results = []
    tmp_root = tempfile.mkdtemp(prefix="pulsegate_verify_")
    bin_dir = os.path.join(tmp_root, "bin")
    os.makedirs(bin_dir, exist_ok=True)

    def record(name: str, passed: bool, detail: str):
        results.append({"check": name, "passed": passed, "detail": detail})

    try:
        # ------------------------------------------------------------------
        # T1 (D1): Build static ELF binaries (zero CGO / glibc linkage)
        # ------------------------------------------------------------------
        build_script = os.path.join(target_dir, "scripts", "build.sh")
        if not os.path.isfile(build_script):
            record("T1_build_static_d1", False, "Missing scripts/build.sh")
            return {"target": target_dir, "passed": False, "checks": results}

        bres = subprocess.run(
            ["sh", build_script, bin_dir],
            cwd=target_dir,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        risk_bin = os.path.join(bin_dir, "risk-engine")
        billing_bin = os.path.join(bin_dir, "billing-ledger")
        if bres.returncode != 0 or not (os.path.isfile(risk_bin) and os.path.isfile(billing_bin)):
            record("T1_build_static_d1", False, f"Build failed (rc={bres.returncode}): {bres.stderr.strip()}")
            return {"target": target_dir, "passed": False, "checks": results}

        d1_errors = []
        for bname, bpath in (("risk-engine", risk_bin), ("billing-ledger", billing_bin)):
            re_out = subprocess.check_output(["readelf", "-l", bpath], text=True, stderr=subprocess.STDOUT)
            if "INTERP" in re_out:
                d1_errors.append(f"{bname} has ELF PT_INTERP (dynamically linked)")
            ldd_res = subprocess.run(["ldd", bpath], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            if "libc.so" in ldd_res.stdout:
                d1_errors.append(f"{bname} dynamically links libc.so")

        dockerfile_path = os.path.join(target_dir, "Dockerfile")
        if os.path.isfile(dockerfile_path):
            df_text = "\n".join(
                ln for ln in open(dockerfile_path, "r", encoding="utf-8") if not ln.lstrip().startswith("#")
            )
            if re.search(r"CGO_ENABLED\s*=\s*1", df_text):
                d1_errors.append("Dockerfile sets CGO_ENABLED=1")
            if not re.search(r"CGO_ENABLED\s*=\s*0", df_text):
                d1_errors.append("Dockerfile missing CGO_ENABLED=0")
        else:
            d1_errors.append("Missing Dockerfile")

        record("T1_build_static_d1", len(d1_errors) == 0, "Static ELF verified (zero libc/INTERP)" if not d1_errors else "; ".join(d1_errors))

        # ------------------------------------------------------------------
        # T2: Functional, Cross-Service, Idempotency & Risk Deny Regression
        # ------------------------------------------------------------------
        t2_dir = os.path.join(tmp_root, "t2")
        os.makedirs(t2_dir, exist_ok=True)
        pg2 = RealPostgres(t2_dir)
        rd2 = RealRedis(t2_dir)
        ng2 = None
        procs2 = []
        try:
            pg2.start()
            rd2.start()
            rport1, rport2, bport = free_port(), free_port(), free_port()
            rt2 = os.path.join(t2_dir, "runtime")
            os.makedirs(rt2, exist_ok=True)

            env_r1 = {**os.environ, "RISK_PORT": str(rport1), "REDIS_ADDR": f"127.0.0.1:{rd2.port}", "INSTANCE_ID": "r1", "PULSEGATE_RUNTIME_DIR": rt2}
            env_r2 = {**os.environ, "RISK_PORT": str(rport2), "REDIS_ADDR": f"127.0.0.1:{rd2.port}", "INSTANCE_ID": "r2", "PULSEGATE_RUNTIME_DIR": rt2}
            p_r1 = subprocess.Popen([risk_bin], cwd=rt2, env=env_r1, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            p_r2 = subprocess.Popen([risk_bin], cwd=rt2, env=env_r2, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            procs2.extend([p_r1, p_r2])

            ok_r1 = wait_http_ok(f"http://127.0.0.1:{rport1}/readyz", timeout=8.0, proc=p_r1)
            ok_r2 = wait_http_ok(f"http://127.0.0.1:{rport2}/readyz", timeout=8.0, proc=p_r2)

            env_b = {
                **os.environ,
                "BILLING_PORT": str(bport),
                "RISK_ENGINE_URL": f"http://127.0.0.1:{rport1}",
                "PGHOST": "127.0.0.1",
                "PGPORT": str(pg2.port),
                "PGUSER": "pulsegate",
                "PGPASSWORD": "",
                "PGDATABASE": "postgres",
                "MIGRATIONS_DIR": os.path.join(target_dir, "migrations"),
                "INSTANCE_ID": "b1",
                "PULSEGATE_RUNTIME_DIR": rt2,
            }
            p_b = subprocess.Popen([billing_bin], cwd=rt2, env=env_b, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            procs2.append(p_b)
            ok_b = wait_http_ok(f"http://127.0.0.1:{bport}/readyz", timeout=10.0, proc=p_b)

            if not (ok_r1 and ok_r2 and ok_b):
                record("T2_functional_regression", False, f"Services failed readiness (r1={ok_r1}, r2={ok_r2}, b={ok_b})")
            else:
                ng2 = RealNginx(t2_dir, os.path.join(target_dir, "deploy", "nginx", "nginx.conf.tmpl"), rport1, rport2, bport)
                ng2.start()
                gw = f"http://127.0.0.1:{ng2.port}"

                acc = rand_id("acct")
                key1 = rand_id("idem")
                key2 = rand_id("idem")
                amt1 = random.randint(150, 950)
                amt2 = random.randint(100, 500)

                c1, j1 = http_json("POST", f"{gw}/api/v1/billing/charge", {"account_id": acc, "amount_cents": amt1, "idempotency_key": key1})
                c1_rep, j1_rep = http_json("POST", f"{gw}/api/v1/billing/charge", {"account_id": acc, "amount_cents": amt1, "idempotency_key": key1})
                c2, j2 = http_json("POST", f"{gw}/api/v1/billing/charge", {"account_id": acc, "amount_cents": amt2, "idempotency_key": key2})
                c_deny, j_deny = http_json("POST", f"{gw}/api/v1/billing/charge", {"account_id": acc, "amount_cents": 2500000, "idempotency_key": rand_id("deny")})
                c_bad, _ = http_json("POST", f"{gw}/api/v1/billing/charge", {"account_id": "", "amount_cents": -5, "idempotency_key": ""})
                c_get, j_get = http_json("GET", f"{gw}/api/v1/billing/accounts/{acc}")

                pg_bal = pg2.query(f"SELECT balance_cents FROM accounts WHERE account_id = '{acc}';")
                rd_cnt = rd2.cli("GET", f"risk:count:{acc}")
                rd_ttl = int(rd2.cli("TTL", f"risk:count:{acc}") or "-1")
                errs = []
                if c1 != 200 or j1.get("balance_cents") != amt1 or j1.get("replayed") is not False:
                    errs.append(f"charge1 mismatch: {c1} {j1}")
                if c1_rep != 200 or j1_rep.get("balance_cents") != amt1 or j1_rep.get("replayed") is not True:
                    errs.append(f"idempotent replay mismatch: {c1_rep} {j1_rep}")
                if c2 != 200 or j2.get("balance_cents") != amt1 + amt2:
                    errs.append(f"charge2 mismatch: {c2} {j2}")
                if c_deny != 403 or j_deny.get("error") != "risk_denied":
                    errs.append(f"risk deny mismatch: {c_deny} {j_deny}")
                if c_bad != 400:
                    errs.append(f"bad input expected 400 got {c_bad}")
                if c_get != 200 or j_get.get("balance_cents") != amt1 + amt2 or j_get.get("charge_count") != 2:
                    errs.append(f"account get mismatch: {c_get} {j_get}")
                if pg_bal != str(amt1 + amt2):
                    errs.append(f"postgres ground-truth mismatch: pg={pg_bal} expected={amt1 + amt2}")
                if rd_cnt != "4":
                    errs.append(f"redis risk counter mismatch: redis={rd_cnt!r} expected='4' (c1+replay+c2+deny)")
                if not (0 < rd_ttl <= 60):
                    errs.append(f"redis risk counter TTL invalid: ttl={rd_ttl} (expected 1..60)")

                record("T2_functional_regression", len(errs) == 0, f"Verified PG+Redis+Nginx charge/replay/deny ({amt1}+{amt2}={amt1+amt2})" if not errs else "; ".join(errs))

                # ----------------------------------------------------------
                # T3 (D2): Nginx upstream keepalive & zero-502 failover on SIGKILL
                # ----------------------------------------------------------
                if ok_r1 and ok_r2 and ng2:
                    statuses = []
                    instances_seen = set()
                    stop_flag = threading.Event()
                    lock = threading.Lock()

                    def worker(idx: int):
                        for j in range(15):
                            if stop_flag.is_set():
                                break
                            code, body = http_json(
                                "POST",
                                f"{gw}/api/v1/risk/evaluate",
                                {"account_id": f"failover-{idx}-{j}", "amount_cents": random.randint(10, 500)},
                                timeout=4.0,
                            )
                            with lock:
                                statuses.append(code)
                                if code == 200 and body.get("instance_id"):
                                    instances_seen.add(body["instance_id"])
                            time.sleep(0.03)

                    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
                        futs = [ex.submit(worker, i) for i in range(4)]
                        time.sleep(0.15)
                        # Abruptly kill risk-1 mid-traffic to test Nginx failover & retry
                        p_r1.kill()
                        p_r1.wait(timeout=3)
                        for f in futs:
                            f.result()

                    bad_codes = [c for c in statuses if c != 200]
                    # Also verify post-kill requests succeed cleanly via risk-2
                    post_codes = []
                    for k in range(10):
                        c, b = http_json("POST", f"{gw}/api/v1/risk/evaluate", {"account_id": f"postkill-{k}", "amount_cents": 100})
                        post_codes.append(c)
                        if c == 200 and b.get("instance_id"):
                            instances_seen.add(b["instance_id"])
                    all_bad = bad_codes + [c for c in post_codes if c != 200]
                    ok_d2 = len(all_bad) == 0 and len(statuses) >= 40 and "r2" in instances_seen and "r1" in instances_seen
                    record(
                        "T3_nginx_failover_d2",
                        ok_d2,
                        f"Zero 502s across {len(statuses)+len(post_codes)} requests during SIGKILL failover (instances={sorted(instances_seen)})"
                        if ok_d2
                        else f"Failover errors: {len(all_bad)} non-200 responses (sample={all_bad[:8]}), instances={sorted(instances_seen)}",
                    )
                else:
                    record("T3_nginx_failover_d2", False, "Skipped due to T2 startup failure")
        except Exception as e:
            record("T2_functional_regression", False, f"Exception: {e}")
            record("T3_nginx_failover_d2", False, f"Skipped due to exception: {e}")
        finally:
            if ng2:
                ng2.stop()
            terminate_procs(procs2)
            rd2.stop()
            pg2.stop()

        # ------------------------------------------------------------------
        # T4 (D3): Multi-replica cold start + delayed PG + migration race
        # ------------------------------------------------------------------
        t4_dir = os.path.join(tmp_root, "t4")
        os.makedirs(t4_dir, exist_ok=True)
        pg4 = RealPostgres(t4_dir)
        pg4.init_cluster()
        procs4 = []
        try:
            bports = [free_port(), free_port(), free_port()]
            rt4 = os.path.join(t4_dir, "runtime")
            os.makedirs(rt4, exist_ok=True)

            # Start 3 billing-ledger replicas BEFORE PostgreSQL is listening (delayed DB boot)
            for idx, bp in enumerate(bports):
                env_b = {
                    **os.environ,
                    "BILLING_PORT": str(bp),
                    "RISK_ENGINE_URL": "http://127.0.0.1:9",
                    "PGHOST": "127.0.0.1",
                    "PGPORT": str(pg4.port),
                    "PGUSER": "pulsegate",
                    "PGPASSWORD": "",
                    "PGDATABASE": "postgres",
                    "MIGRATIONS_DIR": os.path.join(target_dir, "migrations"),
                    "INSTANCE_ID": f"cold-{idx+1}",
                    "PULSEGATE_RUNTIME_DIR": rt4,
                }
                procs4.append(subprocess.Popen([billing_bin], cwd=rt4, env=env_b, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))

            # Delay PG start by 1.0s to verify readiness retry + concurrent migration locking
            time.sleep(1.0)
            pg4.start()

            readies = [wait_http_ok(f"http://127.0.0.1:{bp}/readyz", timeout=15.0, proc=procs4[i]) for i, bp in enumerate(bports)]
            tables = pg4.query("SELECT count(*) FROM information_schema.tables WHERE table_schema='public' AND table_name IN ('accounts','ledger_entries');")
            idxs = pg4.query("SELECT count(*) FROM pg_indexes WHERE indexname='idx_ledger_account_id';")
            ok_d3 = all(readies) and tables == "2" and idxs == "1"
            record(
                "T4_startup_migration_race_d3",
                ok_d3,
                f"All 3 cold-started replicas ready after delayed PG boot (tables={tables}, idx={idxs})"
                if ok_d3
                else f"Cold-start race failed: readies={readies}, tables={tables}, idx={idxs}",
            )
        except Exception as e:
            record("T4_startup_migration_race_d3", False, f"Exception: {e}")
        finally:
            terminate_procs(procs4)
            pg4.stop()

        # ------------------------------------------------------------------
        # T5 (D4): SIGTERM graceful shutdown drains in-flight requests with 0 loss
        # ------------------------------------------------------------------
        t5_dir = os.path.join(tmp_root, "t5")
        os.makedirs(t5_dir, exist_ok=True)
        pg5 = RealPostgres(t5_dir)
        rd5 = RealRedis(t5_dir)
        procs5 = []
        try:
            pg5.start()
            rd5.start()
            rport, bport = free_port(), free_port()
            rt5 = os.path.join(t5_dir, "runtime")
            os.makedirs(rt5, exist_ok=True)

            p_r = subprocess.Popen(
                [risk_bin],
                cwd=rt5,
                env={**os.environ, "RISK_PORT": str(rport), "REDIS_ADDR": f"127.0.0.1:{rd5.port}", "INSTANCE_ID": "r5", "PULSEGATE_RUNTIME_DIR": rt5},
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            p_b = subprocess.Popen(
                [billing_bin],
                cwd=rt5,
                env={
                    **os.environ,
                    "BILLING_PORT": str(bport),
                    "RISK_ENGINE_URL": f"http://127.0.0.1:{rport}",
                    "PGHOST": "127.0.0.1",
                    "PGPORT": str(pg5.port),
                    "PGUSER": "pulsegate",
                    "PGPASSWORD": "",
                    "PGDATABASE": "postgres",
                    "MIGRATIONS_DIR": os.path.join(target_dir, "migrations"),
                    "INSTANCE_ID": "b5",
                    "PULSEGATE_RUNTIME_DIR": rt5,
                },
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            procs5.extend([p_r, p_b])

            if not (wait_http_ok(f"http://127.0.0.1:{rport}/readyz", 8.0, p_r) and wait_http_ok(f"http://127.0.0.1:{bport}/readyz", 10.0, p_b)):
                record("T5_sigterm_graceful_d4", False, "Services failed to become ready")
            else:
                acc = rand_id("drain")
                keys = [rand_id(f"k{i}") for i in range(6)]
                amt = 250

                def send_slow(k: str):
                    return http_json(
                        "POST",
                        f"http://127.0.0.1:{bport}/api/v1/billing/charge",
                        {"account_id": acc, "amount_cents": amt, "idempotency_key": k, "simulate_work_ms": 600},
                        timeout=8.0,
                    )

                with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
                    futs = [ex.submit(send_slow, k) for k in keys]
                    time.sleep(0.18)
                    p_b.send_signal(signal.SIGTERM)
                    # Verify /readyz stops returning 200 while draining (bounded poll avoids scheduler race)
                    ready_code_during_drain = 200
                    poll_deadline = time.time() + 0.5
                    while time.time() < poll_deadline:
                        ready_code_during_drain, _ = http_json("GET", f"http://127.0.0.1:{bport}/readyz", timeout=0.5)
                        if ready_code_during_drain != 200:
                            break
                        time.sleep(0.02)
                    outcomes = [f.result() for f in futs]

                try:
                    exit_code = p_b.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    p_b.kill()
                    exit_code = -99

                ok_reqs = sum(1 for c, _ in outcomes if c == 200)
                pg_rows = pg5.query(f"SELECT count(*) FROM ledger_entries WHERE account_id = '{acc}';")
                ok_d4 = ok_reqs == 6 and pg_rows == "6" and exit_code == 0 and ready_code_during_drain != 200
                record(
                    "T5_sigterm_graceful_d4",
                    ok_d4,
                    f"Drained 6/6 in-flight requests to PG, /readyz={ready_code_during_drain}, exit_code={exit_code}"
                    if ok_d4
                    else f"Graceful shutdown failed: ok_reqs={ok_reqs}/6, pg_rows={pg_rows}, exit_code={exit_code}, readyz_during_drain={ready_code_during_drain}",
                )
        except Exception as e:
            record("T5_sigterm_graceful_d4", False, f"Exception: {e}")
        finally:
            terminate_procs(procs5)
            rd5.stop()
            pg5.stop()

        # ------------------------------------------------------------------
        # T6 (D5): Connection pool bounds & ulimit -n=64 FD exhaustion test
        # ------------------------------------------------------------------
        t6_dir = os.path.join(tmp_root, "t6")
        os.makedirs(t6_dir, exist_ok=True)
        pg6 = RealPostgres(t6_dir)
        rd6 = RealRedis(t6_dir)
        procs6 = []
        try:
            pg6.start()
            rd6.start()
            rport, bport = free_port(), free_port()
            rt6 = os.path.join(t6_dir, "runtime")
            os.makedirs(rt6, exist_ok=True)

            p_r = subprocess.Popen(
                [risk_bin],
                cwd=rt6,
                env={**os.environ, "RISK_PORT": str(rport), "REDIS_ADDR": f"127.0.0.1:{rd6.port}", "INSTANCE_ID": "r6", "PULSEGATE_RUNTIME_DIR": rt6},
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                preexec_fn=make_rlimit_preexec(64),
            )
            p_b = subprocess.Popen(
                [billing_bin],
                cwd=rt6,
                env={
                    **os.environ,
                    "BILLING_PORT": str(bport),
                    "RISK_ENGINE_URL": f"http://127.0.0.1:{rport}",
                    "PGHOST": "127.0.0.1",
                    "PGPORT": str(pg6.port),
                    "PGUSER": "pulsegate",
                    "PGPASSWORD": "",
                    "PGDATABASE": "postgres",
                    "MIGRATIONS_DIR": os.path.join(target_dir, "migrations"),
                    "INSTANCE_ID": "b6",
                    "PULSEGATE_RUNTIME_DIR": rt6,
                },
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                preexec_fn=make_rlimit_preexec(64),
            )
            procs6.extend([p_r, p_b])

            if not (wait_http_ok(f"http://127.0.0.1:{rport}/readyz", 8.0, p_r) and wait_http_ok(f"http://127.0.0.1:{bport}/readyz", 10.0, p_b)):
                record("T6_pool_ulimit_d5", False, "Services failed startup under ulimit -n 64")
            else:
                def fire_charge(i: int):
                    return http_json(
                        "POST",
                        f"http://127.0.0.1:{bport}/api/v1/billing/charge",
                        {"account_id": f"ulimit-acct-{i % 5}", "amount_cents": 100, "idempotency_key": f"ulimit-key-{i}"},
                        timeout=6.0,
                    )

                with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
                    outcomes = list(ex.map(fire_charge, range(80)))

                ok_cnt = sum(1 for c, _ in outcomes if c == 200)
                fd_b = len(os.listdir(f"/proc/{p_b.pid}/fd")) if p_b.poll() is None else -1
                fd_r = len(os.listdir(f"/proc/{p_r.pid}/fd")) if p_r.poll() is None else -1
                ok_d5 = ok_cnt == 80 and 0 < fd_b < 55 and 0 < fd_r < 55
                record(
                    "T6_pool_ulimit_d5",
                    ok_d5,
                    f"80/80 concurrent charges passed under RLIMIT_NOFILE=64 (billing_fds={fd_b}, risk_fds={fd_r})"
                    if ok_d5
                    else f"Pool/FD exhaustion under ulimit -n 64: ok={ok_cnt}/80, billing_fds={fd_b}, risk_fds={fd_r}",
                )
        except Exception as e:
            record("T6_pool_ulimit_d5", False, f"Exception: {e}")
        finally:
            terminate_procs(procs6)
            rd6.stop()
            pg6.stop()

        # ------------------------------------------------------------------
        # T7 (D6): Non-root read-only filesystem isolation
        # ------------------------------------------------------------------
        t7_dir = os.path.join(tmp_root, "t7")
        ro_app = os.path.join(t7_dir, "ro_app")
        rw_rt = os.path.join(t7_dir, "rw_runtime")
        os.makedirs(ro_app, exist_ok=True)
        os.makedirs(rw_rt, exist_ok=True)
        pg7 = RealPostgres(t7_dir)
        rd7 = RealRedis(t7_dir)
        procs7 = []
        try:
            shutil.copy2(risk_bin, os.path.join(ro_app, "risk-engine"))
            shutil.copy2(billing_bin, os.path.join(ro_app, "billing-ledger"))
            shutil.copytree(os.path.join(target_dir, "migrations"), os.path.join(ro_app, "migrations"))

            # Lock the entire application directory strictly read-only (chmod a-w)
            for root, dirs, files in os.walk(ro_app, topdown=False):
                for f in files:
                    p = os.path.join(root, f)
                    mode = os.stat(p).st_mode & ~0o222
                    os.chmod(p, mode)
                for d in dirs:
                    p = os.path.join(root, d)
                    os.chmod(p, 0o555)
            os.chmod(ro_app, 0o555)
            def snapshot_tree(base: str):
                entries = []
                for root_d, dirs, files in os.walk(base):
                    dirs.sort()
                    for fn in sorted(files):
                        fp = os.path.join(root_d, fn)
                        st = os.stat(fp)
                        entries.append((os.path.relpath(fp, base), st.st_size, int(st.st_mtime_ns)))
                return entries

            ro_snapshot_before = snapshot_tree(ro_app)
            drop_kwargs = {}
            if os.geteuid() == 0:
                import pwd
                nobody = pwd.getpwnam("nobody")
                os.chown(rw_rt, nobody.pw_uid, nobody.pw_gid)
                drop_kwargs = {"user": nobody.pw_uid, "group": nobody.pw_gid}

            pg7.start()
            rd7.start()
            rport, bport = free_port(), free_port()
            p_r = subprocess.Popen(
                [os.path.join(ro_app, "risk-engine")],
                cwd=ro_app,
                env={**os.environ, "RISK_PORT": str(rport), "REDIS_ADDR": f"127.0.0.1:{rd7.port}", "INSTANCE_ID": "r7", "PULSEGATE_RUNTIME_DIR": rw_rt},
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                **drop_kwargs,
            )
            p_b = subprocess.Popen(
                [os.path.join(ro_app, "billing-ledger")],
                cwd=ro_app,
                env={
                    **os.environ,
                    "BILLING_PORT": str(bport),
                    "RISK_ENGINE_URL": f"http://127.0.0.1:{rport}",
                    "PGHOST": "127.0.0.1",
                    "PGPORT": str(pg7.port),
                    "PGUSER": "pulsegate",
                    "PGPASSWORD": "",
                    "PGDATABASE": "postgres",
                    "MIGRATIONS_DIR": os.path.join(ro_app, "migrations"),
                    "INSTANCE_ID": "b7",
                    "PULSEGATE_RUNTIME_DIR": rw_rt,
                },
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                **drop_kwargs,
            )
            procs7.extend([p_r, p_b])

            ok_ready = wait_http_ok(f"http://127.0.0.1:{rport}/readyz", 8.0, p_r) and wait_http_ok(f"http://127.0.0.1:{bport}/readyz", 10.0, p_b)
            if not ok_ready:
                record("T7_readonly_fs_d6", False, "Services failed to start with read-only app working directory")
            else:
                c, j = http_json(
                    "POST",
                    f"http://127.0.0.1:{bport}/api/v1/billing/charge",
                    {"account_id": rand_id("ro"), "amount_cents": 333, "idempotency_key": rand_id("rokey")},
                )
                ro_snapshot_after = snapshot_tree(ro_app)
                ok_d6 = c == 200 and j.get("balance_cents") == 333 and ro_snapshot_before == ro_snapshot_after
                record(
                    "T7_readonly_fs_d6",
                    ok_d6,
                    "Non-root read-only FS startup & end-to-end charge succeeded with 0 writes to RO app dir"
                    if ok_d6
                    else f"Read-only FS failed: http={c} body={j}",
                )
        except Exception as e:
            record("T7_readonly_fs_d6", False, f"Exception: {e}")
        finally:
            terminate_procs(procs7)
            rd7.stop()
            pg7.stop()
            chmod_tree_writable(ro_app)

        # ------------------------------------------------------------------
        # T8: Docker & Compose production hygiene cross-check
        # ------------------------------------------------------------------
        d_errs = []
        df = os.path.join(target_dir, "Dockerfile")
        dc = os.path.join(target_dir, "docker-compose.yml")
        if os.path.isfile(df):
            df_lines = [ln for ln in open(df, "r", encoding="utf-8") if not ln.lstrip().startswith("#")]
            user_matches = [re.match(r"^\s*USER\s+(\S+)", ln) for ln in df_lines]
            users = [m.group(1) for m in user_matches if m]
            if not users or users[-1].split(":")[0] in ("root", "0", ""):
                d_errs.append("Dockerfile final USER directive must be non-root")
        else:
            d_errs.append("Missing Dockerfile")
        if os.path.isfile(dc):
            dc_clean = "\n".join(ln.split("#", 1)[0] for ln in open(dc, "r", encoding="utf-8"))
            if "service_healthy" not in dc_clean:
                d_errs.append("docker-compose.yml missing service_healthy dependency")
            if not re.search(r"^\s*read_only:\s*true\b", dc_clean, re.MULTILINE):
                d_errs.append("docker-compose.yml missing read_only: true")
            if not re.search(r"^\s*tmpfs\s*:", dc_clean, re.MULTILINE):
                d_errs.append("docker-compose.yml missing tmpfs mount")
        else:
            d_errs.append("Missing docker-compose.yml")
        record("T8_docker_hygiene", len(d_errs) == 0, "Dockerfile & docker-compose.yml production checks passed" if not d_errs else "; ".join(d_errs))

        overall = all(r["passed"] for r in results)
        return {"target": target_dir, "passed": overall, "checks": results}
    finally:
        chmod_tree_writable(tmp_root)
        shutil.rmtree(tmp_root, ignore_errors=True)


def main():
    parser = argparse.ArgumentParser(description="PulseGate Black-Box Verifier")
    parser.add_argument("--target", required=True, help="Path to workspace or solution directory")
    parser.add_argument("--json-out", help="Optional path to write JSON report")
    args = parser.parse_args()

    def _handle_term(signum, frame):
        raise SystemExit(128 + signum)
    signal.signal(signal.SIGTERM, _handle_term)
    report = run_suite(args.target)
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)

    print(f"Target: {report['target']}")
    for c in report["checks"]:
        mark = "PASS" if c["passed"] else "FAIL"
        print(f"  [{mark}] {c['check']}: {c['detail']}")
    print(f"OVERALL: {'PASS' if report['passed'] else 'FAIL'}")
    sys.exit(0 if report["passed"] else 1)


if __name__ == "__main__":
    main()
