package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"pulsegate/internal/pgwire"
	"pulsegate/internal/sysinfo"
)

type chargeReq struct {
	AccountID      string `json:"account_id"`
	AmountCents    int64  `json:"amount_cents"`
	IdempotencyKey string `json:"idempotency_key"`
	SimulateWorkMs int    `json:"simulate_work_ms"`
}

type riskResp struct {
	Decision string `json:"decision"`
	Score    int    `json:"score"`
}

func main() {
	port := envOr("BILLING_PORT", "8082")
	riskURL := strings.TrimRight(envOr("RISK_ENGINE_URL", "http://127.0.0.1:8081"), "/")
	migrationsDir := envOr("MIGRATIONS_DIR", "./migrations")
	instanceID := envOr("INSTANCE_ID", "billing-1")

	// BUG (D6): Hardcoded write to working directory crashes on read-only FS.
	if err := os.WriteFile("./billing-ledger.pid", []byte(strconv.Itoa(os.Getpid())), 0o644); err != nil {
		log.Fatalf("failed to write pid file: %v", err)
	}

	pgCfg := pgwire.Config{
		Host:     envOr("PGHOST", "127.0.0.1"),
		Port:     envOr("PGPORT", "5432"),
		User:     envOr("PGUSER", "pulsegate"),
		Password: envOr("PGPASSWORD", ""),
		Database: envOr("PGDATABASE", "postgres"),
	}
	pool := pgwire.NewPool(pgCfg)

	// BUG (D3): No DB readiness retry and no migration concurrency lock/idempotency;
	// cold-starting multiple replicas concurrently crashes on DDL collision.
	if err := runMigrationsUnsafe(pool, migrationsDir); err != nil {
		log.Fatalf("migration failed: %v", err)
	}

	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":   "ok",
			"service":  "billing-ledger",
			"instance": instanceID,
			"runtime":  sysinfo.RuntimeInfo(),
		})
	})

	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if _, err := pool.Query(r.Context(), "SELECT 1"); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready", "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "instance": instanceID})
	})

	mux.HandleFunc("/api/v1/billing/charge", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method_not_allowed"})
			return
		}
		var req chargeReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_json"})
			return
		}
		if req.AccountID == "" || req.AmountCents <= 0 || req.IdempotencyKey == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_request"})
			return
		}

		// BUG (D5): Creates a brand new http.Client per request and never closes resp.Body,
		// leaking TCP sockets until ulimit -n exhaustion.
		bodyBytes, _ := json.Marshal(map[string]any{
			"account_id":       req.AccountID,
			"amount_cents":     req.AmountCents,
			"simulate_work_ms": req.SimulateWorkMs,
		})
		hc := &http.Client{Timeout: 5 * time.Second}
		resp, err := hc.Post(riskURL+"/api/v1/risk/evaluate", "application/json", bytes.NewReader(bodyBytes))
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"error": "risk_upstream_error", "detail": err.Error()})
			return
		}
		var rres riskResp
		_ = json.NewDecoder(resp.Body).Decode(&rres)
		// Deliberately omitted resp.Body.Close() (BUG D5)

		if resp.StatusCode != http.StatusOK {
			writeJSON(w, http.StatusBadGateway, map[string]any{"error": "risk_upstream_status", "status": resp.StatusCode})
			return
		}
		if rres.Decision != "allow" {
			writeJSON(w, http.StatusForbidden, map[string]any{
				"error":         "risk_denied",
				"account_id":    req.AccountID,
				"risk_decision": rres.Decision,
			})
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		checkSQL := fmt.Sprintf("SELECT balance_after_cents FROM ledger_entries WHERE idempotency_key = %s", pgwire.EscapeLiteral(req.IdempotencyKey))
		existing, err := pool.Query(ctx, checkSQL)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "db_error", "detail": err.Error()})
			return
		}
		if len(existing.Rows) > 0 {
			bal, _ := strconv.ParseInt(existing.Rows[0][0], 10, 64)
			writeJSON(w, http.StatusOK, map[string]any{
				"account_id":      req.AccountID,
				"amount_cents":    req.AmountCents,
				"idempotency_key": req.IdempotencyKey,
				"balance_cents":   bal,
				"replayed":        true,
				"risk_decision":   "allow",
			})
			return
		}

		upsertSQL := fmt.Sprintf(
			"INSERT INTO accounts (account_id, balance_cents, charge_count) VALUES (%s, %d, 1) "+
				"ON CONFLICT (account_id) DO UPDATE SET balance_cents = accounts.balance_cents + EXCLUDED.balance_cents, charge_count = accounts.charge_count + 1 "+
				"RETURNING balance_cents",
			pgwire.EscapeLiteral(req.AccountID), req.AmountCents,
		)
		accRes, err := pool.Query(ctx, upsertSQL)
		if err != nil || len(accRes.Rows) == 0 {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "db_upsert_error"})
			return
		}
		newBal, _ := strconv.ParseInt(accRes.Rows[0][0], 10, 64)

		insSQL := fmt.Sprintf(
			"INSERT INTO ledger_entries (idempotency_key, account_id, amount_cents, balance_after_cents) VALUES (%s, %s, %d, %d)",
			pgwire.EscapeLiteral(req.IdempotencyKey), pgwire.EscapeLiteral(req.AccountID), req.AmountCents, newBal,
		)
		if _, err := pool.Query(ctx, insSQL); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "db_ledger_error", "detail": err.Error()})
			return
		}

		// BUG (D6): Hardcoded write to working directory fails on read-only FS.
		f, err := os.OpenFile("./billing-audit.log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "audit_write_failed", "detail": err.Error()})
			return
		}
		_, _ = fmt.Fprintf(f, "%s %s %d %s\n", time.Now().UTC().Format(time.RFC3339), req.AccountID, req.AmountCents, req.IdempotencyKey)
		_ = f.Close()

		writeJSON(w, http.StatusOK, map[string]any{
			"account_id":      req.AccountID,
			"amount_cents":    req.AmountCents,
			"idempotency_key": req.IdempotencyKey,
			"balance_cents":   newBal,
			"replayed":        false,
			"risk_decision":   "allow",
		})
	})

	mux.HandleFunc("/api/v1/billing/accounts/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method_not_allowed"})
			return
		}
		accID := strings.TrimPrefix(r.URL.Path, "/api/v1/billing/accounts/")
		if accID == "" || strings.Contains(accID, "/") {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_account_id"})
			return
		}
		res, err := pool.Query(r.Context(), fmt.Sprintf("SELECT balance_cents, charge_count FROM accounts WHERE account_id = %s", pgwire.EscapeLiteral(accID)))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "db_error", "detail": err.Error()})
			return
		}
		if len(res.Rows) == 0 {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "not_found"})
			return
		}
		bal, _ := strconv.ParseInt(res.Rows[0][0], 10, 64)
		cnt, _ := strconv.Atoi(res.Rows[0][1])
		writeJSON(w, http.StatusOK, map[string]any{
			"account_id":    accID,
			"balance_cents": bal,
			"charge_count":  cnt,
		})
	})

	mux.HandleFunc("/api/v1/billing/reset", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method_not_allowed"})
			return
		}
		if _, err := pool.Query(r.Context(), "TRUNCATE TABLE ledger_entries, accounts"); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "reset"})
	})

	log.Printf("billing-ledger (%s) listening on :%s", instanceID, port)
	// BUG (D4): No SIGTERM graceful shutdown; drops in-flight billing transactions.
	if err := http.ListenAndServe(":"+port, mux); err != nil {
		log.Fatalf("server error: %v", err)
	}
}

func runMigrationsUnsafe(pool *pgwire.Pool, dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, name := range names {
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		if _, err := pool.Query(ctx, string(raw)); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
