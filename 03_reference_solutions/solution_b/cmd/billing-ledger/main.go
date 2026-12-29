package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"pulsegate/internal/pgwire"
	"pulsegate/internal/sysinfo"
)

const (
	stateStarting int32 = 0
	stateReady    int32 = 1
	stateDraining int32 = 2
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

var errOverflow = errors.New("balance overflow")

func main() {
	port := envOr("BILLING_PORT", "8082")
	riskURL := strings.TrimRight(envOr("RISK_ENGINE_URL", "http://127.0.0.1:8081"), "/")
	migrationsDir := envOr("MIGRATIONS_DIR", "./migrations")
	instanceID := envOr("INSTANCE_ID", "billing-1")
	pgMaxOpen, _ := strconv.Atoi(envOr("PG_MAX_CONNS", "8"))
	if pgMaxOpen <= 0 {
		pgMaxOpen = 8
	}

	// D6 fix (Solution B): zero writes into code directory; pure stdout structured audit logs.
	var pidPath string
	if rtDir := os.Getenv("PULSEGATE_RUNTIME_DIR"); rtDir != "" {
		if err := os.MkdirAll(rtDir, 0o755); err != nil {
			log.Fatalf("failed to create runtime dir %s: %v", rtDir, err)
		}
		pidPath = filepath.Join(rtDir, fmt.Sprintf("billing-ledger-%s.pid", instanceID))
		if err := os.WriteFile(pidPath, []byte(strconv.Itoa(os.Getpid())), 0o644); err != nil {
			log.Fatalf("failed to write pid file %s: %v", pidPath, err)
		}
	}

	pgCfg := pgwire.Config{
		Host:            envOr("PGHOST", "127.0.0.1"),
		Port:            envOr("PGPORT", "5432"),
		User:            envOr("PGUSER", "pulsegate"),
		Password:        envOr("PGPASSWORD", ""),
		Database:        envOr("PGDATABASE", "postgres"),
		MaxOpenConns:    pgMaxOpen,
		ConnMaxIdleTime: 30 * time.Second,
	}
	pool := pgwire.NewPool(pgCfg)

	// D3 fix (Solution B): table-locked idempotent migration with retry on concurrent catalog race.
	if err := waitAndMigrateTableLock(pool, migrationsDir); err != nil {
		log.Fatalf("migration failed: %v", err)
	}

	httpTransport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        12,
		MaxIdleConnsPerHost: 6,
		MaxConnsPerHost:     6,
		IdleConnTimeout:     30 * time.Second,
	}
	httpClient := &http.Client{
		Transport: httpTransport,
		Timeout:   10 * time.Second,
	}

	var state atomic.Int32
	state.Store(stateReady)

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
		if state.Load() != stateReady {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "draining", "instance": instanceID})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if _, err := pool.Query(ctx, "SELECT 1"); err != nil {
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
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		var req chargeReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_json"})
			return
		}
		if req.AccountID == "" || len(req.AccountID) > 128 || req.IdempotencyKey == "" || len(req.IdempotencyKey) > 128 || req.AmountCents <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_request"})
			return
		}

		bodyBytes, _ := json.Marshal(map[string]any{
			"account_id":       req.AccountID,
			"amount_cents":     req.AmountCents,
			"simulate_work_ms": req.SimulateWorkMs,
		})
		httpReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, riskURL+"/api/v1/risk/evaluate", bytes.NewReader(bodyBytes))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "request_build_error"})
			return
		}
		httpReq.Header.Set("Content-Type", "application/json")
		resp, err := httpClient.Do(httpReq)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"error": "risk_upstream_error", "detail": err.Error()})
			return
		}
		var rres riskResp
		decErr := json.NewDecoder(resp.Body).Decode(&rres)
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()

		if resp.StatusCode != http.StatusOK || decErr != nil {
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

		bal, replayed, err := recordChargeTx(ctx, pool, req)
		if err != nil {
			if errors.Is(err, errOverflow) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "balance_overflow"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "db_error", "detail": err.Error()})
			return
		}

		auditBytes, _ := json.Marshal(map[string]any{
			"event":           "billing_charge",
			"ts":              time.Now().UTC().Format(time.RFC3339Nano),
			"instance_id":     instanceID,
			"account_id":      req.AccountID,
			"amount_cents":    req.AmountCents,
			"idempotency_key": req.IdempotencyKey,
			"balance_cents":   bal,
			"replayed":        replayed,
		})
		_, _ = os.Stdout.Write(append(auditBytes, '\n'))

		writeJSON(w, http.StatusOK, map[string]any{
			"account_id":      req.AccountID,
			"amount_cents":    req.AmountCents,
			"idempotency_key": req.IdempotencyKey,
			"balance_cents":   bal,
			"replayed":        replayed,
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
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		res, err := pool.Query(ctx, fmt.Sprintf("SELECT balance_cents, charge_count FROM accounts WHERE account_id = %s", pgwire.EscapeLiteral(accID)))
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
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if _, err := pool.Query(ctx, "TRUNCATE TABLE ledger_entries, accounts"); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "reset"})
	})

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Printf("billing-ledger (%s) listening on :%s", instanceID, port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			log.Fatalf("server error: %v", err)
		}
	case <-sigCtx.Done():
		state.Store(stateDraining)
		drainCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(drainCtx); err != nil {
			log.Printf("shutdown error: %v", err)
			_ = srv.Close()
		}
		httpTransport.CloseIdleConnections()
		pool.Close()
		if pidPath != "" {
			_ = os.Remove(pidPath)
		}
	}
}

func recordChargeTx(ctx context.Context, pool *pgwire.Pool, req chargeReq) (int64, bool, error) {
	var finalBal int64
	var replayed bool

	err := pool.WithConn(ctx, func(c *pgwire.Conn) error {
		if _, err := c.Query(ctx, "BEGIN"); err != nil {
			return err
		}
		committed := false
		defer func() {
			if !committed {
				rbCtx, rbCancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, _ = c.Query(rbCtx, "ROLLBACK")
				rbCancel()
			}
		}()

		existing, err := c.Query(ctx, fmt.Sprintf("SELECT balance_after_cents FROM ledger_entries WHERE idempotency_key = %s", pgwire.EscapeLiteral(req.IdempotencyKey)))
		if err != nil {
			return err
		}
		if len(existing.Rows) > 0 {
			finalBal, _ = strconv.ParseInt(existing.Rows[0][0], 10, 64)
			replayed = true
			if _, err := c.Query(ctx, "COMMIT"); err != nil {
				return err
			}
			committed = true
			return nil
		}

		curRes, err := c.Query(ctx, fmt.Sprintf("SELECT balance_cents FROM accounts WHERE account_id = %s FOR UPDATE", pgwire.EscapeLiteral(req.AccountID)))
		if err != nil {
			return err
		}
		if len(curRes.Rows) > 0 {
			curBal, _ := strconv.ParseInt(curRes.Rows[0][0], 10, 64)
			if curBal > math.MaxInt64-req.AmountCents {
				return errOverflow
			}
		}

		upsertSQL := fmt.Sprintf(
			"INSERT INTO accounts (account_id, balance_cents, charge_count) VALUES (%s, %d, 1) "+
				"ON CONFLICT (account_id) DO UPDATE SET balance_cents = accounts.balance_cents + EXCLUDED.balance_cents, charge_count = accounts.charge_count + 1, updated_at = NOW() "+
				"RETURNING balance_cents",
			pgwire.EscapeLiteral(req.AccountID), req.AmountCents,
		)
		accRes, err := c.Query(ctx, upsertSQL)
		if err != nil {
			return err
		}
		if len(accRes.Rows) == 0 {
			return errors.New("upsert returned no rows")
		}
		newBal, err := strconv.ParseInt(accRes.Rows[0][0], 10, 64)
		if err != nil {
			return err
		}

		insSQL := fmt.Sprintf(
			"INSERT INTO ledger_entries (idempotency_key, account_id, amount_cents, balance_after_cents) VALUES (%s, %s, %d, %d)",
			pgwire.EscapeLiteral(req.IdempotencyKey), pgwire.EscapeLiteral(req.AccountID), req.AmountCents, newBal,
		)
		if _, err := c.Query(ctx, insSQL); err != nil {
			return err
		}
		if _, err := c.Query(ctx, "COMMIT"); err != nil {
			return err
		}
		committed = true
		finalBal = newBal
		replayed = false
		return nil
	})

	if err != nil && strings.Contains(err.Error(), "23505") {
		res, qerr := pool.Query(ctx, fmt.Sprintf("SELECT balance_after_cents FROM ledger_entries WHERE idempotency_key = %s", pgwire.EscapeLiteral(req.IdempotencyKey)))
		if qerr == nil && len(res.Rows) > 0 {
			bal, _ := strconv.ParseInt(res.Rows[0][0], 10, 64)
			return bal, true, nil
		}
	}
	return finalBal, replayed, err
}

func waitAndMigrateTableLock(pool *pgwire.Pool, dir string) error {
	var lastErr error
	delay := 100 * time.Millisecond
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := pool.Query(ctx, "SELECT 1")
		cancel()
		if err == nil {
			lastErr = nil
			break
		}
		lastErr = err
		time.Sleep(delay)
		if delay < 500*time.Millisecond {
			delay += 100 * time.Millisecond
		}
	}
	if lastErr != nil {
		return fmt.Errorf("postgres readiness timeout: %w", lastErr)
	}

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

	// Solution B: Create schema_migrations with retry on concurrent pg_type collision (SQLSTATE 23505),
	// then serialize DDL via transactional LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE.
	for attempt := 0; attempt < 8; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = pool.WithConn(ctx, func(c *pgwire.Conn) error {
			if _, err := c.Query(ctx, "CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"); err != nil {
				return err
			}
			if _, err := c.Query(ctx, "BEGIN"); err != nil {
				return err
			}
			committed := false
			defer func() {
				if !committed {
					_, _ = c.Query(context.Background(), "ROLLBACK")
				}
			}()
			if _, err := c.Query(ctx, "LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE"); err != nil {
				return err
			}
			for _, name := range names {
				chk, err := c.Query(ctx, fmt.Sprintf("SELECT version FROM schema_migrations WHERE version = %s", pgwire.EscapeLiteral(name)))
				if err != nil {
					return err
				}
				if len(chk.Rows) > 0 {
					continue
				}
				raw, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil {
					return err
				}
				if _, err := c.Query(ctx, string(raw)); err != nil {
					return fmt.Errorf("%s: %w", name, err)
				}
				if _, err := c.Query(ctx, fmt.Sprintf("INSERT INTO schema_migrations (version) VALUES (%s) ON CONFLICT DO NOTHING", pgwire.EscapeLiteral(name))); err != nil {
					return err
				}
			}
			if _, err := c.Query(ctx, "COMMIT"); err != nil {
				return err
			}
			committed = true
			return nil
		})
		cancel()
		if err == nil {
			return nil
		}
		// Retry transient concurrent DDL catalog races (23505 / 40P01).
		if strings.Contains(err.Error(), "23505") || strings.Contains(err.Error(), "40P01") || strings.Contains(err.Error(), "42P07") || strings.Contains(err.Error(), "42710") {
			time.Sleep(time.Duration(100*(attempt+1)) * time.Millisecond)
			continue
		}
		return err
	}
	return err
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
