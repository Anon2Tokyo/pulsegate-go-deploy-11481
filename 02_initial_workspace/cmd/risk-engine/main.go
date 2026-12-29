package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"pulsegate/internal/rediswire"
	"pulsegate/internal/sysinfo"
)

type evalReq struct {
	AccountID      string `json:"account_id"`
	AmountCents    int64  `json:"amount_cents"`
	SimulateWorkMs int    `json:"simulate_work_ms"`
}

func main() {
	port := envOr("RISK_PORT", "8081")
	redisAddr := envOr("REDIS_ADDR", "127.0.0.1:6379")
	instanceID := envOr("INSTANCE_ID", "risk-1")
	rateLimit, _ := strconv.Atoi(envOr("RISK_RATE_LIMIT", "500"))
	if rateLimit <= 0 {
		rateLimit = 500
	}

	// BUG (D6): Hardcodes writing PID and audit log into current working directory,
	// crashing when deployed on a non-root read-only filesystem.
	if err := os.WriteFile("./risk-engine.pid", []byte(strconv.Itoa(os.Getpid())), 0o644); err != nil {
		log.Fatalf("failed to write pid file: %v", err)
	}

	rdb := rediswire.NewPool(redisAddr)
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":   "ok",
			"service":  "risk-engine",
			"instance": instanceID,
			"runtime":  sysinfo.RuntimeInfo(),
		})
	})

	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if _, err := rdb.Do(r.Context(), "PING"); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready", "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "instance": instanceID})
	})

	mux.HandleFunc("/api/v1/risk/evaluate", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method_not_allowed"})
			return
		}
		var req evalReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_json"})
			return
		}
		if req.AccountID == "" || req.AmountCents <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_request"})
			return
		}
		if req.SimulateWorkMs > 0 {
			if req.SimulateWorkMs > 2000 {
				req.SimulateWorkMs = 2000
			}
			time.Sleep(time.Duration(req.SimulateWorkMs) * time.Millisecond)
		}

		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		key := "risk:count:" + req.AccountID
		cntStr, err := rdb.Do(ctx, "INCR", key)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "redis_error", "detail": err.Error()})
			return
		}
		_, _ = rdb.Do(ctx, "EXPIRE", key, "60")
		cnt, _ := strconv.Atoi(cntStr)

		decision := "allow"
		score := 15
		if req.AmountCents > 1000000 || cnt > rateLimit {
			decision = "deny"
			score = 92
		}

		// BUG (D6): Hardcoded write to working directory fails on read-only FS.
		f, err := os.OpenFile("./risk-audit.log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "audit_write_failed", "detail": err.Error()})
			return
		}
		_, _ = fmt.Fprintf(f, "%s %s %d %s\n", time.Now().UTC().Format(time.RFC3339), req.AccountID, req.AmountCents, decision)
		_ = f.Close()

		writeJSON(w, http.StatusOK, map[string]any{
			"account_id":   req.AccountID,
			"amount_cents": req.AmountCents,
			"decision":     decision,
			"score":        score,
			"window_count": cnt,
			"instance_id":  instanceID,
		})
	})

	mux.HandleFunc("/api/v1/risk/reset", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method_not_allowed"})
			return
		}
		if _, err := rdb.Do(r.Context(), "FLUSHDB"); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "reset"})
	})

	log.Printf("risk-engine (%s) listening on :%s", instanceID, port)
	// BUG (D4): No SIGTERM signal handler or http.Server.Shutdown; in-flight requests are dropped.
	if err := http.ListenAndServe(":"+port, mux); err != nil {
		log.Fatalf("server error: %v", err)
	}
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
