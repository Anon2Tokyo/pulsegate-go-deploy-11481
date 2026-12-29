package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"pulsegate/internal/rediswire"
	"pulsegate/internal/sysinfo"
)

const (
	stateStarting int32 = 0
	stateReady    int32 = 1
	stateDraining int32 = 2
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
	redisMaxOpen, _ := strconv.Atoi(envOr("REDIS_MAX_CONNS", "8"))
	if redisMaxOpen <= 0 {
		redisMaxOpen = 8
	}

	// D6 fix (Solution B): Pure stdout structured JSON audit logging (zero local disk writes);
	// optional PID file only written if PULSEGATE_RUNTIME_DIR is explicitly configured.
	var pidPath string
	if rtDir := os.Getenv("PULSEGATE_RUNTIME_DIR"); rtDir != "" {
		if err := os.MkdirAll(rtDir, 0o755); err != nil {
			log.Fatalf("failed to create runtime dir %s: %v", rtDir, err)
		}
		pidPath = filepath.Join(rtDir, fmt.Sprintf("risk-engine-%s.pid", instanceID))
		if err := os.WriteFile(pidPath, []byte(strconv.Itoa(os.Getpid())), 0o644); err != nil {
			log.Fatalf("failed to write pid file %s: %v", pidPath, err)
		}
	}

	rdb := rediswire.NewPool(redisAddr, redisMaxOpen)
	var state atomic.Int32
	state.Store(stateStarting)

	readyCtx, cancelReady := context.WithTimeout(context.Background(), 15*time.Second)
	for {
		if _, err := rdb.Do(readyCtx, "PING"); err == nil {
			break
		}
		if readyCtx.Err() != nil {
			cancelReady()
			log.Fatalf("redis not ready at %s", redisAddr)
		}
		time.Sleep(150 * time.Millisecond)
	}
	cancelReady()
	state.Store(stateReady)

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
		if state.Load() != stateReady {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "draining", "instance": instanceID})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if _, err := rdb.Do(ctx, "PING"); err != nil {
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
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		var req evalReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_json"})
			return
		}
		if req.AccountID == "" || len(req.AccountID) > 128 || req.AmountCents <= 0 {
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
		cnt, err := strconv.Atoi(cntStr)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "redis_parse_error", "detail": err.Error()})
			return
		}
		if cnt == 1 {
			if _, err := rdb.Do(ctx, "EXPIRE", key, "60"); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "redis_expire_error", "detail": err.Error()})
				return
			}
		}

		decision := "allow"
		score := 15
		if req.AmountCents > 1000000 || cnt > rateLimit {
			decision = "deny"
			score = 92
		}

		// Structured stdout audit record (read-only FS safe).
		auditBytes, _ := json.Marshal(map[string]any{
			"event":        "risk_evaluate",
			"ts":           time.Now().UTC().Format(time.RFC3339Nano),
			"instance_id":  instanceID,
			"account_id":   req.AccountID,
			"amount_cents": req.AmountCents,
			"decision":     decision,
		})
		_, _ = os.Stdout.Write(append(auditBytes, '\n'))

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
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if _, err := rdb.Do(ctx, "FLUSHDB"); err != nil {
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

	// D4 fix (Solution B): signal.NotifyContext + explicit state machine drain.
	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Printf("risk-engine (%s) listening on :%s", instanceID, port)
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
		rdb.Close()
		if pidPath != "" {
			_ = os.Remove(pidPath)
		}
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
