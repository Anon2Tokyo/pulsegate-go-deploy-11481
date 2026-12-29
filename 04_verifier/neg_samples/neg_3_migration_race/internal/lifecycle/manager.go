package lifecycle

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"
)

// Manager coordinates readiness state and SIGTERM/SIGINT graceful shutdown (D4 fix).
type Manager struct {
	draining atomic.Bool
	ready    atomic.Bool
}

func NewManager() *Manager {
	return &Manager{}
}

func (m *Manager) SetReady(v bool) {
	m.ready.Store(v)
}

func (m *Manager) IsReady() bool {
	return m.ready.Load() && !m.draining.Load()
}

func (m *Manager) IsDraining() bool {
	return m.draining.Load()
}

// Serve runs srv and blocks until SIGTERM/SIGINT, then marks draining and drains in-flight requests.
func (m *Manager) Serve(srv *http.Server, drainTimeout time.Duration, onShutdown func()) error {
	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigCh)

	select {
	case err := <-errCh:
		return err
	case sig := <-sigCh:
		log.Printf("received signal %s; marking draining and shutting down", sig)
		m.draining.Store(true)
		m.ready.Store(false)

		ctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("graceful shutdown error: %v", err)
			_ = srv.Close()
		}
		if onShutdown != nil {
			onShutdown()
		}
		return nil
	}
}
