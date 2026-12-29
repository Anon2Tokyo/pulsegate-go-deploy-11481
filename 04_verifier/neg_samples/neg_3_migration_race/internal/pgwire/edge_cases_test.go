package pgwire

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestEscapeLiteral(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"acc-1", "'acc-1'"},
		{"o'reilly", "'o''reilly'"},
		{"a\x00b", "'ab'"},
		{"'; DROP TABLE accounts; --", "'''; DROP TABLE accounts; --'"},
	}
	for _, tc := range cases {
		if got := EscapeLiteral(tc.in); got != tc.want {
			t.Fatalf("EscapeLiteral(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestPoolClosedRejectsAcquire(t *testing.T) {
	p := NewPool(Config{Host: "127.0.0.1", Port: "1", User: "u", Database: "d", MaxOpenConns: 2})
	p.Close()
	if _, err := p.Acquire(context.Background()); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected closed pool error, got %v", err)
	}
}

func TestPoolContextCancellationConcurrent(t *testing.T) {
	p := NewPool(Config{Host: "127.0.0.1", Port: "1", User: "u", Database: "d", MaxOpenConns: 2})
	defer p.Close()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			_, _ = p.Acquire(ctx)
		}()
	}
	wg.Wait()
}
