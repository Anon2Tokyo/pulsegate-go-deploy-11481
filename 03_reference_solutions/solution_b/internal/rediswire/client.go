package rediswire

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

type connItem struct {
	raw      net.Conn
	r        *bufio.Reader
	w        *bufio.Writer
	lastUsed time.Time
	broken   bool
}

// Pool is a Mutex + Cond bounded Redis RESP2 pool (Solution B distinct architecture).
type Pool struct {
	addr    string
	maxOpen int
	idleTTL time.Duration
	mu      sync.Mutex
	cond    *sync.Cond
	idle    []*connItem
	active  int
	closed  bool
}

func NewPool(addr string, maxOpen int) *Pool {
	if maxOpen <= 0 {
		maxOpen = 8
	}
	p := &Pool{
		addr:    addr,
		maxOpen: maxOpen,
		idleTTL: 30 * time.Second,
	}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *Pool) acquire(ctx context.Context) (*connItem, error) {
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			p.mu.Lock()
			p.cond.Broadcast()
			p.mu.Unlock()
		case <-done:
		}
	}()
	defer close(done)

	p.mu.Lock()
	for {
		if p.closed {
			p.mu.Unlock()
			return nil, errors.New("rediswire: pool closed")
		}
		if ctx.Err() != nil {
			p.mu.Unlock()
			return nil, ctx.Err()
		}
		if len(p.idle) > 0 {
			n := len(p.idle) - 1
			c := p.idle[n]
			p.idle = p.idle[:n]
			if c.broken || time.Since(c.lastUsed) > p.idleTTL {
				p.mu.Unlock()
				_ = c.raw.Close()
				p.mu.Lock()
				continue
			}
			p.active++
			p.mu.Unlock()
			return c, nil
		}
		if p.active < p.maxOpen {
			p.active++
			p.mu.Unlock()
			d := net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}
			raw, err := d.DialContext(ctx, "tcp", p.addr)
			if err != nil {
				p.mu.Lock()
				p.active--
				p.cond.Signal()
				p.mu.Unlock()
				return nil, err
			}
			return &connItem{
				raw:      raw,
				r:        bufio.NewReaderSize(raw, 8*1024),
				w:        bufio.NewWriterSize(raw, 8*1024),
				lastUsed: time.Now(),
			}, nil
		}
		p.cond.Wait()
	}
}

func (p *Pool) release(c *connItem) {
	if c == nil {
		return
	}
	p.mu.Lock()
	p.active--
	if p.closed || c.broken || len(p.idle) >= p.maxOpen {
		p.cond.Signal()
		p.mu.Unlock()
		_ = c.raw.Close()
		return
	}
	c.lastUsed = time.Now()
	p.idle = append(p.idle, c)
	p.cond.Signal()
	p.mu.Unlock()
}

func (p *Pool) Do(ctx context.Context, args ...string) (string, error) {
	c, err := p.acquire(ctx)
	if err != nil {
		return "", err
	}
	defer p.release(c)

	if deadline, ok := ctx.Deadline(); ok {
		_ = c.raw.SetDeadline(deadline)
		defer func() { _ = c.raw.SetDeadline(time.Time{}) }()
	}

	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("*%d\r\n", len(args)))
	for _, a := range args {
		sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(a), a))
	}
	if _, err := c.w.WriteString(sb.String()); err != nil {
		c.broken = true
		return "", err
	}
	if err := c.w.Flush(); err != nil {
		c.broken = true
		return "", err
	}
	res, err := readResp(c.r)
	if err != nil {
		if !strings.HasPrefix(err.Error(), "rediswire: ") {
			c.broken = true
		}
		return "", err
	}
	return res, nil
}

func readResp(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if len(line) == 0 {
		return "", errors.New("empty response")
	}
	switch line[0] {
	case '+', ':':
		return line[1:], nil
	case '-':
		return "", errors.New("rediswire: " + line[1:])
	case '$':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return "", err
		}
		if n < 0 {
			return "", nil
		}
		if n > 64<<20 {
			return "", errors.New("rediswire: bulk string too large")
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return "", err
		}
		return string(buf[:n]), nil
	default:
		return line, nil
	}
}

func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	conns := p.idle
	p.idle = nil
	p.cond.Broadcast()
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.raw.Close()
	}
}
