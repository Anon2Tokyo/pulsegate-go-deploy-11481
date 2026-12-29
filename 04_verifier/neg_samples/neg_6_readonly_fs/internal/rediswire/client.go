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

// Pool is a bounded channel-semaphore Redis RESP2 connection pool (D5 fix, Solution A).
type Pool struct {
	addr    string
	maxOpen int
	idleTTL time.Duration
	sem     chan struct{}
	idle    chan *connItem
	mu      sync.Mutex
	closed  bool
}

func NewPool(addr string, maxOpen int) *Pool {
	if maxOpen <= 0 {
		maxOpen = 8
	}
	return &Pool{
		addr:    addr,
		maxOpen: maxOpen,
		idleTTL: 30 * time.Second,
		sem:     make(chan struct{}, maxOpen),
		idle:    make(chan *connItem, maxOpen),
	}
}

func (p *Pool) acquire(ctx context.Context) (*connItem, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, errors.New("rediswire: pool closed")
	}
	p.mu.Unlock()

	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	for {
		select {
		case c := <-p.idle:
			if c.broken || time.Since(c.lastUsed) > p.idleTTL {
				_ = c.raw.Close()
				continue
			}
			return c, nil
		default:
			d := net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}
			raw, err := d.DialContext(ctx, "tcp", p.addr)
			if err != nil {
				<-p.sem
				return nil, err
			}
			return &connItem{
				raw:      raw,
				r:        bufio.NewReaderSize(raw, 8*1024),
				w:        bufio.NewWriterSize(raw, 8*1024),
				lastUsed: time.Now(),
			}, nil
		}
	}
}

func (p *Pool) release(c *connItem) {
	if c == nil {
		return
	}
	defer func() { <-p.sem }()

	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()

	if closed || c.broken {
		_ = c.raw.Close()
		return
	}
	c.lastUsed = time.Now()
	select {
	case p.idle <- c:
	default:
		_ = c.raw.Close()
	}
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
		// Protocol or I/O error makes the stream unsynchronized; discard connection.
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
	p.mu.Unlock()
	for {
		select {
		case c := <-p.idle:
			_ = c.raw.Close()
		default:
			return
		}
	}
}
