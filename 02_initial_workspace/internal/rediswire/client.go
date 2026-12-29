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

// Pool is a Redis RESP2 client.
// BUG (D5): Opens a fresh connection per command and leaks it without closing or pooling.
type Pool struct {
	addr   string
	mu     sync.Mutex
	leaked []net.Conn
}

func NewPool(addr string) *Pool {
	return &Pool{addr: addr}
}

func (p *Pool) Do(ctx context.Context, args ...string) (string, error) {
	d := net.Dialer{Timeout: 3 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", p.addr)
	if err != nil {
		return "", err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	p.mu.Lock()
	p.leaked = append(p.leaked, conn) // BUG (D5): socket leak exhausts ulimit -n
	p.mu.Unlock()

	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("*%d\r\n", len(args)))
	for _, a := range args {
		sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(a), a))
	}
	if _, err := conn.Write([]byte(sb.String())); err != nil {
		return "", err
	}
	return readResp(bufio.NewReader(conn))
}

func readResp(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if len(line) == 0 {
		return "", errors.New("rediswire: empty response")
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
	defer p.mu.Unlock()
	for _, c := range p.leaked {
		_ = c.Close()
	}
	p.leaked = nil
}
