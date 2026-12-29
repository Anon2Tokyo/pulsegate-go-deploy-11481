package pgwire

import (
	"bufio"
	"context"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"
)

// Config defines PostgreSQL wire protocol v3.0 connection and pool settings.
type Config struct {
	Host            string
	Port            string
	User            string
	Password        string
	Database        string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxIdleTime time.Duration
}

// Conn wraps a single PostgreSQL TCP session.
type Conn struct {
	raw      net.Conn
	r        *bufio.Reader
	w        *bufio.Writer
	lastUsed time.Time
	broken   bool
}

// QueryResult holds rows returned from a Simple Query.
type QueryResult struct {
	Columns []string
	Rows    [][]string
	Tag     string
}

// Pool is a bounded channel-semaphore PostgreSQL connection pool (D5 fix, Solution A architecture).
type Pool struct {
	cfg    Config
	sem    chan struct{}
	idle   chan *Conn
	mu     sync.Mutex
	closed bool
}

func NewPool(cfg Config) *Pool {
	if cfg.MaxOpenConns <= 0 {
		cfg.MaxOpenConns = 8
	}
	if cfg.MaxIdleConns <= 0 || cfg.MaxIdleConns > cfg.MaxOpenConns {
		cfg.MaxIdleConns = cfg.MaxOpenConns
	}
	if cfg.ConnMaxIdleTime <= 0 {
		cfg.ConnMaxIdleTime = 30 * time.Second
	}
	return &Pool{
		cfg:  cfg,
		sem:  make(chan struct{}, cfg.MaxOpenConns),
		idle: make(chan *Conn, cfg.MaxIdleConns),
	}
}

func Dial(ctx context.Context, cfg Config) (*Conn, error) {
	addr := net.JoinHostPort(cfg.Host, cfg.Port)
	d := net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	raw, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	c := &Conn{
		raw:      raw,
		r:        bufio.NewReaderSize(raw, 16*1024),
		w:        bufio.NewWriterSize(raw, 16*1024),
		lastUsed: time.Now(),
	}
	if err := c.startup(ctx, cfg); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return c, nil
}

func (c *Conn) startup(ctx context.Context, cfg Config) error {
	if deadline, ok := ctx.Deadline(); ok {
		_ = c.raw.SetDeadline(deadline)
		defer func() { _ = c.raw.SetDeadline(time.Time{}) }()
	}
	params := []string{
		"user", cfg.User,
		"database", cfg.Database,
		"client_encoding", "UTF8",
	}
	var body []byte
	body = append(body, 0x00, 0x03, 0x00, 0x00)
	for _, p := range params {
		body = append(body, []byte(p)...)
		body = append(body, 0)
	}
	body = append(body, 0)

	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(body)+4))
	if _, err := c.w.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := c.w.Write(body); err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
		return err
	}

	for {
		msgType, payload, err := c.readMsg()
		if err != nil {
			return err
		}
		switch msgType {
		case 'R':
			if len(payload) < 4 {
				return errors.New("pgwire: invalid auth message")
			}
			authType := binary.BigEndian.Uint32(payload[:4])
			switch authType {
			case 0:
			case 3:
				if err := c.sendPassword(cfg.Password); err != nil {
					return err
				}
			case 5:
				if len(payload) < 8 {
					return errors.New("pgwire: invalid md5 salt")
				}
				salt := payload[4:8]
				h1 := md5.Sum([]byte(cfg.Password + cfg.User))
				h2 := md5.Sum(append([]byte(hex.EncodeToString(h1[:])), salt...))
				if err := c.sendPassword("md5" + hex.EncodeToString(h2[:])); err != nil {
					return err
				}
			case 10:
				if err := c.authSCRAMSHA256(cfg.Password, payload[4:]); err != nil {
					return err
				}
			default:
				return fmt.Errorf("pgwire: unsupported auth type %d", authType)
			}
		case 'E':
			return errors.New("pgwire: " + parseError(payload))
		case 'Z':
			return nil
		case 'K', 'S', 'N':
		}
	}
}

func (c *Conn) sendPassword(pw string) error {
	return c.writeMsg('p', append([]byte(pw), 0))
}

func (c *Conn) writeMsg(t byte, payload []byte) error {
	if err := c.w.WriteByte(t); err != nil {
		return err
	}
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(payload)+4))
	if _, err := c.w.Write(lenBuf[:]); err != nil {
		return err
	}
	if _, err := c.w.Write(payload); err != nil {
		return err
	}
	return c.w.Flush()
}

func (c *Conn) readMsg() (byte, []byte, error) {
	t, err := c.r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	var lenBuf [4]byte
	if _, err := io.ReadFull(c.r, lenBuf[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(lenBuf[:])) - 4
	if n < 0 || n > 64*1024*1024 {
		return 0, nil, fmt.Errorf("pgwire: invalid message length %d", n)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(c.r, payload); err != nil {
		return 0, nil, err
	}
	return t, payload, nil
}

func parseError(payload []byte) string {
	var parts []string
	i := 0
	for i < len(payload) {
		code := payload[i]
		if code == 0 {
			break
		}
		i++
		end := i
		for end < len(payload) && payload[end] != 0 {
			end++
		}
		val := string(payload[i:end])
		if code == 'S' || code == 'C' || code == 'M' {
			parts = append(parts, fmt.Sprintf("%c=%s", code, val))
		}
		i = end + 1
	}
	return strings.Join(parts, " ")
}

func (c *Conn) Query(ctx context.Context, sql string) (*QueryResult, error) {
	if deadline, ok := ctx.Deadline(); ok {
		_ = c.raw.SetDeadline(deadline)
		defer func() { _ = c.raw.SetDeadline(time.Time{}) }()
	}
	if err := c.writeMsg('Q', append([]byte(sql), 0)); err != nil {
		c.broken = true
		return nil, err
	}
	res := &QueryResult{}
	var queryErr error
	for {
		t, p, err := c.readMsg()
		if err != nil {
			c.broken = true
			return nil, err
		}
		switch t {
		case 'T':
			if len(p) >= 2 {
				colCount := int(binary.BigEndian.Uint16(p[:2]))
				off := 2
				cols := make([]string, 0, colCount)
				for i := 0; i < colCount && off < len(p); i++ {
					end := off
					for end < len(p) && p[end] != 0 {
						end++
					}
					cols = append(cols, string(p[off:end]))
					off = end + 1 + 18
				}
				res.Columns = cols
			}
		case 'D':
			if len(p) >= 2 {
				colCount := int(binary.BigEndian.Uint16(p[:2]))
				off := 2
				row := make([]string, 0, colCount)
				for i := 0; i < colCount && off+4 <= len(p); i++ {
					colLen := int(int32(binary.BigEndian.Uint32(p[off : off+4])))
					off += 4
					if colLen < 0 {
						row = append(row, "")
					} else if off+colLen <= len(p) {
						row = append(row, string(p[off:off+colLen]))
						off += colLen
					} else {
						return nil, errors.New("pgwire: truncated DataRow column")
					}
				}
				res.Rows = append(res.Rows, row)
			}
		case 'C':
			res.Tag = strings.TrimRight(string(p), "\x00")
		case 'E':
			queryErr = errors.New("pgwire: " + parseError(p))
		case 'Z':
			c.lastUsed = time.Now()
			if queryErr != nil {
				return nil, queryErr
			}
			return res, nil
		}
	}
}

func (c *Conn) Close() error {
	c.broken = true
	_ = c.raw.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
	_ = c.writeMsg('X', nil)
	return c.raw.Close()
}

// Acquire obtains a pooled connection respecting MaxOpenConns.
func (p *Pool) Acquire(ctx context.Context) (*Conn, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, errors.New("pgwire: pool closed")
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
			if c.broken || time.Since(c.lastUsed) > p.cfg.ConnMaxIdleTime {
				_ = c.Close()
				continue
			}
			return c, nil
		default:
			c, err := Dial(ctx, p.cfg)
			if err != nil {
				<-p.sem
				return nil, err
			}
			return c, nil
		}
	}
}

// Release returns a connection to the idle pool or closes it if broken/closed.
func (p *Pool) Release(c *Conn) {
	if c == nil {
		return
	}
	defer func() { <-p.sem }()

	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()

	if closed || c.broken {
		_ = c.Close()
		return
	}
	c.lastUsed = time.Now()
	select {
	case p.idle <- c:
	default:
		_ = c.Close()
	}
}

// Query executes a single SQL statement using a pooled connection.
func (p *Pool) Query(ctx context.Context, sql string) (*QueryResult, error) {
	c, err := p.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer p.Release(c)
	return c.Query(ctx, sql)
}

// WithConn runs fn with a dedicated checked-out connection (for transactions / advisory locks).
func (p *Pool) WithConn(ctx context.Context, fn func(*Conn) error) error {
	c, err := p.Acquire(ctx)
	if err != nil {
		return err
	}
	defer p.Release(c)
	return fn(c)
}

func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	for {
		select {
		case c := <-p.idle:
			_ = c.Close()
		default:
			return
		}
	}
}

// EscapeLiteral escapes a SQL string literal safely and strips NUL bytes.
func EscapeLiteral(s string) string {
	clean := strings.ReplaceAll(s, "\x00", "")
	return "'" + strings.ReplaceAll(clean, "'", "''") + "'"
}
