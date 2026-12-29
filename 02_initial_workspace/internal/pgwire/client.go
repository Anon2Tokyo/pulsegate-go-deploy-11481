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

// Config defines connection settings for PostgreSQL wire protocol v3.0.
type Config struct {
	Host     string
	Port     string
	User     string
	Password string
	Database string
}

// Conn wraps a single PostgreSQL TCP session.
type Conn struct {
	raw net.Conn
	r   *bufio.Reader
	w   *bufio.Writer
}

// QueryResult holds rows returned from a Simple Query.
type QueryResult struct {
	Columns []string
	Rows    [][]string
	Tag     string
}

// Pool manages PostgreSQL connections.
// BUG (D5): Unbounded connections with no reuse and leaked connections under load.
type Pool struct {
	cfg    Config
	mu     sync.Mutex
	leaked []*Conn
	closed bool
}

func NewPool(cfg Config) *Pool {
	return &Pool{cfg: cfg}
}

func Dial(ctx context.Context, cfg Config) (*Conn, error) {
	addr := net.JoinHostPort(cfg.Host, cfg.Port)
	d := net.Dialer{Timeout: 5 * time.Second}
	raw, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	c := &Conn{
		raw: raw,
		r:   bufio.NewReaderSize(raw, 16*1024),
		w:   bufio.NewWriterSize(raw, 16*1024),
	}
	if err := c.startup(cfg); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return c, nil
}

func (c *Conn) startup(cfg Config) error {
	params := []string{
		"user", cfg.User,
		"database", cfg.Database,
		"client_encoding", "UTF8",
	}
	var body []byte
	body = append(body, 0x00, 0x03, 0x00, 0x00) // protocol 3.0
	for _, p := range params {
		body = append(body, []byte(p)...)
		body = append(body, 0)
	}
	body = append(body, 0)

	length := uint32(len(body) + 4)
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], length)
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
			case 0: // AuthenticationOk
			case 3: // CleartextPassword
				if err := c.sendPassword(cfg.Password); err != nil {
					return err
				}
			case 5: // MD5Password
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
			// BackendKeyData, ParameterStatus, NoticeResponse
		}
	}
}

func (c *Conn) sendPassword(pw string) error {
	payload := append([]byte(pw), 0)
	return c.writeMsg('p', payload)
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
	payload := append([]byte(sql), 0)
	if err := c.writeMsg('Q', payload); err != nil {
		return nil, err
	}
	res := &QueryResult{}
	var queryErr error
	for {
		t, p, err := c.readMsg()
		if err != nil {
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
					}
				}
				res.Rows = append(res.Rows, row)
			}
		case 'C':
			res.Tag = strings.TrimRight(string(p), "\x00")
		case 'E':
			queryErr = errors.New("pgwire: " + parseError(p))
		case 'Z':
			if queryErr != nil {
				return nil, queryErr
			}
			return res, nil
		}
	}
}

func (c *Conn) Close() error {
	_ = c.writeMsg('X', nil)
	return c.raw.Close()
}

// Query opens a fresh TCP connection on every call and never closes or reuses it (BUG D5).
func (p *Pool) Query(ctx context.Context, sql string) (*QueryResult, error) {
	c, err := Dial(ctx, p.cfg)
	if err != nil {
		return nil, err
	}
	res, err := c.Query(ctx, sql)
	p.mu.Lock()
	p.leaked = append(p.leaked, c) // BUG (D5): intentionally leaks open sockets until ulimit -n exhaustion
	p.mu.Unlock()
	return res, err
}

func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for _, c := range p.leaked {
		_ = c.Close()
	}
	p.leaked = nil
}

// EscapeLiteral escapes a SQL string literal safely.
func EscapeLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
