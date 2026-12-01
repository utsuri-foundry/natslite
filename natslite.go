// Package natslite is a small NATS client for services that publish to
// JetStream and read it through durable pull consumers, with only the
// standard library.
package natslite

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultTimeout is a Client's Timeout when it sets none.
const DefaultTimeout = 5 * time.Second

const (
	defaultMaxPayload = 1 << 20
	maxPayloadCap     = 64 << 20
)

var errLinkDead = errors.New("natslite: connection died")

// Client is one connection to a NATS server, made on first use and again
// after a failure. It serves one goroutine at a time.
type Client struct {
	// Addr is host:port, as Address returns it.
	Addr string
	// Name shows in the server's monitoring.
	Name     string
	User     string
	Password string
	// Timeout bounds connecting and each answer beyond the caller's own wait.
	Timeout time.Duration

	link *link
	seq  int
}

// Address returns host:port of the first URL of a NATS URL list, the port
// 4222 by default. It refuses a URL with credentials without repeating it.
func Address(url string) (string, error) {
	first, _, _ := strings.Cut(strings.TrimSpace(url), ",")
	addr := strings.TrimPrefix(first, "nats://")
	if addr == "" || strings.ContainsAny(addr, "/@ \t\r\n") {
		return "", errors.New("natslite: the address is not nats://host:port")
	}
	if _, _, err := net.SplitHostPort(addr); err != nil {
		addr = net.JoinHostPort(addr, "4222")
	}
	return addr, nil
}

// Close drops the connection; the next call makes a new one.
func (c *Client) Close() {
	if c.link != nil {
		c.link.close()
		c.link = nil
	}
}

func (c *Client) timeout() time.Duration {
	if c.Timeout <= 0 {
		return DefaultTimeout
	}
	return c.Timeout
}

func (c *Client) connected(ctx context.Context) (*link, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.link == nil {
		l, err := dial(ctx, c)
		if err != nil {
			return nil, err
		}
		c.link, c.seq = l, 0
	}
	return c.link, nil
}

func (c *Client) request(l *link) string {
	c.seq++
	return l.inbox + "." + strconv.Itoa(c.seq)
}

func (c *Client) send(l *link, s string) error {
	if err := l.write(s); err != nil {
		c.Close()
		return fmt.Errorf("%w: %v", errLinkDead, err)
	}
	return nil
}

// await drops the connection when nothing comes in time, but not when ctx
// ends: the caller's deadline says nothing about the connection.
func (c *Client) await(ctx context.Context, l *link, want func(reply) bool, timeout time.Duration) (reply, error) {
	wait := time.NewTimer(timeout)
	defer wait.Stop()
	for {
		select {
		case r := <-l.replies:
			if want(r) {
				return r, nil
			}
		case <-l.dead:
			c.Close()
			return reply{}, fmt.Errorf("%w: %v", errLinkDead, l.err)
		case <-wait.C:
			c.Close()
			return reply{}, errors.New("natslite: no answer in time")
		case <-ctx.Done():
			return reply{}, ctx.Err()
		}
	}
}

// The reader goroutine owns err until it closes dead.
type link struct {
	conn       net.Conn
	wmu        sync.Mutex
	inbox      string
	maxPayload int
	replies    chan reply
	dead       chan struct{}
	err        error
}

type reply struct {
	subject     string
	reply       string
	status      string
	description string
	header      map[string]string
	data        []byte
}

type info struct {
	MaxPayload  int  `json:"max_payload"`
	TLSRequired bool `json:"tls_required"`
	Headers     bool `json:"headers"`
}

type connect struct {
	Verbose      bool   `json:"verbose"`
	Pedantic     bool   `json:"pedantic"`
	Headers      bool   `json:"headers"`
	NoResponders bool   `json:"no_responders"`
	Protocol     int    `json:"protocol"`
	Lang         string `json:"lang"`
	Name         string `json:"name,omitempty"`
	User         string `json:"user,omitempty"`
	Pass         string `json:"pass,omitempty"`
}

func dial(ctx context.Context, c *Client) (*link, error) {
	d := net.Dialer{Timeout: c.timeout()}
	conn, err := d.DialContext(ctx, "tcp", c.Addr)
	if err != nil {
		return nil, fmt.Errorf("natslite: %w", err)
	}
	fail := func(err error) (*link, error) {
		conn.Close()
		return nil, err
	}
	deadline := time.Now().Add(c.timeout())
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = conn.SetDeadline(deadline)
	r := bufio.NewReader(conn)
	line, err := r.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "INFO ") {
		return fail(fmt.Errorf("natslite: %s did not greet as NATS", c.Addr))
	}
	var in info
	if err := json.Unmarshal([]byte(strings.TrimSpace(line[5:])), &in); err != nil {
		return fail(fmt.Errorf("natslite: unreadable greeting: %w", err))
	}
	if in.TLSRequired {
		return fail(errors.New("natslite: the server requires TLS, which this client does not speak"))
	}
	if !in.Headers {
		return fail(errors.New("natslite: the server does not support headers"))
	}
	limit := in.MaxPayload
	if limit <= 0 {
		limit = defaultMaxPayload
	}
	limit = min(limit, maxPayloadCap)
	hello, _ := json.Marshal(connect{Headers: true, NoResponders: true, Protocol: 1, Lang: "go", Name: c.Name, User: c.User, Pass: c.Password})
	if _, err := conn.Write([]byte("CONNECT " + string(hello) + "\r\nPING\r\n")); err != nil {
		return fail(fmt.Errorf("natslite: %w", err))
	}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return fail(fmt.Errorf("natslite: %w", err))
		}
		if strings.HasPrefix(line, "-ERR") {
			return fail(fmt.Errorf("natslite: refused: %s", strings.TrimSpace(line[4:])))
		}
		if strings.HasPrefix(line, "PONG") {
			break
		}
	}
	l := &link{conn: conn, inbox: "_INBOX." + NewID(), maxPayload: limit, replies: make(chan reply, 16), dead: make(chan struct{})}
	if _, err := conn.Write([]byte("SUB " + l.inbox + ".* 1\r\n")); err != nil {
		return fail(fmt.Errorf("natslite: %w", err))
	}
	_ = conn.SetDeadline(time.Time{})
	go l.read(r)
	return l, nil
}

func (l *link) close() {
	l.conn.Close()
	<-l.dead
}

func (l *link) write(s string) error {
	l.wmu.Lock()
	defer l.wmu.Unlock()
	_ = l.conn.SetWriteDeadline(time.Now().Add(DefaultTimeout))
	_, err := io.WriteString(l.conn, s)
	return err
}

func (l *link) read(r *bufio.Reader) {
	defer close(l.dead)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			l.err = fmt.Errorf("connection lost: %w", err)
			return
		}
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		switch f[0] {
		case "PING":
			if err := l.write("PONG\r\n"); err != nil {
				l.err = err
				return
			}
		case "-ERR":
			l.err = fmt.Errorf("server error: %s", strings.TrimSpace(strings.TrimPrefix(line, "-ERR")))
			return
		case "MSG", "HMSG":
			rp, err := message(f, r, l.maxPayload)
			if err != nil {
				l.err = err
				return
			}
			select {
			case l.replies <- rp:
			default:
				// A consumer's message dropped here comes again after its
				// acknowledgement wait.
			}
		}
	}
}

// MSG <subject> <sid> [reply] <size>
// HMSG <subject> <sid> [reply] <header size> <total size>
func message(f []string, r *bufio.Reader, limit int) (reply, error) {
	withHeader := f[0] == "HMSG"
	n := 4
	if withHeader {
		n = 5
	}
	if len(f) < n || len(f) > n+1 {
		return reply{}, fmt.Errorf("malformed %s", f[0])
	}
	total, err := strconv.Atoi(f[len(f)-1])
	if err != nil || total < 0 || total > limit {
		return reply{}, fmt.Errorf("malformed %s size", f[0])
	}
	hsize := 0
	if withHeader {
		if hsize, err = strconv.Atoi(f[len(f)-2]); err != nil || hsize < 0 || hsize > total {
			return reply{}, fmt.Errorf("malformed %s header size", f[0])
		}
	}
	body := make([]byte, total+2)
	if _, err := io.ReadFull(r, body); err != nil {
		return reply{}, fmt.Errorf("connection lost: %w", err)
	}
	rp := reply{subject: f[1], data: body[hsize:total]}
	if len(f) == n+1 {
		rp.reply = f[3]
	}
	if withHeader {
		rp.status, rp.description, rp.header = parseHeader(string(body[:hsize]))
	}
	return rp, nil
}

func parseHeader(h string) (status, description string, header map[string]string) {
	lines := strings.Split(h, "\r\n")
	if s := strings.Fields(lines[0]); len(s) > 1 {
		status, description = s[1], strings.Join(s[2:], " ")
	}
	header = map[string]string{}
	for _, line := range lines[1:] {
		k, v, ok := strings.Cut(line, ":")
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			continue
		}
		if _, seen := header[k]; !seen {
			header[k] = strings.TrimSpace(v)
		}
	}
	return status, description, header
}

// NewID returns a random message id.
func NewID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func token(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

func validSubject(s string) bool {
	if s == "" {
		return false
	}
	for _, t := range strings.Split(s, ".") {
		if t == "" || t == "*" || t == ">" {
			return false
		}
		for _, r := range t {
			if r <= ' ' || r == 0x7f {
				return false
			}
		}
	}
	return true
}
