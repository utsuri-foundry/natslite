// Package natslite is a small NATS client for JetStream pull consumers.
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
	"time"
)

const DefaultTimeout = 5 * time.Second

const (
	defaultMaxPayload = 1 << 20
	maxPayloadCap     = 64 << 20
	maxControlLine    = 64 << 10
	inboxSID          = "1"
)

var errLinkDead = errors.New("natslite: connection died")

// Client serves one goroutine at a time.
type Client struct {
	// Addr is host:port, as Address returns it.
	Addr     string
	Name     string
	User     string
	Password string
	Timeout  time.Duration

	link *link
	seq  int
	sid  int
}

// Address refuses a URL with credentials without repeating it.
func Address(url string) (string, error) {
	first, _, _ := strings.Cut(strings.TrimSpace(url), ",")
	addr := strings.TrimPrefix(first, "nats://")
	if addr == "" || strings.ContainsAny(addr, "/@ \t\r\n") {
		return "", errors.New("natslite: the address is not nats://host:port")
	}
	if _, _, err := net.SplitHostPort(addr); err != nil {
		host := strings.TrimSuffix(strings.TrimPrefix(addr, "["), "]")
		addr = net.JoinHostPort(host, "4222")
	}
	if host, _, err := net.SplitHostPort(addr); err != nil || host == "" {
		return "", errors.New("natslite: the address is not nats://host:port")
	}
	return addr, nil
}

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
		c.link, c.seq, c.sid = l, 0, 1
	}
	return c.link, nil
}

func (c *Client) request(l *link) string {
	c.seq++
	return l.inbox + "." + strconv.Itoa(c.seq)
}

// A failed write may have sent part of a line, so the connection goes.
func (c *Client) send(ctx context.Context, l *link, s string) error {
	if err := l.write(ctx, s); err != nil {
		c.Close()
		return fmt.Errorf("%w: %w", errLinkDead, err)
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
	conn net.Conn
	// wmu is a lock a writer can stop waiting for when its context ends.
	wmu        chan struct{}
	inbox      string
	maxPayload int
	timeout    time.Duration
	password   string
	replies    chan reply
	dead       chan struct{}
	err        error
}

type reply struct {
	sid         string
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
	if host, _, err := net.SplitHostPort(c.Addr); err != nil || host == "" || strings.ContainsAny(c.Addr, "@/ \t\r\n") {
		return nil, errors.New("natslite: Addr is not host:port")
	}
	d := net.Dialer{Timeout: c.timeout()}
	conn, err := d.DialContext(ctx, "tcp", c.Addr)
	if err != nil {
		return nil, fmt.Errorf("natslite: %w", err)
	}
	deadline := time.Now().Add(c.timeout())
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = conn.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Unix(1, 0)) })
	l, r, err := handshake(conn, c)
	if !stop() || err != nil {
		conn.Close()
		if err := ctxErr(ctx); err != nil {
			return nil, err
		}
		if err == nil {
			err = errors.New("natslite: handshake interrupted")
		}
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	go l.read(r)
	return l, nil
}

func handshake(conn net.Conn, c *Client) (*link, *bufio.Reader, error) {
	r := bufio.NewReaderSize(conn, maxControlLine)
	line, err := readLine(r)
	if err != nil || !strings.HasPrefix(line, "INFO ") {
		return nil, nil, fmt.Errorf("natslite: %s did not greet as NATS", c.Addr)
	}
	var in info
	if err := json.Unmarshal([]byte(strings.TrimSpace(line[5:])), &in); err != nil {
		return nil, nil, fmt.Errorf("natslite: unreadable greeting: %w", err)
	}
	if in.TLSRequired {
		return nil, nil, errors.New("natslite: the server requires TLS, which this client does not speak")
	}
	if !in.Headers {
		return nil, nil, errors.New("natslite: the server does not support headers")
	}
	limit := in.MaxPayload
	if limit <= 0 {
		limit = defaultMaxPayload
	}
	limit = min(limit, maxPayloadCap)
	hello, _ := json.Marshal(connect{Headers: true, NoResponders: true, Protocol: 1, Lang: "go", Name: c.Name, User: c.User, Pass: c.Password})
	if _, err := conn.Write([]byte("CONNECT " + string(hello) + "\r\nPING\r\n")); err != nil {
		return nil, nil, fmt.Errorf("natslite: %w", err)
	}
	for {
		line, err := readLine(r)
		if err != nil {
			return nil, nil, fmt.Errorf("natslite: %w", err)
		}
		if strings.HasPrefix(line, "-ERR") {
			return nil, nil, fmt.Errorf("natslite: refused: %s", serverText(line[4:], c.Password))
		}
		if strings.HasPrefix(line, "PONG") {
			break
		}
	}
	l := &link{conn: conn, inbox: "_INBOX." + NewID(), maxPayload: limit, timeout: c.timeout(), password: c.Password, wmu: make(chan struct{}, 1), replies: make(chan reply, 16), dead: make(chan struct{})}
	if _, err := conn.Write([]byte("SUB " + l.inbox + ".* " + inboxSID + "\r\n")); err != nil {
		return nil, nil, fmt.Errorf("natslite: %w", err)
	}
	return l, r, nil
}

// readLine refuses a line longer than the buffer: a broken server must not
// make the client hold an unbounded line.
func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return "", errors.New("protocol line too long")
	}
	return string(line), err
}

func (l *link) close() {
	l.conn.Close()
	<-l.dead
}

func (l *link) write(ctx context.Context, s string) error {
	select {
	case l.wmu <- struct{}{}:
	case <-ctx.Done():
		return ctxErr(ctx)
	}
	defer func() { <-l.wmu }()
	if err := ctxErr(ctx); err != nil {
		return err
	}
	deadline := time.Now().Add(l.timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = l.conn.SetWriteDeadline(deadline)
	fired := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(fired)
		_ = l.conn.SetWriteDeadline(time.Unix(1, 0))
	})
	_, err := io.WriteString(l.conn, s)
	if !stop() {
		// A callback already running would otherwise move the next writer's
		// deadline once the lock is released.
		<-fired
	}
	if err == nil {
		return nil
	}
	if cerr := ctxErr(ctx); cerr != nil {
		return cerr
	}
	return err
}

// ctxErr also reports a deadline that passed: the socket deadline set from
// it can fire a moment before the context says so.
func ctxErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); ok && !time.Now().Before(d) {
		return context.DeadlineExceeded
	}
	return nil
}

func (l *link) read(r *bufio.Reader) {
	defer close(l.dead)
	for {
		line, err := readLine(r)
		if err != nil {
			l.err = fmt.Errorf("connection lost: %w", err)
			l.conn.Close()
			return
		}
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		switch f[0] {
		case "PING":
			if err := l.write(context.Background(), "PONG\r\n"); err != nil {
				l.err = err
				return
			}
		case "-ERR":
			l.err = fmt.Errorf("server error: %s", serverText(strings.TrimPrefix(line, "-ERR"), l.password))
			return
		case "MSG", "HMSG":
			rp, err := message(f, r, l.maxPayload)
			if err != nil {
				l.err = err
				l.conn.Close()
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
	rp := reply{subject: f[1], sid: f[2], data: body[hsize:total]}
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

// serverText is what an error may repeat of the server's words: printable
// ASCII, short, and never the password, which a broken server could echo.
func serverText(s, password string) string {
	printable := func(s string) string {
		return strings.Map(func(r rune) rune {
			if r < ' ' || r > '~' {
				return -1
			}
			return r
		}, s)
	}
	s = printable(strings.TrimSpace(s))
	if p := printable(password); p != "" {
		s = strings.ReplaceAll(s, p, "[redacted]")
	}
	if len(s) > 200 {
		s = s[:200]
	}
	return s
}
