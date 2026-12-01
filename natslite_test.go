package natslite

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
	"testing"
	"time"
)

// fakeServer speaks enough NATS to exercise the client. Publishes are
// confirmed by a stream "S", except on the subject no.stream (no responders)
// and refused.subject (a stream error). Each fetch request takes the next
// scripted answer:
//
//   - msg: a stored message with headers and an acknowledgement subject
//   - plain: the same without headers
//   - 404, 408, 409, 503: that status
//   - hb: an idle heartbeat (100), then a message
//   - late: the 408 of an earlier request, then a message
//   - ping: a PING, then a message once the PONG came back
//   - big: a message larger than the server's limit
//   - silent: nothing
//   - drop: the connection closes
//
// With no answer left a fetch gets 404.
type fakeServer struct {
	ln       net.Listener
	greeting string
	refuse   bool

	mu        sync.Mutex
	answers   []string
	connects  []string
	published []string
	acks      []string
	pongs     int
	conns     []net.Conn
	seen      map[string]bool
}

func newServer(t *testing.T, answers ...string) *fakeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeServer{ln: ln, greeting: `{"server_id":"fake","headers":true,"max_payload":1048576}`, answers: answers, seen: map[string]bool{}}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns = append(s.conns, c)
			s.mu.Unlock()
			go s.serve(c)
		}
	}()
	return s
}

func (s *fakeServer) client() *Client {
	return &Client{Addr: s.ln.Addr().String(), Name: "test", User: "u", Password: "secret-pw", Timeout: time.Second}
}

func (s *fakeServer) next() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.answers) == 0 {
		return "404"
	}
	a := s.answers[0]
	s.answers = s.answers[1:]
	return a
}

func (s *fakeServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

func (s *fakeServer) serve(c net.Conn) {
	defer c.Close()
	var wmu sync.Mutex
	out := func(format string, args ...any) {
		wmu.Lock()
		defer wmu.Unlock()
		fmt.Fprintf(c, format, args...)
	}
	s.mu.Lock()
	greeting, refuse := s.greeting, s.refuse
	s.mu.Unlock()
	out("INFO %s\r\n", greeting)
	r := bufio.NewReader(c)
	status := func(to, line string) {
		h := "NATS/1.0 " + line + "\r\n\r\n"
		out("HMSG %s 1 %d %d\r\n%s\r\n", to, len(h), len(h), h)
	}
	stored := func() {
		h := "NATS/1.0\r\nNats-Msg-Id: m1\r\nNats-Msg-Id: m2\r\n\r\n"
		body := `{"event":"created"}`
		out("HMSG company.files.utsuri.created 1 $JS.ACK.S.c.2.7.3.1700000000000000000.4 %d %d\r\n%s%s\r\n", len(h), len(h)+len(body), h, body)
	}
	pong := make(chan struct{}, 1)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		switch f[0] {
		case "CONNECT":
			s.mu.Lock()
			s.connects = append(s.connects, strings.TrimSpace(line[8:]))
			s.mu.Unlock()
			if refuse {
				out("-ERR 'Authorization Violation'\r\n")
				return
			}
		case "PING":
			out("PONG\r\n")
		case "PONG":
			s.mu.Lock()
			s.pongs++
			s.mu.Unlock()
			pong <- struct{}{}
		case "HPUB":
			hsize, _ := strconv.Atoi(f[3])
			total, _ := strconv.Atoi(f[4])
			body := make([]byte, total+2)
			if _, err := io.ReadFull(r, body); err != nil {
				return
			}
			header, data := string(body[:hsize]), string(body[hsize:total])
			s.mu.Lock()
			s.published = append(s.published, f[1]+"|"+header+"|"+data)
			_, id, _ := strings.Cut(header, "Nats-Msg-Id: ")
			id, _, _ = strings.Cut(id, "\r\n")
			dup := id != "" && s.seen[id]
			s.seen[id] = true
			n := len(s.published)
			s.mu.Unlock()
			switch f[1] {
			case "no.stream":
				status(f[2], "503")
			case "refused.subject":
				a := `{"error":{"code":400,"description":"too big"}}`
				out("MSG %s 1 %d\r\n%s\r\n", f[2], len(a), a)
			default:
				a := fmt.Sprintf(`{"stream":"S","seq":%d,"duplicate":%t}`, n, dup)
				out("MSG %s 1 %d\r\n%s\r\n", f[2], len(a), a)
			}
		case "PUB":
			size, _ := strconv.Atoi(f[len(f)-1])
			body := make([]byte, size+2)
			if _, err := io.ReadFull(r, body); err != nil {
				return
			}
			if strings.HasPrefix(f[1], "$JS.ACK.") {
				s.mu.Lock()
				s.acks = append(s.acks, f[1]+" "+string(body[:size]))
				s.mu.Unlock()
				continue
			}
			to := f[2]
			switch a := s.next(); a {
			case "msg":
				stored()
			case "plain":
				out("MSG company.x 1 $JS.ACK.S.c.1.8.4.1700000000000000000.0 2\r\nhi\r\n")
			case "hb":
				status(to, "100 Idle Heartbeat")
				stored()
			case "late":
				status(to[:strings.LastIndex(to, ".")]+".0", "408 Request Timeout")
				stored()
			case "ping":
				out("PING\r\n")
				go func() {
					<-pong
					stored()
				}()
			case "big":
				out("MSG company.x 1 $JS.ACK.S.c.1.8.4.1.0 2000000\r\n")
			case "silent":
			case "drop":
				return
			case "409":
				status(to, "409 Consumer Deleted")
			default:
				status(to, a)
			}
		}
	}
}

func TestAddress(t *testing.T) {
	for in, want := range map[string]string{
		"nats://broker:4222":                  "broker:4222",
		"broker":                              "broker:4222",
		" nats://broker:5222,nats://b2:4222 ": "broker:5222",
		"10.0.0.1:4222":                       "10.0.0.1:4222",
	} {
		if got, err := Address(in); err != nil || got != want {
			t.Errorf("Address(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"", "nats://user:pw@broker:4222", "nats://broker/x", "tls://a b"} {
		_, err := Address(in)
		if err == nil || strings.Contains(err.Error(), "pw") {
			t.Errorf("Address(%q) = %v, want a refusal that does not repeat it", in, err)
		}
	}
}

func TestPublishIsConfirmedByTheStream(t *testing.T) {
	s := newServer(t)
	c := s.client()
	defer c.Close()
	ctx := context.Background()
	ack, err := c.Publish(ctx, "company.x.created", "id-1", []byte(`{"a":1}`))
	if err != nil || ack.Stream != "S" || ack.Seq != 1 || ack.Duplicate {
		t.Fatalf("publish = %+v, %v", ack, err)
	}
	if ack, err := c.Publish(ctx, "company.x.created", "id-1", []byte(`{"a":1}`)); err != nil || !ack.Duplicate {
		t.Fatalf("second publish = %+v, %v; want a duplicate", ack, err)
	}
	if _, err := c.Publish(ctx, "company.x.created", "", []byte("x")); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.connects) != 1 || !strings.Contains(s.connects[0], `"user":"u"`) || !strings.Contains(s.connects[0], `"name":"test"`) || !strings.Contains(s.connects[0], `"headers":true`) {
		t.Fatalf("connect = %v", s.connects)
	}
	if s.published[0] != "company.x.created|NATS/1.0\r\nNats-Msg-Id: id-1\r\n\r\n|{\"a\":1}" || s.published[2] != "company.x.created|NATS/1.0\r\n\r\n|x" {
		t.Fatalf("published %q", s.published)
	}
}

func TestPublishRefusals(t *testing.T) {
	s := newServer(t)
	c := s.client()
	defer c.Close()
	ctx := context.Background()
	if _, err := c.Publish(ctx, "no.stream", "a", nil); !errors.Is(err, ErrNoStream) {
		t.Fatalf("no stream: %v", err)
	}
	var refused *Refused
	if _, err := c.Publish(ctx, "refused.subject", "b", nil); !errors.As(err, &refused) || refused.Code != 400 {
		t.Fatalf("refused: %v", err)
	}
	for _, subject := range []string{"", "a..b", "a.*", "a.>", "a b", "a\r\nPUB x"} {
		if _, err := c.Publish(ctx, subject, "c", nil); err == nil {
			t.Errorf("subject %q accepted", subject)
		}
	}
	if _, err := c.Publish(ctx, "a.b", "x\r\nInjected: 1", nil); err == nil {
		t.Error("an id with a line break was accepted")
	}
	if c.link == nil {
		t.Fatal("a refusal dropped the connection")
	}
}

func TestPublishRespectsTheServersLimit(t *testing.T) {
	s := newServer(t)
	s.mu.Lock()
	s.greeting = `{"headers":true,"max_payload":64}`
	s.mu.Unlock()
	c := s.client()
	defer c.Close()
	if _, err := c.Publish(context.Background(), "a.b", "id", make([]byte, 64)); err == nil || !strings.Contains(err.Error(), "limit of 64") {
		t.Fatalf("err = %v", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.published) != 0 {
		t.Fatalf("sent %q", s.published)
	}
}

func TestPublishDialsAgainWhenTheConnectionDiedUnnoticed(t *testing.T) {
	s := newServer(t)
	c := s.client()
	defer c.Close()
	ctx := context.Background()
	if _, err := c.Publish(ctx, "a.b", "id-1", nil); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.conns[0].Close()
	s.mu.Unlock()
	<-c.link.dead
	if _, err := c.Publish(ctx, "a.b", "id-2", nil); err != nil {
		t.Fatalf("publish after the server dropped the connection: %v", err)
	}
	if n := s.count(); n != 2 {
		t.Fatalf("connected %d times, want 2", n)
	}
}

func TestConnectRefusals(t *testing.T) {
	s := newServer(t)
	s.mu.Lock()
	s.refuse = true
	s.mu.Unlock()
	c := s.client()
	_, err := c.Publish(context.Background(), "a.b", "id", nil)
	if err == nil || !strings.Contains(err.Error(), "Authorization Violation") || strings.Contains(err.Error(), "secret-pw") {
		t.Fatalf("err = %v", err)
	}
	for _, greeting := range []string{`{"headers":true,"tls_required":true}`, `{"headers":false}`, `not json`} {
		s := newServer(t)
		s.mu.Lock()
		s.greeting = greeting
		s.mu.Unlock()
		if _, err := s.client().Fetch(context.Background(), "S", "c", time.Second); err == nil {
			t.Errorf("greeting %s accepted", greeting)
		}
	}
}

func TestFetchDeliversAMessageWithItsDetails(t *testing.T) {
	s := newServer(t, "msg", "plain")
	c := s.client()
	defer c.Close()
	ctx := context.Background()
	m, err := c.Fetch(ctx, "S", "c", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if m.Subject != "company.files.utsuri.created" || string(m.Data) != `{"event":"created"}` || m.Header["Nats-Msg-Id"] != "m1" {
		t.Fatalf("message %+v", m)
	}
	if meta, ok := m.Meta(); !ok || meta != (Meta{Stream: "S", Consumer: "c", Delivered: 2, StreamSeq: 7, Pending: 4}) {
		t.Fatalf("meta %+v %v", meta, ok)
	}
	m, err = c.Fetch(ctx, "S", "c", time.Second)
	if err != nil || m.Subject != "company.x" || string(m.Data) != "hi" || len(m.Header) != 0 {
		t.Fatalf("plain message %+v, %v", m, err)
	}
}

func TestFetchStatuses(t *testing.T) {
	var status *StatusError
	for _, c := range []struct {
		answer string
		check  func(error) bool
	}{
		{"404", func(err error) bool { return errors.Is(err, ErrNoMessage) }},
		{"408", func(err error) bool { return errors.Is(err, ErrNoMessage) }},
		{"503", func(err error) bool { return errors.Is(err, ErrNoConsumer) }},
		{"409", func(err error) bool {
			return errors.As(err, &status) && status.Code == "409" && status.Description == "Consumer Deleted"
		}},
		{"hb", func(err error) bool { return err == nil }},
		{"late", func(err error) bool { return err == nil }},
		{"ping", func(err error) bool { return err == nil }},
	} {
		s := newServer(t, c.answer)
		cl := s.client()
		if _, err := cl.Fetch(context.Background(), "S", "c", time.Second); !c.check(err) {
			t.Errorf("%s: %v", c.answer, err)
		}
		cl.Close()
	}
}

func TestFetchRefusesBadNames(t *testing.T) {
	c := newServer(t).client()
	defer c.Close()
	for _, names := range [][2]string{{"", "c"}, {"S", "a.b"}, {"S x", "c"}, {"S", "*"}} {
		if _, err := c.Fetch(context.Background(), names[0], names[1], time.Second); err == nil {
			t.Errorf("%q accepted", names)
		}
	}
	if _, err := c.Fetch(context.Background(), "S", "c", 0); err == nil {
		t.Error("a fetch without a wait was accepted")
	}
}

func TestACancelledFetchKeepsTheConnection(t *testing.T) {
	s := newServer(t, "silent", "msg")
	c := s.client()
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.Fetch(ctx, "S", "c", time.Minute); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	if _, err := c.Fetch(context.Background(), "S", "c", time.Second); err != nil {
		t.Fatal(err)
	}
	if n := s.count(); n != 1 {
		t.Fatalf("connected %d times", n)
	}
}

func TestASilentServerDropsTheConnection(t *testing.T) {
	s := newServer(t, "silent", "drop", "big", "msg")
	c := s.client()
	c.Timeout = 50 * time.Millisecond
	defer c.Close()
	ctx := context.Background()
	if _, err := c.Fetch(ctx, "S", "c", time.Millisecond); err == nil || !strings.Contains(err.Error(), "no answer in time") {
		t.Fatalf("silent: %v", err)
	}
	if _, err := c.Fetch(ctx, "S", "c", time.Millisecond); !errors.Is(err, errLinkDead) {
		t.Fatalf("drop: %v", err)
	}
	if _, err := c.Fetch(ctx, "S", "c", time.Millisecond); err == nil || !strings.Contains(err.Error(), "malformed MSG size") {
		t.Fatalf("big: %v", err)
	}
	if _, err := c.Fetch(ctx, "S", "c", time.Second); err != nil {
		t.Fatal(err)
	}
	if n := s.count(); n != 4 {
		t.Fatalf("connected %d times, want 4", n)
	}
}

func TestAnswers(t *testing.T) {
	s := newServer(t, "msg")
	c := s.client()
	defer c.Close()
	ctx := context.Background()
	m, err := c.Fetch(ctx, "S", "c", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.Close() // an answer works on a new connection too
	for _, err := range []error{c.InProgress(ctx, m), c.Nak(ctx, m, 0), c.Nak(ctx, m, 2*time.Second), c.Term(ctx, m), c.Ack(ctx, m)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Ack(ctx, Message{Subject: "a.b"}); err == nil {
		t.Fatal("a message without an acknowledgement subject was answered")
	}
	ack := "$JS.ACK.S.c.2.7.3.1700000000000000000.4 "
	want := []string{ack + "+WPI", ack + "-NAK", ack + `-NAK {"delay":2000000000}`, ack + "+TERM", ack + "+ACK"}
	deadline := time.Now().Add(time.Second)
	for {
		s.mu.Lock()
		got := strings.Join(s.acks, "\n")
		s.mu.Unlock()
		if got == strings.Join(want, "\n") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("answers\n%s\nwant\n%s", got, strings.Join(want, "\n"))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestMeta(t *testing.T) {
	m := Message{ack: "$JS.ACK.dom.acchash.S.c.1.42.9.1700000000000000000.0.tok"}
	if meta, ok := m.Meta(); !ok || meta.Stream != "S" || meta.StreamSeq != 42 || meta.Delivered != 1 {
		t.Fatalf("meta %+v %v", meta, ok)
	}
	for _, ack := range []string{"", "$JS.ACK.S.c", "$JS.ACK.S.c.x.1.1.1.0", "_INBOX.a.b.c.d.e.f.g.h"} {
		if _, ok := (Message{ack: ack}).Meta(); ok {
			t.Errorf("%q read as a delivery", ack)
		}
	}
}
