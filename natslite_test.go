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

// fakeServer speaks enough NATS to exercise the client, routing every
// delivery through the client's subscriptions as a server does. Publishes
// are confirmed by a stream "S", except on no.stream (no responders),
// refused.subject (a final error) and busy.subject (a temporary one). Each
// fetch or request takes the next scripted answer:
//
//   - msg, plain: a stored message, with or without headers
//   - 404, 408, 409, 503: that status
//   - hb: an idle heartbeat (100), then a message
//   - late: the 408 of the previous pull, then a message
//   - stale: a message for the previous pull, then one for this pull
//   - ping: a PING, then a message once the PONG came back
//   - big: a message larger than the server's limit
//   - long: a protocol line longer than the client accepts
//   - silent: nothing
//   - drop: the connection closes
//   - reply: a request's answer, its subject and body joined by |
//
// With no answer left a fetch gets 404. keepSubs ignores UNSUB, as a server
// that has not processed it yet; mute accepts and never greets.
type fakeServer struct {
	ln net.Listener

	mu        sync.Mutex
	greeting  string
	refuse    bool
	keepSubs  bool
	mute      bool
	answers   []string
	connects  []string
	published []string
	acks      []string
	unsubs    []string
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

func (s *fakeServer) set(f func(*fakeServer)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(s)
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
	greeting, refuse, mute := s.greeting, s.refuse, s.mute
	s.mu.Unlock()
	if mute {
		_, _ = io.Copy(io.Discard, c)
		return
	}
	out("INFO %s\r\n", greeting)
	r := bufio.NewReader(c)
	subs := map[string]string{} // subject or "prefix.*" to sid
	sidFor := func(to string) (string, bool) {
		if sid, ok := subs[to]; ok {
			return sid, true
		}
		if i := strings.LastIndex(to, "."); i > 0 {
			sid, ok := subs[to[:i]+".*"]
			return sid, ok
		}
		return "", false
	}
	status := func(to, line string) {
		if sid, ok := sidFor(to); ok {
			h := "NATS/1.0 " + line + "\r\n\r\n"
			out("HMSG %s %s %d %d\r\n%s\r\n", to, sid, len(h), len(h), h)
		}
	}
	stored := func(to, id string) {
		if sid, ok := sidFor(to); ok {
			h := "NATS/1.0\r\nNats-Msg-Id: " + id + "\r\nNats-Msg-Id: again\r\n\r\n"
			body := `{"event":"created"}`
			out("HMSG company.files.utsuri.created %s $JS.ACK.S.c.2.7.3.1700000000000000000.4 %d %d\r\n%s%s\r\n", sid, len(h), len(h)+len(body), h, body)
		}
	}
	pong := make(chan struct{}, 1)
	previous := ""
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
			s.set(func(s *fakeServer) { s.connects = append(s.connects, strings.TrimSpace(line[8:])) })
			if refuse {
				out("-ERR 'Authorization Violation for secret\x07-pw'\r\n")
				return
			}
		case "PING":
			out("PONG\r\n")
		case "PONG":
			pong <- struct{}{}
		case "SUB":
			subs[f[1]] = f[2]
		case "UNSUB":
			s.mu.Lock()
			s.unsubs = append(s.unsubs, f[1])
			keep := s.keepSubs
			s.mu.Unlock()
			if !keep {
				for k, v := range subs {
					if v == f[1] {
						delete(subs, k)
					}
				}
			}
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
			sid, _ := sidFor(f[2])
			answer := func(a string) { out("MSG %s %s %d\r\n%s\r\n", f[2], sid, len(a), a) }
			switch f[1] {
			case "no.stream":
				status(f[2], "503")
			case "refused.subject":
				answer(`{"error":{"code":400,"err_code":10054,"description":"message size exceeds maximum allowed"}}`)
			case "busy.subject":
				answer(`{"error":{"code":503,"err_code":10023,"description":"insufficient resources"}}`)
			default:
				answer(fmt.Sprintf(`{"stream":"S","seq":%d,"duplicate":%t}`, n, dup))
			}
		case "PUB":
			size, _ := strconv.Atoi(f[len(f)-1])
			body := make([]byte, size+2)
			if _, err := io.ReadFull(r, body); err != nil {
				return
			}
			if strings.HasPrefix(f[1], "$JS.ACK.") {
				s.set(func(s *fakeServer) { s.acks = append(s.acks, f[1]+" "+string(body[:size])) })
				continue
			}
			to := f[2]
			switch a := s.next(); a {
			case "msg":
				stored(to, "m1")
			case "plain":
				if sid, ok := sidFor(to); ok {
					out("MSG company.x %s $JS.ACK.S.c.1.8.4.1700000000000000000.0 2\r\nhi\r\n", sid)
				}
			case "hb":
				status(to, "100 Idle Heartbeat")
				stored(to, "m1")
			case "late":
				status(previous, "408 Request Timeout")
				stored(to, "m1")
			case "stale":
				stored(previous, "old")
				stored(to, "new")
			case "ping":
				out("PING\r\n")
				go func() {
					<-pong
					stored(to, "m1")
				}()
			case "big":
				out("MSG company.x 9 $JS.ACK.S.c.1.8.4.1.0 2000000\r\n")
			case "long":
				out("INFO {\"x\":\"%s\"}\r\n", strings.Repeat("x", 70<<10))
			case "echo":
				out("-ERR 'unknown secret-pw'\r\n")
			case "silent":
			case "drop":
				return
			case "reply":
				if sid, ok := sidFor(to); ok {
					a := f[1] + "|" + string(body[:size])
					out("MSG %s %s %d\r\n%s\r\n", to, sid, len(a), a)
				}
			case "409":
				status(to, "409 Consumer Deleted")
			default:
				status(to, a)
			}
			previous = to
		}
	}
}

func TestAddress(t *testing.T) {
	for in, want := range map[string]string{
		"nats://broker:4222":                  "broker:4222",
		"broker":                              "broker:4222",
		" nats://broker:5222,nats://b2:4222 ": "broker:5222",
		"10.0.0.1:4222":                       "10.0.0.1:4222",
		"nats://[::1]":                        "[::1]:4222",
		"::1":                                 "[::1]:4222",
		"[::1]:5222":                          "[::1]:5222",
	} {
		if got, err := Address(in); err != nil || got != want {
			t.Errorf("Address(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"", ":4222", "nats://:4222", "nats://user:pw@broker:4222", "nats://broker/x", "tls://a b"} {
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

func TestAnAbandonedFetchDropsTheConnection(t *testing.T) {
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
	if n := s.count(); n != 2 {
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

func TestAnAbandonedPullNeverFeedsAnother(t *testing.T) {
	for _, keep := range []bool{false, true} {
		s := newServer(t, "silent", "stale")
		s.set(func(s *fakeServer) { s.keepSubs = keep })
		c := s.client()
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		if _, err := c.Fetch(ctx, "S", "old", time.Minute); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("abandoned pull: %v", err)
		}
		cancel()
		m, err := c.Fetch(context.Background(), "S", "new", time.Second)
		if err != nil || m.Header["Nats-Msg-Id"] != "new" {
			t.Fatalf("keepSubs %v: the next pull got %+v, %v", keep, m, err)
		}
		deadline := time.Now().Add(time.Second)
		for {
			s.mu.Lock()
			unsubs := strings.Join(s.unsubs, ",")
			s.mu.Unlock()
			if unsubs == "2" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("unsubscribed %q", unsubs)
			}
			time.Sleep(5 * time.Millisecond)
		}
		c.Close()
	}
}

// blocked is a client whose connection nobody reads: every write blocks.
func blocked(t *testing.T) *Client {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { b.Close() })
	dead := make(chan struct{})
	close(dead)
	return &Client{Timeout: time.Minute, link: &link{conn: a, timeout: time.Minute, wmu: make(chan struct{}, 1), dead: dead, replies: make(chan reply)}}
}

func TestWritesHonourTheCallersContext(t *testing.T) {
	m := Message{ack: "$JS.ACK.S.c.1.1.1.1.0"}
	c := blocked(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := c.Ack(ctx, m); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 500*time.Millisecond || c.link != nil {
		t.Fatalf("deadline: %v after %v", err, time.Since(start))
	}
	c = blocked(t)
	ctx, cancel = context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	if err := c.Ack(ctx, m); !errors.Is(err, context.Canceled) || c.link != nil {
		t.Fatalf("cancel: %v", err)
	}
}

func TestTheHandshakeHonoursCancellation(t *testing.T) {
	s := newServer(t)
	s.set(func(s *fakeServer) { s.mute = true })
	c := s.client()
	c.Timeout = time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(30*time.Millisecond, cancel)
	start := time.Now()
	if _, err := c.Fetch(ctx, "S", "c", time.Second); !errors.Is(err, context.Canceled) || time.Since(start) > time.Second {
		t.Fatalf("%v after %v", err, time.Since(start))
	}
}

func TestProtocolLinesAreBounded(t *testing.T) {
	s := newServer(t)
	s.set(func(s *fakeServer) { s.greeting = `{"headers":true,"x":"` + strings.Repeat("x", 70<<10) + `"}` })
	if _, err := s.client().Fetch(context.Background(), "S", "c", time.Second); err == nil {
		t.Fatal("a greeting longer than the limit was read")
	}
	s = newServer(t, "long", "msg")
	c := s.client()
	defer c.Close()
	if _, err := c.Fetch(context.Background(), "S", "c", time.Second); !errors.Is(err, errLinkDead) || !strings.Contains(err.Error(), "too long") {
		t.Fatalf("long line: %v", err)
	}
	if _, err := c.Fetch(context.Background(), "S", "c", time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestRefusedSaysWhetherToTryAgain(t *testing.T) {
	c := newServer(t).client()
	defer c.Close()
	var refused *Refused
	if _, err := c.Publish(context.Background(), "busy.subject", "a", nil); !errors.As(err, &refused) || !refused.Temporary() || refused.ErrCode != 10023 {
		t.Fatalf("busy: %v", err)
	}
	if _, err := c.Publish(context.Background(), "refused.subject", "b", nil); !errors.As(err, &refused) || refused.Temporary() || refused.ErrCode != 10054 {
		t.Fatalf("refused: %v", err)
	}
}

// piped is a connected client whose server end is the returned conn, read
// only when the test reads it.
func piped(t *testing.T) (*Client, net.Conn) {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { b.Close() })
	l := &link{conn: a, inbox: "_INBOX.test", maxPayload: defaultMaxPayload, timeout: time.Minute, wmu: make(chan struct{}, 1), replies: make(chan reply, 16), dead: make(chan struct{})}
	go l.read(bufio.NewReaderSize(a, maxControlLine))
	c := &Client{Timeout: time.Minute, link: l, sid: 1}
	t.Cleanup(c.Close)
	return c, b
}

func TestAnAbandonedFetchReturnsAtOnceOnABlockedSocket(t *testing.T) {
	c, server := piped(t)
	r := bufio.NewReader(server)
	go func() {
		// The SUB and the pull request, then nobody reads again.
		for range 3 {
			if _, err := r.ReadString('\n'); err != nil {
				return
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := c.Fetch(ctx, "S", "c", time.Minute); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 500*time.Millisecond || c.link != nil {
		t.Fatalf("%v after %v", err, time.Since(start))
	}
}

func TestABlockedPongDoesNotHoldAnAnswer(t *testing.T) {
	c, server := piped(t)
	go fmt.Fprint(server, "PING\r\n") // the reader's PONG then blocks: nobody reads it
	deadline := time.Now().Add(time.Second)
	for len(c.link.wmu) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the reader never took the write lock")
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := c.Ack(ctx, Message{ack: "$JS.ACK.S.c.1.1.1.1.0"}); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 200*time.Millisecond {
		t.Fatalf("%v after %v", err, time.Since(start))
	}
}

func TestAHandshakeDeadlineIsReportedAsSuch(t *testing.T) {
	s := newServer(t)
	s.set(func(s *fakeServer) { s.mute = true })
	for range 20 {
		c := s.client()
		c.Timeout = time.Minute
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
		_, err := c.Fetch(ctx, "S", "c", time.Second)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v", err)
		}
	}
}

func TestErrorsNeverCarryThePassword(t *testing.T) {
	ctx := context.Background()
	c := &Client{Addr: "u:secret-pw@127.0.0.1:1", Password: "secret-pw"}
	if _, err := c.Publish(ctx, "a.b", "id", nil); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("Addr: %v", err)
	}
	s := newServer(t)
	s.set(func(s *fakeServer) { s.refuse = true })
	if _, err := s.client().Publish(ctx, "a.b", "id", nil); err == nil || !strings.Contains(err.Error(), "Authorization Violation for [redacted]") {
		t.Fatalf("refusal: %v", err)
	}
	s = newServer(t, "echo")
	c = s.client()
	defer c.Close()
	if _, err := c.Fetch(ctx, "S", "c", time.Second); err == nil || strings.Contains(err.Error(), "secret") || !strings.Contains(err.Error(), "unknown [redacted]") {
		t.Fatalf("server error: %v", err)
	}
}

func TestACancelledWriteNeverMovesTheNextDeadline(t *testing.T) {
	a, b := net.Pipe()
	t.Cleanup(func() { a.Close(); b.Close() })
	go func() { _, _ = io.Copy(io.Discard, b) }()
	l := &link{conn: a, timeout: time.Minute, wmu: make(chan struct{}, 1)}
	for i := range 2000 {
		ctx, cancel := context.WithCancel(context.Background())
		go cancel()
		_ = l.write(ctx, "PING\r\n")
		if err := l.write(context.Background(), "PING\r\n"); err != nil {
			t.Fatalf("write %d after a cancelled one: %v", i, err)
		}
	}
}

func TestRequestReturnsTheReply(t *testing.T) {
	s := newServer(t, "reply", "reply")
	c := s.client()
	defer c.Close()
	ctx := context.Background()
	m, err := c.Request(ctx, "$JS.API.STREAM.MSG.GET.S", []byte(`{"seq":3}`))
	if err != nil || string(m.Data) != `$JS.API.STREAM.MSG.GET.S|{"seq":3}` || !strings.HasPrefix(m.Subject, "_INBOX.") {
		t.Fatalf("request = %+v, %v", m, err)
	}
	if m, err := c.Request(ctx, "a.b", nil); err != nil || string(m.Data) != "a.b|" {
		t.Fatalf("second request = %+v, %v", m, err)
	}
	if n := s.count(); n != 1 {
		t.Fatalf("connected %d times, want 1", n)
	}
}

func TestRequestRefusals(t *testing.T) {
	var status *StatusError
	for _, c := range []struct {
		answer string
		check  func(error) bool
	}{
		{"503", func(err error) bool { return errors.Is(err, ErrNoResponders) }},
		{"408 Request Timeout", func(err error) bool {
			return errors.As(err, &status) && status.Code == "408" && status.Description == "Request Timeout"
		}},
		{"silent", func(err error) bool { return err != nil && strings.Contains(err.Error(), "no answer in time") }},
	} {
		s := newServer(t, c.answer)
		cl := s.client()
		cl.Timeout = 200 * time.Millisecond
		if _, err := cl.Request(context.Background(), "a.b", nil); !c.check(err) {
			t.Errorf("%s: %v", c.answer, err)
		}
		cl.Close()
	}
	s := newServer(t)
	cl := s.client()
	defer cl.Close()
	if _, err := cl.Request(context.Background(), "a b", nil); err == nil || s.count() != 0 {
		t.Fatalf("an invalid subject: %v, %d connections", err, s.count())
	}
}

func TestRequestDialsAgainWhenTheConnectionDiedUnnoticed(t *testing.T) {
	s := newServer(t, "reply", "reply")
	c := s.client()
	defer c.Close()
	ctx := context.Background()
	if _, err := c.Request(ctx, "a.b", nil); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.conns[0].Close()
	s.mu.Unlock()
	<-c.link.dead
	if m, err := c.Request(ctx, "a.b", []byte("x")); err != nil || string(m.Data) != "a.b|x" {
		t.Fatalf("request after the server dropped the connection: %+v, %v", m, err)
	}
	if n := s.count(); n != 2 {
		t.Fatalf("connected %d times, want 2", n)
	}
}
