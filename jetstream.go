package natslite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// ErrNoStream also means JetStream is unavailable.
var ErrNoStream = errors.New("natslite: no stream stores this subject")

var ErrNoMessage = errors.New("natslite: no message")

// ErrNoConsumer also means JetStream is unavailable.
var ErrNoConsumer = errors.New("natslite: no such stream or consumer")

// Refused is the stream's error answer to a publish.
type Refused struct {
	Code int
	// ErrCode is JetStream's own error code, such as 10054 for a message
	// over the stream's limit.
	ErrCode     int
	Description string
}

func (r *Refused) Error() string {
	return fmt.Sprintf("natslite: stream refused: %d %s", r.Code, r.Description)
}

// Temporary reports whether sending the message again later may succeed,
// as when the server lacks resources or the stream has no leader.
func (r *Refused) Temporary() bool { return r.Code >= 500 || r.Code == 429 }

type StatusError struct {
	Code        string
	Description string
}

func (s *StatusError) Error() string {
	return fmt.Sprintf("natslite: answered with status %s %s", s.Code, s.Description)
}

type Ack struct {
	Stream string `json:"stream"`
	Seq    uint64 `json:"seq"`
	// Duplicate: the stream already held this id and stored nothing.
	Duplicate bool `json:"duplicate"`
}

type Message struct {
	Subject string
	Data    []byte
	// Header keeps the first value of each name.
	Header map[string]string
	ack    string
}

type Meta struct {
	Stream   string
	Consumer string
	// Delivered is 1 on the first delivery.
	Delivered uint64
	StreamSeq uint64
	Pending   uint64
}

// Meta returns false for an acknowledgement subject of an unknown shape.
func (m Message) Meta() (Meta, bool) {
	t := strings.Split(m.ack, ".")
	// $JS.ACK.[<domain>.<account>.]<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<time>.<pending>[.<token>]
	if len(t) < 2 || t[0] != "$JS" || t[1] != "ACK" {
		return Meta{}, false
	}
	switch len(t) {
	case 9:
		t = t[2:]
	case 12:
		t = t[4:11]
	default:
		return Meta{}, false
	}
	var n [3]uint64
	for i, s := range []string{t[2], t[3], t[6]} {
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return Meta{}, false
		}
		n[i] = v
	}
	return Meta{Stream: t[0], Consumer: t[1], Delivered: n[0], StreamSeq: n[1], Pending: n[2]}, true
}

// Publish retries once on a connection that died since the last call:
// without an id (Nats-Msg-Id) a message may then be stored twice.
func (c *Client) Publish(ctx context.Context, subject, id string, data []byte) (Ack, error) {
	if !validSubject(subject) {
		return Ack{}, errors.New("natslite: invalid subject")
	}
	if strings.ContainsAny(id, "\r\n") {
		return Ack{}, errors.New("natslite: invalid message id")
	}
	reused := c.link != nil
	ack, err := c.publish(ctx, subject, id, data)
	if reused && errors.Is(err, errLinkDead) && ctx.Err() == nil {
		ack, err = c.publish(ctx, subject, id, data)
	}
	return ack, err
}

func (c *Client) publish(ctx context.Context, subject, id string, data []byte) (Ack, error) {
	l, err := c.connected(ctx)
	if err != nil {
		return Ack{}, err
	}
	header := "NATS/1.0\r\n"
	if id != "" {
		header += "Nats-Msg-Id: " + id + "\r\n"
	}
	header += "\r\n"
	total := len(header) + len(data)
	if total > l.maxPayload {
		return Ack{}, fmt.Errorf("natslite: message of %d bytes exceeds the server's limit of %d", total, l.maxPayload)
	}
	to := c.request(l)
	if err := c.send(ctx, l, fmt.Sprintf("HPUB %s %s %d %d\r\n%s%s\r\n", subject, to, len(header), total, header, data)); err != nil {
		return Ack{}, err
	}
	r, err := c.await(ctx, l, func(r reply) bool { return r.sid == inboxSID && r.subject == to }, c.timeout())
	if err != nil {
		return Ack{}, err
	}
	return confirmation(r)
}

func confirmation(r reply) (Ack, error) {
	if r.status == "503" {
		return Ack{}, ErrNoStream
	}
	var a struct {
		Ack
		Error *struct {
			Code        int    `json:"code"`
			ErrCode     int    `json:"err_code"`
			Description string `json:"description"`
		} `json:"error"`
	}
	if err := json.Unmarshal(r.data, &a); err != nil {
		return Ack{}, fmt.Errorf("natslite: unreadable confirmation: %w", err)
	}
	if a.Error != nil {
		return Ack{}, &Refused{Code: a.Error.Code, ErrCode: a.Error.ErrCode, Description: a.Error.Description}
	}
	if a.Stream == "" {
		return Ack{}, errors.New("natslite: the confirmation names no stream")
	}
	return a.Ack, nil
}

func (c *Client) Fetch(ctx context.Context, stream, consumer string, wait time.Duration) (Message, error) {
	if !token(stream) || !token(consumer) {
		return Message{}, errors.New("natslite: invalid stream or consumer name")
	}
	if wait < time.Millisecond {
		return Message{}, errors.New("natslite: a fetch waits at least a millisecond")
	}
	l, err := c.connected(ctx)
	if err != nil {
		return Message{}, err
	}
	// Each pull has its own subscription, so a message the server sends to
	// an abandoned pull is never taken for this one's; it comes again after
	// its acknowledgement wait.
	c.sid++
	sid, to := strconv.Itoa(c.sid), "_INBOX."+NewID()
	body := fmt.Sprintf(`{"batch":1,"expires":%d}`, wait.Nanoseconds())
	if err := c.send(ctx, l, fmt.Sprintf("SUB %s %s\r\nPUB $JS.API.CONSUMER.MSG.NEXT.%s.%s %s %d\r\n%s\r\n", to, sid, stream, consumer, to, len(body), body)); err != nil {
		return Message{}, err
	}
	defer c.unsubscribe(ctx, sid)
	for {
		r, err := c.await(ctx, l, func(r reply) bool { return r.sid == sid }, wait+c.timeout())
		if err != nil {
			return Message{}, err
		}
		switch r.status {
		case "":
			return Message{Subject: r.subject, Data: r.data, Header: r.header, ack: r.reply}, nil
		case "100":
			continue // idle heartbeat
		case "404", "408":
			return Message{}, ErrNoMessage
		case "503":
			return Message{}, ErrNoConsumer
		default:
			return Message{}, &StatusError{Code: r.status, Description: r.description}
		}
	}
}

// A fetch the caller abandoned drops the connection rather than wait to
// unsubscribe: nothing of it is left to deliver, and the caller is not held.
func (c *Client) unsubscribe(ctx context.Context, sid string) {
	if ctxErr(ctx) != nil {
		c.Close()
		return
	}
	if c.link != nil {
		_ = c.send(ctx, c.link, "UNSUB "+sid+"\r\n")
	}
}

func (c *Client) Ack(ctx context.Context, m Message) error { return c.answer(ctx, m, "+ACK") }

func (c *Client) Nak(ctx context.Context, m Message, delay time.Duration) error {
	if delay <= 0 {
		return c.answer(ctx, m, "-NAK")
	}
	return c.answer(ctx, m, fmt.Sprintf(`-NAK {"delay":%d}`, delay.Nanoseconds()))
}

func (c *Client) InProgress(ctx context.Context, m Message) error {
	return c.answer(ctx, m, "+WPI")
}

func (c *Client) Term(ctx context.Context, m Message) error { return c.answer(ctx, m, "+TERM") }

// The server does not confirm an answer: a lost one means the message comes
// again.
func (c *Client) answer(ctx context.Context, m Message, verb string) error {
	if !strings.HasPrefix(m.ack, "$JS.ACK.") || !validSubject(m.ack) {
		return errors.New("natslite: the message has no acknowledgement subject")
	}
	l, err := c.connected(ctx)
	if err != nil {
		return err
	}
	return c.send(ctx, l, fmt.Sprintf("PUB %s %d\r\n%s\r\n", m.ack, len(verb), verb))
}
