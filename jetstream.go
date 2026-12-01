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

// ErrNoStream is returned by Publish when no stream stores the subject.
var ErrNoStream = errors.New("natslite: no stream stores this subject")

// ErrNoMessage is returned by Fetch when the consumer had nothing within the
// wait.
var ErrNoMessage = errors.New("natslite: no message")

// ErrNoConsumer is returned by Fetch when nothing answers for the consumer:
// the stream or its consumer does not exist, or JetStream is away.
var ErrNoConsumer = errors.New("natslite: no such stream or consumer")

// Refused is the stream turning a published message down (too large, a
// wrong expected stream): sending it again gets the same answer.
type Refused struct {
	Code        int
	Description string
}

func (r *Refused) Error() string {
	return fmt.Sprintf("natslite: stream refused: %d %s", r.Code, r.Description)
}

// StatusError is a consumer answering a fetch with a status other than "no
// message", such as 409 when the consumer was deleted or has too many
// waiting requests.
type StatusError struct {
	Code        string
	Description string
}

func (s *StatusError) Error() string {
	return fmt.Sprintf("natslite: consumer answered %s %s", s.Code, s.Description)
}

// Ack is the stream's confirmation of a publish.
type Ack struct {
	Stream string `json:"stream"`
	Seq    uint64 `json:"seq"`
	// Duplicate says the stream already held a message with this id within
	// its duplicate window, and stored nothing.
	Duplicate bool `json:"duplicate"`
}

// Message is one message of a stream, delivered to a consumer.
type Message struct {
	// Subject is the subject the message was published on.
	Subject string
	Data    []byte
	// Header holds the message's headers, such as Nats-Msg-Id.
	Header map[string]string
	ack    string
}

// Meta is what the acknowledgement subject of a message says about it.
type Meta struct {
	Stream   string
	Consumer string
	// Delivered counts the deliveries of this message, 1 the first time.
	Delivered uint64
	// StreamSeq is the message's sequence in the stream.
	StreamSeq uint64
	// Pending counts the messages still waiting for the consumer after it.
	Pending uint64
}

// Meta returns the message's delivery details, or false when its
// acknowledgement subject has a shape this client does not know.
func (m Message) Meta() (Meta, bool) {
	t := strings.Split(m.ack, ".")
	// $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<time>.<pending>,
	// or with domain and account hash before the stream and a token after.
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

// Publish sends data to subject and returns the stream's confirmation. A
// non-empty id goes in the Nats-Msg-Id header, so the stream stores the
// message once however often it is sent within its duplicate window.
//
// A connection kept open between calls may have died unnoticed (the network
// dropped it, the server restarted): when the write fails or the connection
// dies before the answer, the client dials once more and sends again. Do
// that with an id, or a message may be stored twice.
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
	if err := c.send(l, fmt.Sprintf("HPUB %s %s %d %d\r\n%s%s\r\n", subject, to, len(header), total, header, data)); err != nil {
		return Ack{}, err
	}
	r, err := c.await(ctx, l, func(r reply) bool { return r.subject == to }, c.timeout())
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
			Description string `json:"description"`
		} `json:"error"`
	}
	if err := json.Unmarshal(r.data, &a); err != nil {
		return Ack{}, fmt.Errorf("natslite: unreadable confirmation: %w", err)
	}
	if a.Error != nil {
		return Ack{}, &Refused{Code: a.Error.Code, Description: a.Error.Description}
	}
	if a.Stream == "" {
		return Ack{}, errors.New("natslite: the confirmation names no stream")
	}
	return a.Ack, nil
}

// Fetch asks the durable pull consumer of the stream for its next message
// and waits up to wait for it. ErrNoMessage means the consumer had none. A
// message must be answered with Ack, Nak, InProgress or Term; one left
// unanswered is delivered again when the consumer's acknowledgement wait
// ends.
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
	to := c.request(l)
	body := fmt.Sprintf(`{"batch":1,"expires":%d}`, wait.Nanoseconds())
	if err := c.send(l, fmt.Sprintf("PUB $JS.API.CONSUMER.MSG.NEXT.%s.%s %s %d\r\n%s\r\n", stream, consumer, to, len(body), body)); err != nil {
		return Message{}, err
	}
	// The consumer delivers a stored message on its own subject with its
	// acknowledgement subject as reply, also one an earlier request that
	// ended here left behind; a status answer comes to this request's inbox.
	for {
		r, err := c.await(ctx, l, func(r reply) bool {
			return r.subject == to || r.status == "" && strings.HasPrefix(r.reply, "$JS.ACK.")
		}, wait+c.timeout())
		if err != nil {
			return Message{}, err
		}
		switch r.status {
		case "":
			return Message{Subject: r.subject, Data: r.data, Header: r.header, ack: r.reply}, nil
		case "100":
			continue // a heartbeat: the request is still open
		case "404", "408":
			return Message{}, ErrNoMessage
		case "503":
			return Message{}, ErrNoConsumer
		default:
			return Message{}, &StatusError{Code: r.status, Description: r.description}
		}
	}
}

// Ack tells the stream the message is handled, so it is not delivered again.
func (c *Client) Ack(ctx context.Context, m Message) error { return c.answer(ctx, m, "+ACK") }

// Nak gives the message back to be delivered again after delay, or at once
// when delay is zero.
func (c *Client) Nak(ctx context.Context, m Message, delay time.Duration) error {
	if delay <= 0 {
		return c.answer(ctx, m, "-NAK")
	}
	return c.answer(ctx, m, fmt.Sprintf(`-NAK {"delay":%d}`, delay.Nanoseconds()))
}

// InProgress tells the stream the message is still being worked on, which
// restarts its acknowledgement wait.
func (c *Client) InProgress(ctx context.Context, m Message) error {
	return c.answer(ctx, m, "+WPI")
}

// Term tells the stream never to deliver the message again, though it was
// not handled: for a message that can never be.
func (c *Client) Term(ctx context.Context, m Message) error { return c.answer(ctx, m, "+TERM") }

// answer publishes verb on the message's acknowledgement subject, which
// works on any connection to the same server. The server does not confirm
// it: a lost answer means the message is delivered again.
func (c *Client) answer(ctx context.Context, m Message, verb string) error {
	if !strings.HasPrefix(m.ack, "$JS.ACK.") || !validSubject(m.ack) {
		return errors.New("natslite: the message has no acknowledgement subject")
	}
	l, err := c.connected(ctx)
	if err != nil {
		return err
	}
	return c.send(l, fmt.Sprintf("PUB %s %d\r\n%s\r\n", m.ack, len(verb), verb))
}
