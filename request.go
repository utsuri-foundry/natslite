package natslite

import (
	"context"
	"errors"
	"fmt"
)

// ErrNoResponders means nothing listens on the subject, or the user may not
// reach whatever does.
var ErrNoResponders = errors.New("natslite: no responders")

// Request sends data to subject and returns the first reply, as for the
// JetStream API ($JS.API.STREAM.MSG.GET.<stream> and the like). Like Publish
// it sends once more on a connection that died unnoticed, so a request that
// is not safe to repeat may reach its responder twice.
func (c *Client) Request(ctx context.Context, subject string, data []byte) (Message, error) {
	if !validSubject(subject) {
		return Message{}, errors.New("natslite: invalid subject")
	}
	reused := c.link != nil
	m, err := c.request1(ctx, subject, data)
	if reused && errors.Is(err, errLinkDead) && ctx.Err() == nil {
		m, err = c.request1(ctx, subject, data)
	}
	return m, err
}

func (c *Client) request1(ctx context.Context, subject string, data []byte) (Message, error) {
	l, err := c.connected(ctx)
	if err != nil {
		return Message{}, err
	}
	if len(data) > l.maxPayload {
		return Message{}, fmt.Errorf("natslite: message of %d bytes exceeds the server's limit of %d", len(data), l.maxPayload)
	}
	to := c.request(l)
	if err := c.send(ctx, l, fmt.Sprintf("PUB %s %s %d\r\n%s\r\n", subject, to, len(data), data)); err != nil {
		return Message{}, err
	}
	r, err := c.await(ctx, l, func(r reply) bool { return r.sid == inboxSID && r.subject == to }, c.timeout())
	if err != nil {
		return Message{}, err
	}
	switch r.status {
	case "":
		return Message{Subject: r.subject, Data: r.data, Header: r.header}, nil
	case "503":
		return Message{}, ErrNoResponders
	default:
		return Message{}, &StatusError{Code: r.status, Description: r.description}
	}
}
