# Guide

## Connecting

A `Client` holds one connection, made on the first call and again on the call
after a failure; there is no background reconnection. It serves one goroutine
at a time: a process that publishes and fetches at once uses two clients.
Streams and consumers are made by whoever runs the server.

`Address("nats://host:4222")` turns a NATS URL, or the first of a
comma-separated list, into the `host:port` the client dials. The port
defaults to 4222. A URL with credentials is refused, and the error does not
repeat it.

## Publishing

`Publish` sends the message with its id in the `Nats-Msg-Id` header and waits
for the stream's confirmation. The stream stores a message once per id within
its duplicate window (two minutes unless the stream sets another), so a
resend inside that window is reported as `Duplicate` and not stored again.

When a connection kept open between calls turns out dead, `Publish` dials
once more and sends again. Give every message an id, or it may be stored
twice.

## Fetching and answering

The consumer must acknowledge explicitly (`ack_policy: explicit`), which is
what every guarantee below assumes: with `all`, acknowledging one message
also acknowledges the ones delivered before it, perhaps to another worker;
with `none`, delivery itself counts as acknowledgement and nothing comes
again.

`Fetch` asks a durable pull consumer for its next message and waits up to the
given time. Each fetch has its own subscription. A message must be answered:
`Ack` (handled), `Nak` (give it back, after an optional delay), `InProgress`
(restart its acknowledgement wait) or `Term` (never deliver it again).

Messages are delivered at least once. The server does not confirm an answer,
so a lost `Ack` means the message comes again after the consumer's
acknowledgement wait. Handle messages idempotently. `Message.Meta` gives the
delivery count and stream sequence.

## Requests

`Request` sends a message with a reply subject and returns the first reply,
for example a stored message by sequence through
`$JS.API.STREAM.MSG.GET.<stream>`. The reply is returned as it came: a
JetStream API error is in its JSON body, not an error of the call. Like
`Publish`, it sends once more when a connection kept open between calls turns
out dead, so a request that is not safe to repeat may reach its responder
twice.

## Cancellation and time

Every call honours its context: the handshake, each write and each wait for
an answer. The client's `Timeout` (five seconds by default) bounds each of
them as well.

A fetch the caller abandons drops the connection, so nothing it asked for can
reach a later fetch and the caller is never held to unsubscribe. A message
the server had already sent for it comes again after its acknowledgement
wait. A write cut short also drops the connection, which may hold half a
line.

## Errors

Inspect them with `errors.Is` and `errors.As`:

| Error | Means |
| --- | --- |
| `ErrNoMessage` | Nothing came within the fetch's wait. |
| `ErrNoConsumer` | No such stream or consumer, or JetStream is unavailable. |
| `ErrNoStream` | No stream stores the subject, or JetStream is unavailable. |
| `ErrNoResponders` | Nothing answers a request on the subject, or the user may not reach it. |
| `*Refused` | The stream answered a publish with an error. `Temporary()` says whether a later retry may succeed; `ErrCode` is JetStream's own code. |
| `*StatusError` | A fetch or a request was answered with another status, such as 409 Consumer Deleted. |
| `context.Canceled`, `context.DeadlineExceeded` | The caller's context ended first. |

Errors never repeat the password. `Addr` must be `host:port` and is refused,
without being repeated, before anything is dialled; what an error quotes of
the server is printable text, at most 200 characters, with the password
redacted in case a broken server echoes it.

## Limits

- A message larger than the server's `max_payload` is refused before it is
  sent. Messages are read up to that limit, at most 64 MiB.
- Protocol lines are read up to 64 KiB; a server that sends a longer one
  loses the connection.
- A server that requires TLS, or does not support headers, is refused.

Checked against nats-server 2.14.
