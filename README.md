# natslite

A small NATS client for Go services that use JetStream through durable pull
consumers. It speaks only the part of the NATS protocol such a service needs,
with nothing but the standard library:

- connect to a server with a user and password;
- publish a message with an id (`Nats-Msg-Id`) and wait for the stream to
  confirm it stored it;
- fetch the next message of a durable pull consumer, and answer it: `Ack`,
  `Nak` (with an optional delay), `InProgress` or `Term`.

It does not subscribe to plain subjects, create streams or consumers, speak
TLS, or reconnect in the background. Streams and consumers are made by
whoever runs the server; a `Client` makes its connection on first use and
again on the call after a failure.

```go
c := &natslite.Client{Addr: addr, Name: "my-service", User: user, Password: password}
defer c.Close()

ack, err := c.Publish(ctx, "orders.created", orderID, data)

m, err := c.Fetch(ctx, "ORDERS", "billing", 30*time.Second)
switch {
case errors.Is(err, natslite.ErrNoMessage):
	// nothing within the wait
case err != nil:
	// back off and fetch again
default:
	handle(m.Subject, m.Data)
	err = c.Ack(ctx, m)
}
```

`natslite.Address("nats://host:4222")` turns a NATS URL into the `host:port`
the client dials, and refuses one that carries credentials.

## Guarantees and limits

- A `Client` serves one goroutine at a time. A process that publishes and
  fetches at once uses two clients.
- `Publish` dials once more and sends again when a connection kept open
  between calls turns out dead. Give every message an id: the stream stores
  a message once per id within its duplicate window (two minutes unless the
  stream sets another), so a resend inside that window is not stored again.
- A fetched message is delivered at least once: an answer is not confirmed by
  the server, so a lost `Ack` means the message comes again after the
  consumer's acknowledgement wait. Handle messages idempotently.
- Errors to inspect with `errors.Is` or `errors.As`: `ErrNoMessage`,
  `ErrNoConsumer`, `ErrNoStream`, `*Refused` (the stream answered a publish
  with an error; `Temporary` says whether a later retry may succeed) and
  `*StatusError` (the consumer answered with another status).
- Every call honours its context, the handshake and each write included,
  within the client's `Timeout`. A fetch the caller abandons keeps nothing
  behind: each fetch has its own subscription, so a message the server still
  sends for it never reaches a later fetch, and comes again after its
  acknowledgement wait.
- A message larger than the server's `max_payload` is refused before it is
  sent. Messages are read up to that limit, at most 64 MiB, and protocol
  lines up to 64 KiB: a server that sends more loses the connection.
- Errors never repeat the password or a URL that may hold one.

Checked against nats-server 2.14.

## Contributing

Go 1.24 or later to use it. It stays small and generic: standard library
only, nothing about a particular deployment, and new behaviour only when a
caller needs it. Tests use the fake server in `natslite_test.go`, never a
real server or credential. Comments only where the code cannot say it. To
work on it:

```sh
nix develop    # the pinned Go toolchain
make check     # gofmt check, go vet, go test, go build
make verify    # check + archcheck + race + modules
make security  # govulncheck (network lane)
```

## Versions

Releases are tags, `vX.Y.Z`. A change that can break a caller is a new major
version; new behaviour is a minor version; fixes are patches.

## License

Apache License 2.0, see `LICENSE`.
