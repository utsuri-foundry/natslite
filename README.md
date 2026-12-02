# natslite

A small NATS client for Go services that publish to JetStream and read it
through durable pull consumers. It has no dependencies beyond the standard
library.

```go
c := &natslite.Client{Addr: "broker:4222", Name: "billing", User: user, Password: password}
defer c.Close()

_, err := c.Publish(ctx, "orders.created", orderID, data)

m, err := c.Fetch(ctx, "ORDERS", "billing", 30*time.Second)
if err == nil {
	handle(m)
	err = c.Ack(ctx, m)
}
```

It publishes with a message id and waits for the stream to store the message,
fetches the next message of a durable consumer, and acknowledges it, gives it
back or drops it. It also makes a request and returns the reply, as for the
JetStream API. That is all: no plain subscriptions, no stream or consumer
management, no TLS.

```sh
go get github.com/utsuri-foundry/natslite
```

Go 1.24 or later. [docs/guide.md](docs/guide.md) says how it behaves when
connections fail, what it guarantees and which errors to expect;
[CONTRIBUTING.md](CONTRIBUTING.md) how to work on it.

## License

Apache License 2.0, see `LICENSE`.
