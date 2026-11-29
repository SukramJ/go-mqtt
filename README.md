# go-mqtt

[![ci](https://github.com/SukramJ/go-mqtt/actions/workflows/ci.yml/badge.svg)](https://github.com/SukramJ/go-mqtt/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/sukramj.dev/go-mqtt.svg)](https://pkg.go.dev/sukramj.dev/go-mqtt)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

Minimal pure-Go MQTT client: a dual-version wire codec (**MQTT 5.0 by
default, MQTT 3.1.1 supported**), a TCP/TLS adapter with QoS 0/1/2,
session resumption and flow control, and a reconnecting lifecycle
wrapper. No third-party dependencies — standard library only, in the
module and in its tests.

This module is the shared transport layer factored out of the
`go-*2mqtt` bridges (`go-mtec2mqtt`, `go-zendure2mqtt`,
`go-homeconnect2mqtt`) and `openccu-loom`, where it previously lived
duplicated as `internal/mqtt`.

> Upgrading from v0.x? See [MIGRATION.md](./MIGRATION.md) — the API,
> defaults and a few behaviors changed in v1.0.

## Features

| Feature | Support |
|---|---|
| MQTT 5.0 | Default protocol (`ProtocolV50`) |
| MQTT 3.1.1 | Supported via `ProtocolVersion: ProtocolV311` |
| QoS | 0, 1 and 2, both directions, full PUBREC/PUBREL/PUBCOMP handshake |
| Session resumption | `CleanStart=false` + Session Expiry, on the reconnects of one `TCPClient` (its first connect always starts clean, so a process restart does not resume); unacknowledged QoS>0 state and inbound QoS 2 dedup state are replayed in the order they were stored, paced by the new Receive Maximum |
| Flow control | Receive Maximum (v5) / configurable `MaxInflight` (v3.1.1) enforced as a send-quota semaphore; broker Maximum QoS / Retain Available honored locally |
| Subscription identifiers | `WithSubscriptionID`-stamped v5 subscriptions are attributed by identifier, not re-matched by topic — see [Subscription identifiers](#subscription-identifiers) for the fail-closed trade |
| Inbound topic aliases | v5 topic alias table resolved per connection (outbound aliasing is out of scope) |
| Last Will and Testament | v3.1.1 topic/payload/QoS/retain; v5 adds will properties (delay interval, message expiry, content type, correlation data, user properties) |
| TLS | `NewClientTLSConfig` / `NewClientTLSConfigWithCA` helpers — always set `ServerName`, optional private-CA bundle, never default to `InsecureSkipVerify` |
| Reconnect lifecycle | `Lifecycle`: exponential backoff + jitter, event-driven via `ConnectionLost()` (immediate reconnect + backoff reset on a drop of a connection that had been stable for `FlapWindow`, not just idle polling; a faster drop is treated as flapping and backs off instead) |
| Dependencies | Zero third-party — standard library only, including tests |

## Packages

- `protocol` — CONNECT/CONNACK, PUBLISH + PUBACK/PUBREC/PUBREL/PUBCOMP,
  SUBSCRIBE/SUBACK, UNSUBSCRIBE/UNSUBACK, PINGREQ/PINGRESP,
  DISCONNECT/AUTH encoding and decoding for both MQTT 3.1.1 and MQTT
  5.0, plus the v5 property model, reason codes and topic
  matching/validation. See [`protocol/doc.go`](./protocol/doc.go) for
  the exact feature/omission list.
- `mqtt` (module root) — `TCPClient`, a `Connector`/`Client`
  implementation that dials a `tcp://` or `tls://` broker, drives the
  QoS 1/2 state machine and session replay, resolves inbound topic
  aliases, and watches PINGRESP to detect half-open sockets; and
  `Lifecycle`, a reconnect loop around any `Connector`.

## License

MIT. The client was originally written for
[`openccu-loom`](https://github.com/SukramJ/openccu-loom); file
headers keep that provenance.

## Usage

MQTT 5.0 is the default protocol — leave `ProtocolVersion` unset:

```go
client := mqtt.NewTCPClient(mqtt.TCPConfig{
	BrokerURL:  "tcp://broker.example.com:1883",
	ClientID:   "my-bridge",
	CleanStart: true,
	KeepAlive:  30 * time.Second,
	Will: &mqtt.Will{
		Topic:   "bridge/status",
		Payload: []byte("offline"),
		QoS:     mqtt.QoS1,
		Retain:  true,
	},
})

lc := mqtt.NewLifecycle(mqtt.DefaultLifecycle(), client)
lc.OnConnect(func(ctx context.Context) {
	_, _ = client.Subscribe(ctx, "cmd/#", mqtt.QoS1, func(msg *mqtt.Message) {
		// A handler with side effects should skip retained replays
		// (msg.Retain == true) the broker re-delivers on every (re)connect.
		if msg.Retain {
			return
		}
		// handle msg.Topic / msg.Payload — return quickly, see the
		// MessageHandler contract on the type for why.
	})
})

// Start blocks until the first connect succeeds (or ctx is done); ctx
// then governs the WHOLE reconnect loop, not just this call.
if err := lc.Start(context.Background()); err != nil {
	log.Fatal(err)
}
defer lc.Stop(context.Background())

_ = client.Publish(context.Background(), "bridge/status", []byte("online"), mqtt.QoS1, true)
```

For a `tls://` broker, set `TCPConfig.TLSConfig` —
`NewClientTLSConfig` builds a `*tls.Config` with the mandatory
`ServerName` set correctly.

A broker whose certificate is signed by a private CA (typical on a local
network) needs that CA as the trust anchor. `NewClientTLSConfigWithCA`
loads a PEM bundle into `RootCAs` and fails on a missing or unusable
file, so call it at startup:

```go
tlsCfg, err := mqtt.NewClientTLSConfigWithCA("broker.lan", "/ssl/ca.crt", false)
if err != nil {
	log.Fatal(err) // names the file and what is wrong with it
}
client := mqtt.NewTCPClient(mqtt.TCPConfig{
	BrokerURL: "tls://broker.lan:8883",
	ClientID:  "my-bridge",
	TLSConfig: tlsCfg,
})
```

An empty CA path keeps the system trust store. `insecureSkipVerify`
switches certificate verification off entirely; it must only ever be an
explicit operator opt-in, and it cannot be combined with a CA file.

### MQTT 3.1.1 and v5 properties

Pin `ProtocolV311` for a broker that doesn't speak MQTT 5.0 yet. On a
v5 link, `PublishOption`/`SubscribeOption` attach protocol properties.
On a v3.1.1 link, which has no property block, they are silently
no-ops — with one deliberate exception: `WithSubscriptionID` is
*refused* there rather than dropped, because a caller who believes its
deliveries are attributable while the client is still re-matching
topics has the exact failure the option exists to prevent, now
invisible.

```go
client311 := mqtt.NewTCPClient(mqtt.TCPConfig{
	BrokerURL:       "tcp://legacy-broker.example.com:1883",
	ClientID:        "my-bridge",
	ProtocolVersion: mqtt.ProtocolV311, // downgrade from the v5 default
	MaxInflight:     20,                // v3.1.1's Receive-Maximum equivalent
})

_ = client311.Publish(context.Background(), "bridge/status", []byte("online"),
	mqtt.QoS1, true,
	mqtt.WithUserProperties(mqtt.UserProperty{Key: "source", Value: "my-bridge"}),
)
```

## Subscription identifiers

MQTT 5.0 only. `WithSubscriptionID(id)` stamps a Subscription
Identifier (§3.8.2.1.2) on one `Subscribe` call; the broker then
includes it on every PUBLISH it forwards for that subscription, and
`TCPClient` delivers such a message to that subscription alone — when
the message's topic matches the subscription's filter; a stamped copy
whose topic does not is dropped (`mqtt.tcp.stamped_publish_topic_mismatch`).

```go
// Two overlapping filters, each attributable.
_, _ = client.Subscribe(ctx, "home/+/set", mqtt.QoS1, onCommand,
	mqtt.WithSubscriptionID(1))
_, _ = client.Subscribe(ctx, "home/#", mqtt.QoS0, onAudit,
	mqtt.WithSubscriptionID(2))
```

**Why it exists.** A broker may send one copy of a PUBLISH *per matching
subscription* (§3.3.4: one copy is required, [MQTT-3.3.4-2], further
copies are allowed; Mosquitto 2.1.2 sends one per subscription on both
dialects). A client that decides delivery by re-matching
each copy's topic against every filter it holds multiplies the two: two
overlapping filters, two copies, both handlers on each copy — every
handler runs twice per published message. Measured against Mosquitto
2.1.2 on both dialects, while tracking down a consumer whose command
handler performed its write twice with nothing in any log.

**The trade you are accepting.** §3.3.4 requires a server to include
the identifier of *every* subscription it forwarded a PUBLISH for. So a
PUBLISH that arrives with **no** identifier was, by the specification,
forwarded for no stamped subscription, and this client will not
topic-match it into one: an identifier-less message reaches only
subscriptions that carry no identifier. The consequence is worth
stating plainly, because it is the one thing in this module that can
make a subscription deliver **nothing**:

> Against a broker or intermediary that accepts a Subscription
> Identifier and then does not stamp what it forwards, a stamped
> subscription receives nothing at all.

This fails closed on purpose. A doubled command is worse than a dropped
one, because the doubling is invisible and the drop is not: every such
message is logged once as

```
WARN mqtt.tcp.unstamped_publish_dropped stamped_subscriptions=2
```

That line is the only signal, and it is also the only way to detect the
non-compliance at all — nothing else in the client can see it. The
topic is deliberately absent from it: everything read off the
connection is, to a static analyser, indistinguishable from the
password this client wrote to the same connection during CONNECT, so
logging any of it raises a clear-text-logging finding a reader then has
to re-derive. A consumer that wants the topic has its own handlers to
log from.

**How to tell whether this applies to you.** Watch for
`mqtt.tcp.unstamped_publish_dropped` after a subscribe that sets an
identifier. If it appears, the path between this client and the
publisher is not stamping: drop the option on that subscription (and
accept re-matching, with the doubling it implies for overlapping
filters) or move the deduplication into your handler. If it never
appears, identifiers are being honoured. Mixing stamped and unstamped
subscriptions on one client works against a broker that stamps as the
specification requires: an identifier-less message goes only to the
unstamped ones, a stamped one only to the subscription it names. It is
not robust against a broker that forwards a publisher's own Subscription
Identifier on the copy it sends for an unstamped subscription (measured
with EMQX 5.8.6): that copy then reaches the stamped subscription the
identifier names, twice, and the unstamped one never. Where overlapping
filters must be attributable, stamp all of them.

**Two further refusals**, each because the silent alternative is worse:
an identifier the client never registered is dropped rather than
broadened into a topic match (it names a subscription this process did
not create — a session resumed from a previous run), and a value
outside `1..268435455` is refused before the encoder, so the error
names the value you chose rather than a frame the client did not write.

**On MQTT 3.1.1** the option returns an error. That dialect carries no
property block, so re-matching is all a v3.1.1 link has, and a client
that must be correct on both dialects cannot rely on identifiers alone.

## Circuit breaker

`Breaker` wraps any `Publisher` and fails fast when the broker is up
but unhealthy — the case the reconnect loop cannot detect. Without it,
a broker that stops acknowledging turns every QoS >= 1 publish into an
`AckTimeout`-long stall.

```go
breaker := mqtt.NewBreaker(client, mqtt.BreakerConfig{
	FailureThreshold: 5,                // consecutive failures to open
	RecoveryTimeout:  30 * time.Second, // fail-fast window before probing
	HalfOpenMax:      1,                // concurrent recovery probes
	OnStateChange: func(from, to mqtt.BreakerState) {
		slog.Warn("mqtt breaker", "from", from.String(), "to", to.String())
	},
})
// Publish through the breaker instead of the raw client:
err := breaker.Publish(ctx, "state/topic", payload, mqtt.QoS1, false)
if errors.Is(err, mqtt.ErrCircuitOpen) {
	// broker unhealthy — dropped fast, no AckTimeout stall
}
```

`ErrAckTimeout`, `ErrConnectionLost` and the broker reason codes that
say the broker itself is in trouble (`*ReasonError` with 0x80
Unspecified error, 0x83 Implementation specific error or 0x97 Quota
exceeded) count as failures. Neutral are `ErrNotConnected` (a publish
refused while the link is down, so an outage does not open the circuit),
every other reason code (0x87 Not authorized, 0x90 Topic Name invalid,
...: an answer about one message or topic), caller-side context
cancellation, local limit violations
(`ErrPacketTooLarge`, `ErrPacketIDExhausted`), and client-side wire
validation errors raised before any bytes reach the broker
(`protocol.ErrProtocolViolation`, `protocol.ErrMalformedPacket`,
`protocol.ErrStringTooLong`) are neutral.

A connection drop fails every QoS 1/2 publish in flight with
`ErrConnectionLost` at once, and each counts: with `FailureThreshold` or more
publishes in flight, one drop opens the circuit even when the reconnect
follows at once. Call `Breaker.Reset` from `Lifecycle.OnConnect` to close it
after a reconnect.

## Wiring helpers

Decorating only half the client is the usual shape: a `Breaker` guards the
publish path, while subscriptions go through the raw client — a breaker there
would only delay resubscription after a reconnect without preventing anything.
`SplitClient` joins the two halves back into one `Client`:

```go
client := mqtt.NewTCPClient(cfg)
breaker := mqtt.NewBreaker(client, mqtt.BreakerConfig{})
session := mqtt.SplitClient(breaker, client) // publish guarded, subscribe direct
```

`Lifecycle.Start` makes exactly one connect attempt and reports its outcome, so
a caller can decide whether a broker that is not there at boot is fatal. A
daemon usually wants to come up and keep trying instead:

```go
lc := mqtt.NewLifecycle(mqtt.LifecycleConfig{}, client)
err := mqtt.ConnectWithRetry(ctx, lc, mqtt.RetryConfig{
    InitialBackoff: time.Second,
    MaxBackoff:     30 * time.Second,
    Logger:         logger,
})
```

It returns `ctx.Err()` on cancellation, so an orderly shutdown is
distinguishable from a broker that never appeared. Once `Start` succeeds,
reconnection is the `Lifecycle`'s own business and `ConnectWithRetry` returns.

## Security

**Trust model.** The code that configures the client — `TCPConfig`, the
handlers and callbacks — is trusted. The broker, the network on a `tcp://`
link and every client that can publish to a topic you subscribe to are not:
every byte the client reads is treated as untrusted input, and its decoders
are bounds-checked and fuzzed.

- **`tcp://` is plaintext.** The password and every message cross the
  network readable and alterable. Use `tls://` beyond a trusted host. The
  client logs `mqtt.tcp.plaintext_credentials` when it sends a password over
  `tcp://`, and `mqtt.tcp.tls_verification_disabled` when certificate
  verification is off. Userinfo in `BrokerURL` is not used to log in; set
  `Username` and `Password`.
- **Handlers receive publisher data.** Every `Message` field is set by the
  publisher or the broker. Strings are well-formed UTF-8 without U+0000 but
  may hold control characters; `Payload` is arbitrary bytes;
  `PayloadFormatUTF8` is the publisher's claim, not a check. Validate before
  acting, and log fields through a structured logger, never verbatim. On
  MQTT 5.0 a message whose topic or string properties break the encoding
  rules reaches no handler: it is dropped and logged, and at QoS 1/2 it is
  answered with PUBACK/PUBREC 0x80; on MQTT 3.1.1 it ends the connection.
- **Size limits.** `MaximumPacketSize` (1 MiB when zero) caps every inbound
  packet before memory is allocated for it. On MQTT 5.0 the client
  advertises it, and a larger packet ends the connection (DISCONNECT 0x95).
  MQTT 3.1.1 cannot advertise a limit: a larger PUBLISH is read past,
  acknowledged and dropped (`mqtt.tcp.oversized_publish_dropped`); any other
  larger packet ends the connection. A property block keeps at most 1024
  User Properties and 1024 Subscription Identifiers. The topic-alias table
  holds at most `TopicAliasMaximum` topics per connection.
- **Credentials stay out of logs and errors.** `TCPConfig` and `TCPClient`
  format with the password, the password in the `BrokerURL` userinfo (the
  username stays) and the CONNECT User Property values redacted; a `BrokerURL` that does not parse is reported
  without its userinfo.

Report a vulnerability privately, see [SECURITY.md](./SECURITY.md).

## Testing

```sh
make test          # race-detector unit + integration tests (mock broker), no network
make test-cover     # tests + coverage report
make cover-check    # per-package coverage gate (COVER_MIN=90 by default)
make fuzz-smoke     # 10s per in-process Fuzz target of every package — cheap CI regression net
make fuzz           # FUZZTIME per Fuzz target of every package (default 5m) — longer local run
make check          # vet + fmt-check + lint + test — the pre-commit/pre-push gate
```

The `e2e/` package exercises real brokers over Docker (mosquitto and
EMQX, both protocol versions, TLS, auth, QoS 0/1/2, retained replay,
LWT, session resumption, reconnection). It is gated by environment
variables and skips itself when no broker is reachable; under
`make test-e2e` (which sets `MQTT_E2E_REQUIRE=1`) a missing broker fails
the run instead:

```sh
make e2e-up      # start mosquitto (plain/TLS/password listeners) + EMQX via docker
make test-e2e    # run ./e2e against the containers started above
make e2e-down    # stop and remove them
```

See the [Development Commands](./CLAUDE.md#development-commands)
section of `CLAUDE.md` for the full target list.

## Contributing

Contributions are welcome, including AI-assisted ones — but you remain
responsible for everything you submit. See the
[AI contribution policy](./AI_POLICY.md) before opening a pull request
or issue; `make check` must pass regardless of how the code was
written.

## Migrating from v0.x

v1.0 defaults to MQTT 5.0, makes `Subscribe` block until SUBACK, and
changes several config field names and error-handling behaviors. See
[MIGRATION.md](./MIGRATION.md) for the full old→new signature table,
before/after diffs and behavior changes.
