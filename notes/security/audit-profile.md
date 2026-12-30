# Security audit profile

What a security audit of this library starts from. It is the input of the
owner's `security-audit` method, which several repositories share and which is
kept outside this one. The page describes structure, assumptions and decisions.
It never names an open finding; report a vulnerability as
[SECURITY.md](../../SECURITY.md) says. The trust model is in the README's
"Security" section and is not repeated here.

go-mqtt is a library. "Entry points" are the functions that take bytes from the
network, and an "attacker" is whoever can send them through a consumer
(openccu-loom, the `go-*2mqtt` bridges, go-hamqtt).

## What is worth protecting

1. **The right message at the right handler, once.** Consumers turn messages
   into device commands; a wrong, repeated or suppressed delivery is an action.
2. **The broker credentials** in `TCPConfig` and in the CONNECT packet.
3. **Availability of the consumer process.** A panic or unbounded memory in the
   read loop ends the whole daemon.

## Attackers

| Attacker | Has | In scope |
| --- | --- | --- |
| Client on the broker | publishes to a subscribed topic: topic, payload, v5 properties | yes, the reference attacker |
| Compromised or imitated broker | every byte the client reads | yes |
| Someone on the path of a `tcp://` link | reads and changes the stream | yes for crashes and resource use; reading the plaintext is accepted |
| Someone on the path of a `tls://` link | cannot present a valid certificate | yes |
| The program that uses the library | configuration, handlers | no, but a trap in the interface is a result |

## Entry points

| Entry point | Default | Protection | Code |
| --- | --- | --- | --- |
| Frame reader | on | `MaximumPacketSize` before the body is allocated | `ReadFrame` in `protocol/wire.go` |
| CONNACK | on | bounds-checked cursor, `validateConnackLimits` | `protocol/connect.go`, `buildConnectResult` in `adapter_tcp.go` |
| PUBLISH and its acknowledgements | on | cursor, property table, property count limit, alias table limit | `protocol/publish.go`, `protocol/properties.go`, `pump.go` |
| SUBACK, UNSUBACK, DISCONNECT, AUTH, PINGRESP | on | cursor; AUTH ends the connection | `protocol/subscribe.go`, `protocol/control.go`, `pump.go` |
| Topic matching and dispatch | on | subscription identifiers, filter match | `protocol/topic.go`, `dispatch` in `pump.go` |
| CA bundle file | opt-in | an unusable file is an error | `readCABundle` in `tls_config.go` |
| Session store supplied by a caller | in memory | the caller's | `SessionStore` in `session.go` |

## Outbound connections

| To | Trust | Code |
| --- | --- | --- |
| MQTT broker, `tcp://` or `tls://` | server name and chain verified for `tls://` unless the caller turns it off; both cases of weak transport are logged | `dial` in `adapter_tcp.go`, `tls_config.go` |

## Expected from libraries

| Module | Expectation |
| --- | --- |
| Go standard library only | `crypto/tls` verifies the server when `ServerName` is set |

## Expected by consumers

From the profiles of openccu-loom and go-hamqtt; an audit here confirms or
rejects each.

- Packet sizes and queues are limited.
- TLS verifies the server unless told otherwise.
- A retained message is recognisable as such in the handler (`Message.Retain`).
- A message reaches only handlers whose filter matches its topic.

## Checks that already run

| Check | Covers | Does not cover |
| --- | --- | --- |
| Fuzzing in CI (`make fuzz-smoke`) | codec, properties, topic matching, the client read loop on hostile frames | targets that open a socket (`make fuzz` only) |
| End-to-end tests against mosquitto and EMQX | TLS with a pinned CA, password login, resumption, retained replay | hostile brokers |
| Scripted mock broker | fault injection at every QoS state | |
| gosec through golangci-lint, CodeQL, govulncheck | data flow, known advisories | protocol logic |
| Coverage gate, race detector | root package and `protocol/` | `e2e/` |

## Accepted by decision

| Decision | Where it is recorded |
| --- | --- |
| `tcp://` with a password works and is logged | README, "Security"; `SECURITY.md`, "Scope" |
| `InsecureSkipVerify` is the operator's choice and is logged | README, "Security"; `SECURITY.md`, "Scope" |
| Handlers run in the read loop; a blocking handler stalls the connection | `MessageHandler` in `client.go` |
| A stamped subscription receives nothing from a broker that does not return the identifier | README, "Subscription identifiers" |
| An oversized PUBLISH on MQTT 3.1.1 is read past, acknowledged and dropped | README, "Security" |
| A malformed topic on MQTT 3.1.1 ends the connection, also in a retained message, because the protocol gives no other answer | README, "Security" |
| A stored publish is resent with its whole message expiry interval, however long the reconnect took; a caller that needs a deadline puts it in the payload | `Publish` in `publish.go` |

## Slices

The topic letters are those of the method's catalogue: E parsers, H outbound, I
secrets, J concurrency, K supply chain, L MQTT.

| # | Slice | Files | Topics | Last audit |
| --- | --- | --- | --- | --- |
| 1 | Codec and inbound messages | `protocol/`, `pump.go`, `client.go` | E, J, L | 2026-12-30, `aa5b3b5` |
| 2 | Connection, credentials, session, reconnect | `adapter_tcp.go`, `tls_config.go`, `session.go`, `publish.go`, `lifecycle.go`, `breaker.go`, `options.go`, `errors.go` | H, I, J, L | 2026-12-30, `aa5b3b5` |
| 3 | Delivery | `.github/`, `.githooks/`, `Makefile`, `script/`, `e2e/` | K | 2026-12-30, `aa5b3b5` |
