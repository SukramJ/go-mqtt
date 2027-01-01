# Changelog

All notable changes to this project are documented in this file. The
format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [1.10.1] - 2027-01-01

### Fixed

- A subscription the broker refuses or does not answer after a reconnect is
  asked for again on the same connection, after 1 s at first and then with
  pauses growing to 5 minutes, until it is granted or unsubscribed. It used to wait for the next reconnect: the client
  stayed connected, and the messages of that filter did not arrive.
- A connect that starts without the former session logs how many
  unacknowledged QoS 1 and 2 messages it discards
  (`mqtt.tcp.unacknowledged_discarded`).

## [1.10.0] - 2026-12-30

### Changed

- On MQTT 5.0 an inbound PUBLISH with Subscription Identifier 0 is refused on
  its own, as one with malformed text is: no handler sees it, QoS 1 and 2 are
  answered with 0x80, and the connection stays up. `protocol.DecodePublish`
  returns a `PublishContentError` for it. A broker can forward the identifier
  a publisher set, so the value says nothing about the connection.
- The warnings `mqtt.tcp.unstamped_publish_dropped`,
  `mqtt.tcp.stamped_publish_topic_mismatch` and `mqtt.tcp.ack_class_mismatch`
  are rate-limited as the other events a peer can repeat: the first 10 per
  connection, then every 1000th, with the attribute `count`. The limit now
  counts each event on its own, so many of one no longer hide another.
- `TCPConfig.MaxInflight` also applies on MQTT 5.0: the smaller of it and the
  broker's Receive Maximum bounds the unacknowledged QoS 1 and 2 messages. A
  client that sets it and connects over 5.0 may send fewer at once than before;
  unset, nothing changes.

### Fixed

- Two `Subscribe` calls in flight for one filter, of which only the first is
  granted: the granted one is the subscription a reconnect restores, with its
  own options and handler. When both fail, no registration is left behind.
- `TCPConfig`, `TCPClient` and the error of `Connect` print no password from a
  malformed `BrokerURL` (no scheme, a percent-encoded `@`, an unescaped `/`,
  `?` or `#` in the password): such a URL is `[redacted]` whole.
- `%#v` of a `*TCPClient` prints its configuration redacted, as `%v` does
  (`(*TCPClient).GoString`).
- After a reconnect, a broker that does not answer the SUBSCRIBE for a
  restored subscription within `AckTimeout` is logged
  (`mqtt.tcp.resubscribe_unanswered`) and reported to
  `TCPConfig.OnResubscribeError` with `ErrAckTimeout`; the client keeps
  waiting. A restored subscription granted a lower QoS than `Subscribe` was
  granted is logged (`mqtt.tcp.resubscribe_qos_lowered`).
- A client with an empty `ClientID` drops an identifier the broker assigned
  when a later CONNECT with it is refused as not valid (0x85); the next connect
  starts clean and asks for a new one.

## [1.9.2] - 2026-12-24

### Changed

- The heads of the files name "The go-mqtt Authors" (`AUTHORS`), and
  the work a file has portions of; `THIRD-PARTY-NOTICES.md` lists the works;
  `docs/provenance.md` has the rules and `script/headercheck` checks them.
- Doc comments on properties, acknowledgements and teardown follow the MQTT
  standards' statements more closely. No API and no behaviour changed.

## [1.9.1] - 2026-12-13

### Changed

- Go 1.27.5 (`go.mod`).

## [1.9.0] - 2026-11-30

### Added

- `(*TCPClient).PublishSize`: the size in bytes of the PUBLISH packet
  `Publish` would send for the same arguments, and `PacketTooLargeError`,
  the error `Publish` now returns for a packet above the broker's Maximum
  Packet Size (it matches `ErrPacketTooLarge`, with the same text, and
  carries the size and the limit).
- `(*TCPClient).ProtocolVersion`: the MQTT version the client speaks.
- `ConnectResult.SessionExpirySeconds`: the MQTT 5.0 Session Expiry
  Interval the session runs under — the broker's CONNACK value when it
  sent one, otherwise the requested one.
- `protocol.ErrTopicAliasInvalid`, wrapped (with the two sentinels it
  wrapped before) by the error `DecodePublish` returns for a Topic Alias
  of 0.
- `protocol.(*AckPacket).Encode`, the name the other packet types' encoders
  have.
- `BreakerConfig.SlowPublish`: when set, a publish that ends with the
  caller's context deadline after running at least that long counts
  toward opening the circuit. Without it a deadline stays neutral, as
  before; the `Breaker` doc now says so, and that a caller whose deadline
  is shorter than `AckTimeout` only reaches the circuit this way. A
  cancelled context stays neutral.
- `protocol.PublishContentError`: on MQTT 5.0, `DecodePublish` returns it
  together with the decoded packet when the structure is intact but a
  rule the publisher controls fails (a topic or string property that is
  not well-formed UTF-8 or carries U+0000, a topic with a wildcard, a
  Payload Format Indicator above 1). It matches
  `protocol.ErrMalformedPacket`; its text carries no bytes of the packet.
- `protocol.FrameTooLargeError`, the error `ReadFrame` now returns for a
  frame above its limit. It matches `protocol.ErrFrameTooLarge` as before,
  with the same text, and carries the frame's header byte and remaining
  length; the reader is left at the frame's body.
- `protocol.MaxRepeatedProperties` and `(*protocol.Properties).Dropped`:
  a decoded property block keeps at most 1024 User Properties and 1024
  Subscription Identifiers; further values are still validated, counted
  and not kept, and the packet is accepted. A PUBLISH with dropped values
  logs `mqtt.tcp.properties_dropped`.
- Sentinels for errors that had none: `ErrBadBrokerURL` (a `BrokerURL`
  that does not parse or names an unsupported scheme),
  `ErrInvalidCAFile`, `ErrLifecycleStarted`, `ErrLifecycleStopped`,
  `protocol.ErrConnectionRefused` (every `V3ConnackError`); a first frame
  that is not a CONNACK now wraps `protocol.ErrProtocolViolation`. The
  texts of the CA-file, lifecycle and CONNACK-refusal errors are unchanged;
  the unsupported-scheme and expected-CONNACK texts now include the
  sentinel's (`mqtt/tcp: mqtt: bad broker url: unsupported scheme "ws"`,
  `mqtt/tcp: mqtt: protocol violation: expected CONNACK, got …`), and the
  broker URL text changed as described below.
- `TCPConfig` implements `fmt.Stringer`, `fmt.GoStringer` and
  `slog.LogValuer`, and `*TCPClient` `fmt.Stringer` and `slog.LogValuer`:
  formatting either prints `Password` and the CONNECT User Property values
  as `[redacted]` and masks the password in `BrokerURL`.
- `ErrAckTimeout`, the sentinel for an acknowledgement that did not
  arrive within `AckTimeout` (before, an unexported error with the same
  text).
- `TCPConfig.OnResubscribeError`, told about every subscription the client
  could not restore after a reconnect (the broker's `*ReasonError`, an
  unavailable feature, or the write error); before, these were only
  logged. The registration stays for the next reconnect.
- `ConnectResult.WildcardSubAvailable`, `SubscriptionIDAvailable` and
  `SharedSubAvailable` (MQTT 5.0 properties 0x28, 0x29, 0x2A; true when
  the broker did not send them).
- `Lifecycle.OnDisconnect` (a callback when the loop sees an established
  connection drop) and `LifecycleConfig.OnConnectError` (every failed
  reconnect attempt, e.g. a broker refusing the credentials); before, both
  were only logged.
- `ErrInvalidConfig`, wrapped by the Connect errors for a configuration
  that can never connect (an invalid will topic or will Response Topic).
  The will-topic
  error texts now include it (`mqtt/tcp: mqtt: invalid configuration: will
  topic: …`).
- `Breaker.Reset`, which closes the circuit and retires the outcome of
  publishes admitted before it.
- Warnings `mqtt.tcp.plaintext_credentials` (a password on a `tcp://`
  connection) and `mqtt.tcp.tls_verification_disabled`
  (`InsecureSkipVerify` without a verify callback), once per connection
  attempt, without the password.

### Security

These fixes close paths a broker, the network on a `tcp://` link or a
publisher on a subscribed topic could use against the client; the lines
under "Changed" give the new behaviour.

- Any publisher on a subscribed topic could make an MQTT 5.0 client close
  its connection by publishing a message whose topic or string property
  breaks the encoding rules (ill-formed UTF-8, U+0000, a wildcard in the
  topic, a Payload Format Indicator above 1) — repeated on every
  redelivery, and on every reconnect for a retained message. Now only that
  message is refused.
- On MQTT 3.1.1 a publisher could end the connection with a PUBLISH above
  `MaximumPacketSize` (a retained one on every reconnect). Now it is read
  past and dropped.
- A broker that withheld acknowledgements blocked every QoS 1/2 `Publish`
  for as long as its ctx allowed. Now the wait for a send permit ends after
  `AckTimeout`.
- A PUBLISH with many User Properties or Subscription Identifiers cost
  memory far above its size. Now at most 1024 of each are kept.
- A handler that panicked on peer data ended the process. Now the panic is
  recovered and logged.
- A large frame arriving slowly could trip the keep-alive watchdog and end
  a healthy connection.
- The password could reach logs: through `%v` of a `TCPConfig`, and through
  the error for a `BrokerURL` with userinfo that does not parse. A broker's
  Reason String reached `ReasonError.Error()` unescaped and unbounded.

### Changed

- `Connect` refuses a `BrokerURL` with userinfo (`user:password@`) or
  without a host with `ErrBadBrokerURL`; the error does not carry the URL.
  Userinfo was dropped without a word and the CONNECT sent without the
  credentials; an empty host dialled the local system. Credentials go in
  `Username` and `Password`.
- On an MQTT 3.1.1 link, the first `Subscribe` of a client with
  `WithNoLocal`, `WithRetainAsPublished` or a Retain Handling other than
  `SendRetained` logs `mqtt.tcp.subscribe_options_ignored`: the options
  have no effect there.
- An MQTT 5.0 PUBLISH whose content breaks such a rule no longer closes
  the connection with 0x81: the client refuses that one message (no
  handler call; PUBACK or PUBREC 0x80, a QoS 2 exchange ends there),
  logs `mqtt.tcp.publish_refused` (rate-limited, with the rule, QoS and
  packet identifier) and keeps the connection and its topic aliases. On
  MQTT 3.1.1 the connection is still closed.
- `mqtt.tcp.properties_dropped` goes through the per-connection rate
  limit of the other peer events; its attribute `count` is now `dropped`
  (`count` is the rate limiter's running count). A message whose
  Subscription Identifiers name no subscription of this client is still
  dropped, now with `mqtt.tcp.unknown_subscription_id_dropped`.
- A QoS 1/2 `Publish` waits for a send permit (the broker's Receive
  Maximum, or `MaxInflight` on MQTT 3.1.1) at most `AckTimeout` and then
  returns `ErrAckTimeout`. When no permit has been granted or has come back
  for a whole `AckTimeout` although the client read a whole packet from the
  broker meanwhile and has nothing unread (it is not inside a packet, a
  message handler or an acknowledgement write), the client closes the
  connection (MQTT 5.0: DISCONNECT 0x80) and logs
  `mqtt.tcp.send_quota_stalled`, so the reconnect starts with a fresh
  quota. This is judged on the quota, not on one wait, so it also happens
  for callers whose context deadline is shorter than `AckTimeout`. A wait
  during which the client's own read loop was held up (a slow handler, a
  large packet still arriving) only returns `ErrAckTimeout`, and so does a
  wait against a broker that keeps a packet half-sent or never lets the
  read buffer run empty.
- A connect while an earlier connection's read loop is still inside a
  message handler logs `mqtt.tcp.previous_loops_running`; such a handler
  can overlap the new connection's deliveries (documented on
  `MessageHandler`).
- A `Publish`, `Subscribe` or `Unsubscribe` whose write fails (the
  connection closed under it, or a write deadline expired) returns an
  error wrapping `ErrConnectionLost` and the socket error, instead of the
  socket error alone.
- A resumed session whose new CONNACK lowers the Receive Maximum below
  what is still in flight re-sends only that many messages at once and the
  rest, in their original order and ahead of new traffic, as
  acknowledgements come back; the send quota never grows past the
  Receive Maximum.
- A reconnect no longer replays a subscription whose own `Subscribe` is
  still waiting for its SUBACK; it replays the acknowledged registration
  that one replaced, if any.
- Bytes that arrive on the connection count as liveness for the PINGRESP
  watchdog: a frame that takes longer than the watchdog window to arrive no
  longer ends the connection. A peer that stops sending still trips it.
- `Breaker` no longer counts `ErrNotConnected`: a publish refused while
  the link is down neither opens the circuit nor fails a probe, so the
  first publishes after a reconnect are not refused with
  `ErrCircuitOpen`. Of the broker's reason codes only 0x80 Unspecified
  error, 0x83 Implementation specific error and 0x97 Quota exceeded count;
  any other (0x87 Not authorized, 0x90 Topic Name invalid, ...) is
  neutral. `ErrAckTimeout` and `ErrConnectionLost` count as before.
- `Publish`, `Subscribe` and `Unsubscribe` return the ctx's error and put
  nothing on the wire when the ctx is already done.
- `Unsubscribe` removes the local registration also when it fails (it
  still returns the error: `ErrNotConnected`, `ErrConnectionLost`,
  `ErrAckTimeout`, the ctx's error, a write error, ...), so the filter is
  not subscribed again on the next reconnect; only a broker rejection
  (`*ReasonError`) keeps it, and a ctx that is already done changes
  nothing.
- A zero or negative `AckTimeout` or `DialTimeout` selects the default
  (before, a negative value was used as is).
- `Subscribe` refuses locally, with an error wrapping
  `protocol.ErrProtocolViolation`, a wildcard filter, a `$share/` filter or
  a Subscription Identifier the broker advertised as unavailable; the
  reconnect's resubscribe skips such a subscription
  (`mqtt.tcp.resubscribe_unsupported`) instead of sending a SUBSCRIBE the
  broker answers with a DISCONNECT (§3.2.2.3.11-13).
- A failed re-`Subscribe` of a registered filter with a new Subscription
  Identifier restores the previous identifier with the previous handler.
- The first connect of a `TCPClient` always sends Clean Start 1, also with
  `CleanStart: false`: the client holds no session state yet, and
  MQTT 5.0 [MQTT-3.2.2-4] forbids accepting a resumed one (3.1.1 §3.2.2.2
  leaves it to the client; this client refuses on both). Later reconnects of the
  same `TCPClient` ask to resume as before; a process restart therefore
  does not resume the broker's session. On MQTT 5.0 with
  `SessionExpirySeconds: 0` every connect starts clean (the session ends
  with the connection anyway).
- A resumable connect of a client configured with an empty `ClientID`
  reuses the broker's Assigned Client Identifier of the last connection;
  with none (always on MQTT 3.1.1) every connect starts clean, as
  [MQTT-3.1.3-7] requires on 3.1.1. `protocol.ConnectPacket.Encode`
  refuses a 3.1.1 CONNECT with an empty ClientID and Clean Session 0.
- Session replay drops a stored PUBLISH the resumed session cannot carry
  (above the broker's Maximum Packet Size or Maximum QoS, or retained when
  Retain Available is 0) with its packet identifier and send permit, and
  logs `mqtt.tcp.replay_dropped`; before, it was resent into a broker
  DISCONNECT or kept unsent for good.
- A PUBACK for a QoS 2 PUBLISH or a PUBREC for a QoS 1 PUBLISH ends the
  connection as a Protocol Error (DISCONNECT 0x82 on MQTT 5.0,
  `mqtt.tcp.ack_qos_mismatch`); before, a PUBACK completed a QoS 2
  `Publish` as delivered.
- A CONNACK Maximum Packet Size below 6 bytes is refused like 0: the
  client could not send its own acknowledgements within it.
- `KeepAlive` above 65535 s is clamped to 65535 s, the most the CONNECT
  carries, for the ping schedule too.
- `ConnectWithRetry` gives up at once on an error retrying cannot heal
  (`ErrLifecycleStarted`, `ErrLifecycleStopped`, `ErrBadBrokerURL`,
  `ErrInvalidConfig`), and with `ErrLifecycleStopped` when the
  `Lifecycle` it drives was stopped while it waited between attempts;
  before, it retried them until its ctx ended and could start a lifecycle
  after `Stop` had returned.
- `Disconnect` returns an error wrapping `ctx.Err()` when its ctx ends
  before the connection's goroutines have exited (before, nil), and waits
  for them without holding the lock `Connect` takes, so a `Disconnect`
  called from a handler no longer blocks every later `Connect`.
  `Lifecycle.Stop` returns that error.
- `protocol`: the PUBLISH, SUBSCRIBE, UNSUBSCRIBE and CONNECT (will)
  encoders apply the topic rules and return `ErrProtocolViolation` for a
  wildcard or empty topic name (an empty one is allowed on MQTT 5.0 with a
  Topic Alias), a wildcard Response Topic, or a filter with `#` before its
  last level; length, UTF-8 and U+0000 errors keep their sentinels.
  `SubscribePacket.Encode` refuses No Local on a `$share/` filter on MQTT
  5.0 ([MQTT-3.8.3-4]). The root package checked all of these already.
- `protocol.MatchTopic` matches nothing for a filter with `#` before its
  last level (before, everything below that level).
- `protocol.ReadFrame` returns `io.ErrUnexpectedEOF` for a stream that ends
  inside a frame, also before the body; `io.EOF` only for one that ends
  between frames.
- `NewClientTLSConfigWithCA`: a CERTIFICATE block that does not parse now
  wraps `ErrInvalidCAFile` too.
- MQTT 3.1.1: a packet of type 15 (reserved there) is logged as
  `mqtt.tcp.reserved_packet_type` (before, `mqtt.tcp.unexpected_auth`); the
  connection ends as before.
- A QoS 1/2 `Publish` registers for its acknowledgement before it stores
  the message, so an acknowledgement that arrives early resolves it.

- MQTT 3.1.1: a PUBLISH larger than the inbound limit
  (`MaximumPacketSize`, 1 MiB when zero) is read past and acknowledged
  (PUBACK, or PUBREC with the usual duplicate record for QoS 2) instead of
  ending the connection; no handler sees it, and
  `mqtt.tcp.oversized_publish_dropped` is logged without the topic. MQTT
  3.1.1 allows packets up to 256 MB and has no size negotiation; this
  client reads its limit as a permanent policy, not the Transient Error
  that [MQTT-4.8.0-2] says ends the connection. Any other oversized 3.1.1
  packet still ends it.
- MQTT 5.0: a packet larger than the inbound limit now ends the connection
  with DISCONNECT 0x95 (Packet too large, §3.1.2.11.4) and
  `mqtt.tcp.packet_too_large`, a malformed remaining length with 0x81
  (§4.13.1) and `mqtt.tcp.malformed_frame`; before, the connection closed
  without a DISCONNECT and logged `mqtt.tcp.read`.
- MQTT 5.0 with `ReceiveMaximum` set: an inbound QoS 2 exchange beyond it,
  counted per connection, ends the connection with DISCONNECT 0x93
  (§3.3.4) and `mqtt.tcp.receive_maximum_exceeded`.
- A handler that panics no longer ends the process: the panic is
  recovered, logged as `mqtt.handler_panic` (with the stack for the first
  ten, then one line in every thousand with a count; never the panic value
  or the topic), the message is acknowledged as if the handler had
  returned, and delivery continues. See `MessageHandler`.
- A PUBLISH carrying a Subscription Identifier reaches that subscription
  only when its topic matches the subscription's filter; otherwise it is
  dropped with `mqtt.tcp.stamped_publish_topic_mismatch`.
- The warnings `ack_unknown_id`, `pubrec_unknown_id`, `pubrel_unknown_id`,
  `suback_unknown_id`, `unsuback_unknown_id` and
  `oversized_publish_dropped` share one counter per connection: the first
  ten are logged, then one in every thousand, each with a `count`. The
  frames themselves are answered as before.
- A keep-alive timeout while a handler runs is logged as
  `mqtt.tcp.handler_blocked` with the time the handler has run, instead
  of `mqtt.tcp.ping_timeout`.
- `protocol.MatchTopic` no longer allocates.
- `mqtt.tcp.server_disconnect` logs the broker's reason as
  `reason_code=0x8E` instead of its name.
- `ReasonError.Error()` quotes the broker's Reason String (control
  characters escaped) and cuts it at 256 bytes; `ReasonError.Reason`
  keeps it as received.
- A `BrokerURL` that does not parse and contains `@` yields an error
  without the URL or the parser's message (`mqtt/tcp: mqtt: bad broker
  url (userinfo redacted)`); the parser's error stays reachable with
  `errors.As`. Without `@` the text is `mqtt/tcp: mqtt: bad broker url: `
  followed by the parser's.
- `Lifecycle`: once the run context has ended (`Stop`, or a cancel of
  `Start`'s ctx) the reconnect loop makes no further connect attempt and
  fires no `OnDisconnect` or `OnConnectError` for one, also when a
  connection-lost signal was pending at the same moment.
- A `tls://` link torn down after a failed write, or by the client
  without a `Disconnect`, closes the socket without a TLS close_notify, and
  every teardown fails the waiters, clears `IsConnected` and signals the
  lost connection before it closes the socket; before, a peer that stopped
  reading delayed all of it by up to 5 s.
- A broker that stops reading holds `Publish`, `Subscribe`, `Unsubscribe`
  and `Disconnect` only as long as their ctx, no longer up to `AckTimeout`:
  the wait for another write to finish ends with the ctx (nothing is
  written, the link stays up), and a ctx deadline earlier than
  `AckTimeout` bounds the write itself (a write cut that way ends the
  link, as a write past `AckTimeout` did, and its error wraps the ctx's).
  A `Disconnect` whose ctx has already ended still sends its DISCONNECT
  within `AckTimeout`.
- `Connect` replays a resumed session within its ctx (each frame still
  within `AckTimeout`); when the ctx ends during the replay it fails with
  the ctx's error and keeps the stored state for the next connect. Before,
  the ctx did not cut a replayed frame short.
- `Disconnect` (and so `Lifecycle.Stop`) waits, bounded by its ctx, for
  the loops of every earlier connection too, not only the current one: a
  second concurrent `Disconnect`, or one after a drop, no longer returns
  nil while a read loop of a torn-down connection still runs a handler; it
  returns the ctx's error instead.
- A PUBACK, PUBCOMP or failed PUBREC resolves its `Publish` before the
  packet identifier and the send permit are freed, and one read from a
  connection that is being torn down no longer completes the exchange a
  resumed session has just resent (it stays in flight there).
- A `Subscribe` or `Unsubscribe` whose ctx or `AckTimeout` ends before the
  SUBACK/UNSUBACK keeps its packet identifier until the acknowledgement
  arrives or the connection ends ([MQTT-2.2.1-3]); the late
  acknowledgement is logged at debug as `mqtt.tcp.late_ack` instead of
  resolving another request that reused the identifier.
- An invalid inbound topic alias closes the connection with the reason
  code §3.3.4 assigns: 0x82 Protocol Error for an alias with no mapping
  (was 0x94) and 0x94 Topic Alias invalid for an alias of 0 (was 0x81
  Malformed Packet). An alias above `TopicAliasMaximum` still gets 0x94.
  In `protocol`, a Topic Alias of 0 wraps `ErrProtocolViolation` besides
  `ErrMalformedPacket`.
- A QoS 2 `Publish` whose PUBCOMP carries an error code (0x92 Packet
  Identifier not found) after a successful PUBREC returns nil instead of
  a `*ReasonError`: the broker owned the message from the PUBREC on. The
  mismatch is logged as `mqtt.tcp.pubcomp_error` (rate-limited).
- A 5.0 `Connect` answered with the 3.1.1 CONNACK return code 0x01 (a
  broker that speaks only 3.1.1) returns a `*ReasonError` with code 0x84
  Unsupported Protocol Version instead of a malformed-packet error, so
  the error names the remedy, `ProtocolV311`.

### Deprecated

- `protocol.(*AckPacket).EncodeAck`: use `Encode`.
- `SessionStore`, `StoredMessage`, `StoredKind` and its constants: no
  configuration accepts a store; they will be removed in the next major
  version.
- `protocol.V3ConnackError` and `protocol.ErrConnectionRefused`: the
  client reports a refusing CONNACK as `*ReasonError` on both versions.

### Fixed

- A resumed session re-sends every stored PUBREL at once; only stored
  PUBLISHes wait when the new Receive Maximum is lower than what is in
  flight. A PUBREL may not wait for the quota ([MQTT-3.3.4-8]), and one
  re-sent for a PUBLISH of an earlier connection holds no permit on the
  new one. A PUBREC for a PUBLISH still waiting to be re-sent no longer
  lets more PUBLISHes than the Receive Maximum go out.
- A reconnect that lands between a successful SUBACK and the return of
  its `Subscribe` no longer leaves that filter out of the new session: the
  registration is confirmed before `Subscribe` is woken.
- The session-state updates of an inbound QoS 2 exchange and of an
  outbound PUBREC run under the connection's teardown guard, so a read
  loop that outlives its connection cannot write them into the session of
  the next connection.
- A `Lifecycle.Start` after `Stop` that overlaps an earlier `Start` still
  in its first connect now owns the lifecycle: once its connect succeeds
  it returns nil and keeps its session and reconnect loop. The earlier
  `Start` returns `ErrLifecycleStopped` and touches neither; before, when
  its connect failed on the context `Stop` cancelled, it cleared the
  started state of the new one, and when its connect succeeded, it started
  a second reconnect loop and returned nil although `Stop` had run. With
  no newer `Start` live, the earlier `Start` still disconnects the session
  it connected. With a `Connector` other than `TCPClient`, an earlier
  `Start` that stood back for a newer one whose connect then fails leaves
  its session connected without a reconnect loop; `TCPClient` serialises
  `Connect` and `Disconnect`, so there it cannot happen.

## [1.8.0] - 2026-11-26

### Changed

- **Breaking:** the module path is now `sukramj.dev/go-mqtt` (was
  `github.com/SukramJ/go-mqtt`). Update imports and `go.mod`; the vanity
  path resolves to the same repository.

## [1.7.0] - 2026-10-26

### Added

- **`NewClientTLSConfigWithCA(serverName, caFile, insecureSkipVerify)`**
  for a broker whose certificate chains to a private CA. A non-empty
  `caFile` (PEM, one or more CA certificates) becomes the config's
  `RootCAs` and replaces the system trust store for that connection; an
  empty one makes the call identical to `NewClientTLSConfig`. Every
  problem with the file is an error instead of a silent fallback to the
  system roots — unreadable, no certificate in it, a `CERTIFICATE` block
  that does not parse, or a non-certificate block such as a private key —
  and the error names the file and the offending block. Asking for a CA
  and `insecureSkipVerify` at once is refused with the new
  `ErrInsecureWithCA`, since verification would be off and the CA never
  consulted. Purely additive: `NewClientTLSConfig` is unchanged.

### Security

- Built with Go 1.27.3, which fixes Go standard-library vulnerabilities
  (net/http and HTTP/2, crypto/tls, net/textproto, html/template).
- golangci-lint v2.14.0 (reads Go 1.27's export data).

## [1.6.0] - 2026-10-02

### Changed

- **Requires Go 1.27.** The module's `go` directive is now `go 1.27`, so
  consumers must build with Go 1.27 or newer. No exported signature and
  nothing on the wire changes.

### Documentation

No code changes: nothing exported moves and nothing on the wire changes.

- **`WithSubscriptionID` is documented.** It appeared in v1.5.0 and
  changed behaviour in v1.5.1 without a single mention in `README.md` or
  `CLAUDE.md`, for the one feature in this module that can make a
  subscription deliver nothing. README gains a *Subscription
  identifiers* section covering the mechanism (§3.3.4: a server MUST
  include the identifier of every subscription it forwarded a PUBLISH
  for), the reason it exists (one PUBLISH copy per matching
  subscription, so topic re-matching runs every matching handler on
  every copy — two overlapping filters means a handler runs twice per
  message, measured against Mosquitto 2.1.2), and the fail-closed trade
  stated plainly: against a broker or intermediary that accepts an
  identifier and then does not stamp what it forwards, **a stamped
  subscription receives nothing**, and the only signal is
  `mqtt.tcp.unstamped_publish_dropped`. It is written as a condition a
  reader can check against their own deployment — watch for that line
  after a subscribe that sets an identifier — rather than as a claim
  about any particular broker.

  `CLAUDE.md` gains the same split under `TCPClient`, as the invariant a
  future change to `dispatch` must not break: identifier-carrying and
  identifier-less PUBLISHes take two non-overlapping paths, and the
  second one must never reach a stamped subscription.

- **The "silently no-ops on a v3.1.1 link" line in README now names its
  exception.** `WithSubscriptionID` is refused on v3.1.1, not dropped.

- **The consumer list in `CLAUDE.md` named four consumers; there are
  seven**, each verified against its own `go.mod` on `origin/main`:
  `openccu-loom`, `go-mtec2mqtt`, `go-zendure2mqtt`,
  `go-homeconnect2mqtt`, `go-daikin2mqtt`, `go-unifi2mqtt` and
  `go-hamqtt`. The last is the one the old list could least afford to
  omit: all six of the others import `go-hamqtt`, so it sits between
  this module and every other consumer, and a break here can reach a
  bridge twice — directly and through `go-hamqtt`'s pin.

- **v1.5.1's entry said the dropped-message warning carries the topic.**
  It does not, as that entry's own next paragraph explains. Corrected in
  place, dated; the released text is not rewritten.

## [1.5.1] - 2026-09-12

### Fixed

- **An identifier-less PUBLISH was matched by topic against *stamped*
  subscriptions**, which restored the doubled handler that
  `WithSubscriptionID` was added to remove.

  MQTT 5.0 §3.3.4 requires a server to include the identifier of
  **every** subscription it forwarded a PUBLISH for, so a message
  arriving with no identifier was forwarded for no stamped
  subscription. Matching it by topic against one therefore delivered a
  copy the broker never sent for it. Measured: one stamped overlapping
  route plus one unstamped broad subscription on the same client, and a
  single published message ran the stamped handler twice.

  An identifier-less message now reaches only subscriptions that carry
  no identifier. When every subscription is unstamped — an MQTT 3.1.1
  link, or a client that never asked for an identifier — nothing
  changes.

  This fails **closed**: a broker or intermediary that accepts a
  Subscription Identifier and does not stamp what it forwards will now
  deliver nothing to a stamped subscription. That is deliberate — a
  doubled command is worse than a dropped one, because the doubling is
  invisible — and it is no longer silent: the drop is logged as
  `mqtt.tcp.unstamped_publish_dropped` with the topic and the number of
  stamped subscriptions.

  > **Correction (2026-09-13).** "with the topic" is wrong and
  > contradicts the very next paragraph of this entry. The warning
  > carries `stamped_subscriptions` only; the topic is deliberately
  > absent, for the reason given below. The released entry is kept as
  > published and corrected here rather than rewritten.

  The topic is deliberately not logged. Everything read off the
  connection is, to a static analyser, indistinguishable from the
  password this client wrote to the same connection during CONNECT, so
  logging any of it raises a clear-text-logging alert a reader then
  has to re-derive. The count alone still names the condition, and a
  consumer that wants the topic has its own handlers to log from.

## [1.5.0] - 2026-09-12

MQTT 5.0 Subscription Identifiers, so a client can tell which of its own
subscriptions a delivered message arrived for. Additive: a caller that
does not ask for one sees exactly the previous behaviour.

### Added

- `WithSubscriptionID(id uint32)` sets the Subscription Identifier
  (§3.8.2.1.2) on a single `Subscribe` call, and `dispatch` then
  delivers a stamped PUBLISH only to the subscription that identifier
  names.

  The measured reason: a broker sends one copy of a PUBLISH **per
  matching subscription** (§3.3.4), and deciding delivery by
  re-matching each copy's topic against every registered filter
  multiplies the two. Two overlapping filters, two copies, both
  handlers on each copy — a handler runs twice per published message.
  That was measured against Mosquitto 2.1.2 on both dialects while
  tracking down a consumer whose command handler performed its write
  twice, with nothing in any log. Identifiers turn the broker's
  fan-out into something the client can attribute.

  > **Correction (2026-12-24).** MQTT 5.0 §3.3.4 requires one copy
  > ([MQTT-3.3.4-2]) and allows one more for each further matching
  > subscription; how many are sent is the broker's choice. Mosquitto
  > 2.1.2 sends one per subscription, as measured. The same holds for the
  > README description under 1.6.0.

  Three deliberate refusals, each because the silent alternative is
  worse than an error:
  - An identifier the client never registered is **dropped**, not
    broadened into a topic match. It names a subscription this process
    did not create — a session resumed from a previous run — and
    guessing a handler for it would deliver a message to code that
    never asked for it.
  - The option is **refused on an MQTT 3.1.1 link** rather than
    ignored. That dialect has no property block, so a silently dropped
    identifier would leave a caller believing its deliveries are
    attributable while the client is still re-matching topics — the
    exact failure the option exists to prevent, now invisible.
  - A value outside 1..268435455 is refused **before** the encoder, so
    the error names the value the caller chose instead of a frame it
    did not write.

  The identifier is replayed with its filter on reconnect. A broker
  holds it as part of the subscription and forgets it with the
  session, so a replay that omitted it would leave attribution
  silently working before a drop and silently not after it.

  Note for a client that must be correct on both dialects: identifiers
  are MQTT 5.0 only, so they are an improvement on a v5 link and not a
  substitute for keeping overlapping filters disjoint.

## [1.4.0] - 2026-09-09

Two additive helpers extracted from the consuming bridges, where each
existed in four or five near-identical copies. No behavior changes.

### Added

- `SplitClient(Publisher, Subscriber) Client` joins a decorated
  publisher and an undecorated subscriber into one `Client`. Every
  `go-*2mqtt` bridge carried its own `mqttSession` struct doing exactly
  this, so a `Breaker` could guard the publish path while subscriptions
  went through the raw client.
- `ConnectWithRetry(ctx, Starter, RetryConfig)` retries
  `Lifecycle.Start` with exponential backoff until it succeeds, the
  context is done, or `MaxAttempts` is reached. `Start` deliberately
  makes a single attempt so a caller can treat a missing broker as
  fatal; a daemon almost never wants that, and two bridges had written
  the same `startMQTT` wrapper to say so. `Starter` is an interface, so
  a consumer can substitute a fake without a broker.

### Fixed

- `TestSessionReplayCleanStartDiscardsStore` reconnected without first
  waiting for the read loop to clear the link after `InjectTCPReset()`,
  and could fail with `ErrAlreadyConnected` under load. It now performs
  the same wait as every other reset-then-reconnect test in the suite.
  Test-only; no production code was involved.

## [1.3.0] - 2026-08-16

Fixes across the wire codec, the connection core, the supporting
components and the test/CI infrastructure, by severity below. Exported
API changes are purely additive.

### Added

- `LifecycleConfig.FlapWindow` (default 10s): a connection that drops
  within this window of coming up counts as flapping and reconnects
  with an exponentially growing delay instead of immediately.
- `ConnectResult.ServerKeepAliveSet`: distinguishes a broker-sent
  Server Keep Alive of 0 (keep-alive disabled, §3.1.2.10 — the client
  now stops pinging entirely) from the property being absent.
- Shared-subscription support in the codec: `protocol.MatchTopic`
  matches a `$share/{ShareName}/{filter}` subscription against the
  real delivery topic (prefix stripped per §4.8.2) — previously such a
  subscription silently dropped every inbound message — and
  `protocol.ValidateTopicFilter` enforces the §4.8.2 structural rules.

### Fixed

- **Teardown/Connect race poisoning a healthy session (high).**
  `teardownLink` cleared the link pointer before failing the shared
  waiters and send quota; a `Connect` landing in that window
  established a healthy session whose quota the stale teardown then
  marked failed — every QoS>0 publish returned `ErrConnectionLost`
  forever while `IsConnected()` reported true, unrepairable by the
  reconnect loop. Shared state is now poisoned before the pointer is
  cleared.
- **Undamped reconnect storm against a flapping broker (high).** The
  event-driven reconnect path had no delay and reset the backoff on
  every loss, redialling a broker that accepts CONNECTs and
  immediately drops the socket at measured ~6000 dials/s. See
  `FlapWindow` above.
- **Circuit breaker tripped by client-side validation errors (high).**
  `protocol.ErrProtocolViolation`/`ErrMalformedPacket`/
  `ErrStringTooLong` raised before any bytes reach the wire (invalid
  topic, QoS above the broker maximum, ...) counted as broker failures,
  so one malformed topic opened the circuit for every healthy publish —
  contrary to the documented contract. They are neutral now.
- **Cross-session release in the read loop (medium).** The terminal-ack
  paths released packet identifiers and quota permits unguarded; a read
  loop stalled inside a store call across a reconnect could free an
  identifier owned by the new session and credit its quota past the
  negotiated Receive Maximum (§4.9). Both now release through the
  generation-checked paths keyed to the link's session.
- **Spurious reconnect after an intentional Disconnect (medium).** The
  read/keep-alive loops ignored the graceful flag, so a broker closing
  the socket in response to our own DISCONNECT signalled a connection
  loss and made the Lifecycle reconnect a session the caller had just
  shut down.
- **Breaker outcomes booked against the wrong state (medium).** Every
  state transition now bumps an epoch and outcomes from a superseded
  epoch are discarded: a straggler publish can no longer free a
  half-open probe slot it never held (admitting more than
  `HalfOpenMax` concurrent probes) or close the circuit on stale
  pre-trip evidence. `OnStateChange` callbacks are additionally
  delivered in transition order.
- **Backoff-collapsing jitter (medium).** `Jitter >= backoff` made a
  large share of reconnect delays non-positive (an immediate-retry
  spin); jittered delays are clamped to a floor of half the nominal
  value, config defaulting handles negative values, and an inverted
  `MaxBackoff < InitialBackoff` pair is raised.
- **CONNACK sanity (low).** Session Present=1 answering CleanStart=1
  refuses the session ([MQTT-3.2.2-4]); a phantom `ConnectResult` is no
  longer published when the connect fails during session replay.
- **QoS 2 recovery (low).** A PUBREC/PUBREL for an unknown packet
  identifier is answered with reason 0x92 (Packet Identifier not
  found) on v5 — previously warn-logged and left unanswered, stranding
  the broker's QoS 2 flow in a retransmit loop.
- **Watchdog and dispatch robustness (low).** The PINGRESP counter
  increments before the PINGREQ write (restoring the documented
  one-lost-PINGRESP tolerance); server-to-client-illegal packets
  (second CONNACK, SUBSCRIBE, PINGREQ, ...) tear the connection down
  per §4.13 instead of being read past; `Lifecycle.Start` drains a
  stale ConnectionLost token buffered before its first connect.
- **Stored-payload aliasing (low).** QoS>0 publishes deep-copy the
  payload (and v5 correlation data) into the session store, so a caller
  reusing its buffer can no longer corrupt the DUP replay after a
  resumed session; the buffer-ownership rule is documented on
  `Publish`.
- **Codec spec conformance (low).** The wire codec now rejects: Topic
  Alias 0, packet identifier 0 on every packet carrying one, DUP=1 on
  QoS 0, non-minimal Variable Byte Integers ([MQTT-1.5.5-1]), more than
  one Subscription Identifier on a SUBSCRIBE, out-of-range property
  values (zero Receive Maximum/Maximum Packet Size, non-boolean flag
  properties, Maximum QoS > 1), Session Present=1 with an error reason
  code, out-of-range SUBACK/UNSUBACK reason codes (previously
  surfaced as a nonsense "granted QoS 3" with a nil error), and
  unsupported protocol versions in every encoder and decoder.
  `ReadFrame` caps the total packet size (§2.1.4) instead of the
  remaining length.
- **Test/CI/infrastructure (low/medium).** ci.yml actions pinned by
  commit SHA and lint tools by version; the release workflow's
  CHANGELOG extraction matches the heading literally instead of via an
  unescaped regex; expired e2e TLS certs are regenerated instead of
  reused; the e2e Server Keep Alive scenario is reachable against the
  harness's own mosquitto; stale documentation (breaker coverage,
  reconnect semantics, a dead e2e env var, copyright headers) aligned
  with reality.

## [1.2.0] - 2026-07-07

Hardening release: fixes in concurrency, decoder robustness, resource
exhaustion, spec conformance, error handling, TLS/trust boundaries and
test coverage. No exported signatures
changed; the behavior changes are confined to inputs/states that were
already broken (malformed frames, misconfiguration, races).

### Fixed

- **Concurrent `Connect`/`Disconnect` TOCTOU.** Both calls are now
  serialised end-to-end by an internal mutex, so two concurrent
  `Connect` calls can no longer establish two live links sharing one
  session state (double read loops, clobbered send quota, spurious
  `ErrConnectionLost` on the healthy link), and `Disconnect` can no
  longer report success while a concurrent `Connect` is mid-handshake.
  `teardownLink` additionally refuses to fail the shared waiters/quota
  when the link being torn down is not the current one.
- **Cross-epoch quota/packet-id releases.** `quota` and the packet-id
  allocator carry a generation counter, bumped on every reset. A
  Publish/Subscribe goroutine that stalls across a teardown+reconnect
  and then unwinds can no longer over-credit the send quota past the
  broker's Receive Maximum or free a packet identifier the new session
  handed to another exchange; its writeFrame-failure cleanup is skipped
  wholesale when the session epoch has advanced (the state now belongs
  to the resumed session's replay).
- **Forged/mismatched acknowledgements.** Ack waiters are typed by
  acknowledgement class (publish-ack / SUBACK / UNSUBACK). A SUBACK
  carrying the packet identifier of an in-flight QoS>0 PUBLISH — a
  hostile-broker data-integrity lie that previously resolved the
  Publish as successful and leaked its quota permit — is now
  warn-logged and ignored; the waiter resolves through the real ack or
  its timeout.
- **Resumed-session replay ordering.** Stored QoS>0 state and
  resubscriptions are replayed *before* the link pointer is published,
  so a concurrent `Publish` can no longer jump ahead of (or interleave
  with) the DUP replay ([MQTT-4.4.0-1] / v5 §4.4). Until replay
  completes, publishes keep failing fast with `ErrNotConnected`.
- **`Lifecycle.Stop` racing `Start`'s first connect.** A `Stop` that
  landed while the synchronous first connect was in flight could
  return success and leave the session connected with no reconnect
  loop. `Start` now detects the intervening `Stop`, disconnects the
  just-established session and returns a "stopped during start" error.
- **`Unsubscribe` clobbering a newer registration.** The local handler
  removal is token-checked (mirroring the Subscribe rollback guard), so
  a concurrent `Subscribe` for the same filter that registered while
  the UNSUBSCRIBE was in flight keeps its live registration.
- **Blocked-handler session poisoning.** A QoS 2 `MessageHandler` that
  blocks across a teardown+reconnect no longer records its inbound
  dedup entry into the next session's freshly reset store (which would
  swallow a future QoS 2 message reusing the identifier as a
  duplicate); QoS 1 acks are likewise skipped on a dead link.
- **Caller-supplied `TLSConfig` with empty `ServerName`.** The config
  is now cloned per connection and an empty `ServerName` is filled from
  the broker URL, so the natural CA-pinning config (`RootCAs` only)
  completes a *verified* handshake instead of failing with an error
  that steers operators toward `InsecureSkipVerify`.
- **Credential leak in the connected log.** `mqtt.tcp.connected` logs
  the redacted broker URL (`url.Redacted()`), so a password embedded in
  the URL userinfo no longer reaches the structured log stream on every
  reconnect.

### Changed

- **Malformed acknowledgements are now fatal (spec §4.13.1).** A
  PUBACK/PUBREC/PUBCOMP/PUBREL/SUBACK/UNSUBACK the codec cannot decode
  closes the connection (DISCONNECT 0x81 on v5) instead of being
  warn-logged and skipped — previously the in-flight exchange leaked
  its stored entry, packet identifier and send-quota permit forever on
  a long-lived connection. Well-formed acks for unknown identifiers are
  still warn-and-continue.
- **Write deadlines on every socket write.** `writeFrame` bounds each
  write/flush with `AckTimeout`, and a failed write tears the link down
  (a deadline can expire mid-frame, poisoning the stream). A zero-window
  or half-open broker can no longer wedge `Publish` — and the keep-alive
  watchdog with it — for the kernel's ~15-minute TCP retransmission
  timeout while holding the send mutex.
- **`DialTimeout` now truly bounds the whole connect.** One absolute
  deadline covers the dial, TLS handshake, CONNECT flush *and* CONNACK
  wait (previously the CONNECT write was unbounded and the CONNACK wait
  added a second `DialTimeout` on top). Cancelling the caller's context
  now aborts an in-flight CONNACK wait promptly — and `Connect` can no
  longer succeed on a context the caller has already abandoned.
- **No DISCONNECT on MQTT 3.1.1 protocol errors.** The v3 DISCONNECT is
  defined as a clean disconnect that discards the Last Will
  ([MQTT-3.14.4-3]); on a protocol-error teardown the client now closes
  the socket abruptly instead, keeping the LWT armed. v5 behavior
  (DISCONNECT 0x81) is unchanged.
- **Inbound PUBLISH validation.** `protocol.DecodePublish` now rejects
  (as `ErrMalformedPacket`, closing the connection) a QoS>0 PUBLISH
  with a zero packet identifier, a topic containing `+`/`#`, and an
  empty topic without a v5 topic alias — spec-malformed frames that
  previously polluted the QoS 2 dedup state or reached handlers.
- **Will topic validation.** `Connect` fails fast with a clear error on
  a Will topic (or v5 Will response topic) that violates topic-name
  rules, instead of emitting a malformed CONNECT that turns into a
  silent reconnect loop.
- **`TCPConfig.TLSConfig` on a non-TLS scheme warns.** A configured
  `TLSConfig` combined with `tcp://`/`mqtt://` is an invisible
  plaintext downgrade; the client now logs
  `mqtt.tcp.tls_config_ignored` (the scheme still selects the
  transport, unchanged).

## [1.1.0] - 2026-07-04

### Added

- **Circuit breaker (`Breaker`)** — a drop-in [Publisher] decorator for
  the degraded-broker case the reconnect loop cannot see: the TCP link
  is up but the broker stops acknowledging, so every QoS >= 1 publish
  blocks for the full `AckTimeout`. After `FailureThreshold`
  consecutive broker-side failures (ack timeouts, connection loss,
  broker rejects) the circuit opens and publishes fail fast with
  `ErrCircuitOpen`; after `RecoveryTimeout` a bounded number of probes
  (`HalfOpenMax`) tests recovery, and one success closes the circuit.
  Local conditions (caller cancellation, packet-size/ID limits) never
  trip it. `OnStateChange` exposes transitions for consumer metrics.

## [1.0.0] - 2026-07-04

Major rewrite: MQTT 5.0 support (now the default protocol), full QoS 2
in both directions, session resumption, flow control, and a bulletproof
pass over every race/robustness issue found in the v0.x implementation.
See [MIGRATION.md](./MIGRATION.md) for the upgrade guide.

### Added

- **MQTT 5.0 support, default protocol.** `protocol` now encodes and
  decodes both MQTT 3.1.1 and MQTT 5.0 for every packet type, selected
  per-connection via `TCPConfig.ProtocolVersion` (zero value = v5). The
  v5 property model (`protocol.Properties`, all 27 property IDs),
  reason codes, and a v3-return-code-to-v5-reason-code mapping are new.
- **QoS 2, both directions.** Full PUBREC/PUBREL/PUBCOMP handshake for
  outbound publishes and the exactly-once receiver state machine
  (method A) for inbound ones, backed by a new `session.go`
  (`SessionStore` interface + in-memory implementation, packet-id
  bitmap allocator).
- **Session resumption.** On a broker-resumed session (CONNACK Session
  Present = 1 with `CleanStart=false`/non-zero Session Expiry),
  unacknowledged outbound QoS 1/2 publishes and the inbound QoS 2 dedup
  set are replayed in original order before new traffic.
- **Flow control.** A counting-semaphore send quota bounds concurrent
  in-flight outbound QoS 1/2 publishes to the broker's negotiated
  Receive Maximum (v5) or the new `TCPConfig.MaxInflight` (v3.1.1);
  `acquire` is context-cancellable and fails fast on connection loss.
- **Inbound topic aliases.** A v5 broker publishing with a topic alias
  is resolved against a per-connection table (`TCPConfig.TopicAliasMaximum`
  advertises the accepted range); a violation closes the connection
  with reason `0x94` (outbound aliasing remains out of scope).
- **`TCPClient.ConnectResult()`** exposes the negotiated CONNACK state:
  session present, assigned client id, server keep-alive override,
  Receive Maximum, Maximum QoS, Retain Available, Maximum Packet Size,
  Topic Alias Maximum, user properties.
- **Event-driven `Lifecycle` reconnect.** `Lifecycle` now recognizes an
  optional `ConnectionNotifier` capability on its `Connector` and
  reconnects immediately (backoff reset to `InitialBackoff`) on a
  detected drop, instead of only noticing on the next backoff timer
  tick.
- **`e2e/` package**: scenario tests against real mosquitto and EMQX
  brokers over Docker (`make e2e-up`/`test-e2e`/`e2e-down`), covering
  both protocol versions, TLS, password auth, retained replay, LWT,
  session resumption over a simulated broker restart, and v5-specific
  behavior (user properties, message expiry, topic aliases, Receive
  Maximum back-pressure).
- **Native fuzzing** (`protocol/fuzz_test.go`): `FuzzReadFrame`,
  `FuzzDecodeProperties`, `FuzzPublishRoundTrip`,
  `FuzzPropertiesRoundTrip`, `FuzzTopicMatch`, wired to `make
  fuzz`/`make fuzz-smoke`.
- New Make targets: `test-cover`, `cover-check` (per-package coverage
  gate), `fuzz`, `fuzz-smoke`, `e2e-certs`, `e2e-up`, `e2e-down`,
  `test-e2e`.

### Changed (BREAKING)

- **`Subscribe` now returns `(SubscribeResult, error)` and blocks until
  the SUBACK** (bounded by `ctx` and `AckTimeout`), instead of
  returning as soon as the frame was written. A broker rejection
  (reason code >= `0x80`) is now a `*ReasonError` instead of a
  fire-and-log warning.
- **`MessageHandler` is now `func(msg *Message)`** (was
  `func(topic string, payload []byte, retained bool)`).
  `mqtt.LegacyHandler(fn)` adapts an old-style handler mechanically.
  `Message` adds the MQTT 5.0 PUBLISH properties (`ContentType`,
  `ResponseTopic`, `CorrelationData`, `MessageExpirySeconds`,
  `PayloadFormatUTF8`, `SubscriptionIdentifiers`, `UserProperties`),
  zero-valued on a v3.1.1 link.
  Dispatch now delivers to **every** matching subscription in
  registration order (previously the first match only, non-deterministic
  under Go's map iteration — see Fixed below).
- **`TCPConfig.CleanSession` renamed to `CleanStart`** (same wire bit).
- **`TCPConfig.WillTopic`/`WillPayload`/`WillRetain` replaced by
  `TCPConfig.Will *Will`**, which adds a configurable `QoS` (previously
  hardcoded to 0) and, on a v5 link, will properties (delay interval,
  message expiry, content type, response topic, correlation data,
  payload format, user properties).
- **`Publish`/`Subscribe` gain variadic functional options**
  (`PublishOption`/`SubscribeOption`) for MQTT 5.0 PUBLISH properties
  and subscription options; source-compatible for existing
  fixed-arity call sites.
- **Sentinel errors replace ad hoc error strings/timeouts**:
  `ErrNotConnected`, `ErrAlreadyConnected`, `ErrConnectionLost`,
  `ErrPacketTooLarge`, `ErrPacketIDExhausted`, and `*ReasonError` for
  broker-reported v5 failure reason codes. Match with
  `errors.Is`/`errors.As`.
- **Fail-fast instead of riding out `AckTimeout` on a dead link**:
  `Publish`/`Subscribe` return `ErrNotConnected` immediately when
  disconnected, and every in-flight call fails immediately with
  `ErrConnectionLost` the moment a drop is detected (previously it
  waited out the full ack timeout — see Fixed below).
- **Broker-advertised limits are enforced client-side**: a `Publish`
  above the negotiated Maximum QoS, or a retained `Publish` when
  Retain Available = 0, now fails locally with a wrapped
  `protocol.ErrProtocolViolation` instead of being sent and triggering
  a broker DISCONNECT that tears down the whole connection.
- `protocol` package: `PublishPacket`/`InboundPublish` merged into one
  `PublishPacket`; PUBACK/PUBREC/PUBREL/PUBCOMP unified under one
  `AckPacket` shape; `ReadFrame`'s remaining-length cap is now a
  parameter (wired to `TCPConfig.MaximumPacketSize`) instead of a
  hardcoded constant.

### Fixed

Ten robustness/spec issues found analyzing the v0.x implementation
ahead of this rewrite:

- **Data race and possible nil-pointer panic around the connection
  writer.** `Disconnect` and the read loop's inbound-PUBACK path read
  the shared `c.writer`/`c.reader` fields without holding the lock
  `handleConnectionLost` used to nil them out concurrently. Fixed by
  moving all per-connection state into an immutable-after-construction
  `link` struct that the read and keep-alive loops each hold their own
  pointer to, eliminating the shared nil-able field entirely.
- **Strings/binary fields over 65535 bytes were silently truncated**
  instead of rejected, corrupting the two-byte length prefix on the
  wire. Encoding now returns `ErrStringTooLong`.
- **Topic filter matching was wrong for the parent-level `#` case**
  (`a/#` did not match topic `a`, violating §4.7.1.2) and performed no
  filter validation (`#` only as the last, whole level; `+` as a whole
  level; wildcard filters must never match a `$`-prefixed topic).
  Rewritten in `protocol/topic.go` with `MatchTopic`,
  `ValidateTopicFilter`, `ValidateTopicName`.
- **Dispatch only delivered a message to the first matching
  subscription** when multiple filters overlapped, because it iterated
  a Go map (unordered). Subscriptions are now an ordered slice; dispatch
  delivers to every match in registration order.
- **Pending acknowledgements were not failed on connection loss**, so a
  `Publish`/`Subscribe` in flight when the socket dropped blocked for
  the full `AckTimeout` instead of failing immediately. Connection loss
  now fails every waiter immediately with `ErrConnectionLost`.

  > **Correction (2026-12-24).** Only a QoS 1 `Publish` waited: v0.x
  > `Subscribe` returned once the frame was written, as the first entry
  > under *Changed (BREAKING)* says. The same holds for the
  > *Fail-fast* entry there.
- **CONNECT allowed a password without a username**, which MQTT 3.1.1
  §3.1.2.9 forbids (MQTT 5.0 permits it). Validation is now
  version-dependent.
- **Reconnect idempotency was detected by matching an error string**
  (`"already connected"`) instead of a typed error. `Connect` now
  returns a wrapped `ErrAlreadyConnected` sentinel matched with
  `errors.Is`.
- **`Lifecycle` never consumed the client's connection-loss signal**,
  relying purely on timer polling to notice a drop (potentially a full
  `MaxBackoff` late). It now reacts immediately via the optional
  `ConnectionNotifier` capability.
- **A partially-encoded frame could reach the wire.** The old
  `writeFrame` encoded directly into the shared `bufio.Writer`; an
  encode error partway through left a truncated fixed header queued for
  the next write. Frames are now fully encoded into a scratch buffer
  first, then written and flushed in one pass.
- **Packet-identifier allocation did not check for collisions** with
  identifiers still in flight (only relevant once QoS 2 and Receive
  Maximum tracking existed). Replaced with a 65536-bit bitmap allocator
  that skips in-use identifiers.

Two additional issues surfaced after the initial rewrite:

- **Subscription handler registered after the SUBACK round-trip.** A
  broker commonly delivers the retained-message replay for a new
  subscription in the same flush as the SUBACK; registering the handler
  only after `Subscribe`'s ack wait returned lost that race against the
  read loop and silently dropped the first message(s) — caught by the
  e2e retained-replay tests against mosquitto. The handler is now
  registered before the SUBSCRIBE is sent, and rolled back if the
  SUBSCRIBE fails.
- **A pipelined ack read after teardown could corrupt the next
  connection's state.** `readLoop` could still process a buffered
  PUBACK/PUBCOMP from a just-torn-down socket against the *new* link's
  packet-id allocator and send quota after a fast reconnect, risking a
  double-freed identifier or an over-credited quota. The read loop now
  checks the stop signal before dispatching a decoded frame.

Further fixes, each with regression tests:

- Broker-advertised Maximum QoS / Retain Available were not enforced on
  outbound `Publish` (now checked locally, see Changed above).
- A CONNACK advertising Receive Maximum = 0 or Maximum Packet Size = 0
  (both a §3.2.2.3 Protocol Error) was accepted, seeding a send quota
  that would starve every QoS>0 publish, or a packet-size limit
  silently treated as unlimited. Both are now refused with a
  best-effort DISCONNECT `0x82`.
- The send-quota permit for an in-flight QoS>0 publish was released too
  early (on ctx-cancel/ack-timeout/connection-loss) instead of staying
  held until the terminal acknowledgement, risking an over-commit past
  Receive Maximum; session replay likewise bypassed the quota. Both now
  account correctly across a reconnect.
- Inbound MQTT strings were not validated as well-formed UTF-8 /
  rejected for embedded `U+0000`, as the spec (§1.5.4) requires.
- A malformed inbound PUBLISH was logged and read past instead of
  closing the connection (§4.13.1), which could livelock on a broker's
  unbounded retransmits of an unacknowledgeable QoS 1/2 PUBLISH.
- A concurrent `Subscribe` for the same filter could have its
  successful registration clobbered by another `Subscribe`'s failure
  rollback; registrations now carry a monotonic token so a rollback
  only undoes its own, still-current registration.
- `DecodeSuback` silently accepted an unsupported protocol version
  instead of returning `ErrProtocolViolation` like its sibling decoders.
- The read-loop's per-ack/per-QoS2-PUBLISH store lookup was an
  O(n log n) snapshot-and-sort; the default store now offers an O(1)
  fast path.
- `WithResponseTopic` did not reject wildcard characters
  (`MQTT-3.3.2-14`); a wildcarded Response Topic is now rejected
  locally instead of provoking a broker DISCONNECT that tears down the
  whole connection.
- **Encoding a string containing embedded `U+0000` or ill-formed UTF-8
  (e.g. a PUBLISH topic) produced wire bytes this codec's own decoder
  — and any conformant broker — would then reject as a Malformed
  Packet**, an encode/decode asymmetry `FuzzPublishRoundTrip` caught at
  the v1.0 final gate. `appendString` now enforces the same §1.5.4
  well-formedness rules on encode that `readString` already enforced on
  decode, wrapping `ErrProtocolViolation`.

## [0.2.0] - 2026-07-03

Two changes carried back from the `openccu-loom` transport this module
was extracted from, where they still lived after the 0.1.0 carve-out.

### Changed (BREAKING)

- **`MessageHandler` now takes a third `retained bool` argument**
  (`func(topic string, payload []byte, retained bool)`). It carries the
  MQTT PUBLISH retain bit so a handler with side effects can drop the
  retained message the broker re-delivers on every (re)connect —
  without it, a stale `mosquitto_pub -r` command is re-applied to the
  real device each time the consumer restarts. Consumers that don't
  care can ignore the parameter (`func(_ string, _ []byte, _ bool)`).
  This is a source-breaking signature change for every `Subscribe` call
  site.

### Fixed

- **Subscription replay now preserves the QoS each filter was
  subscribed at.** The 0.1.0 reconnect path re-subscribed every filter
  at a hardcoded QoS 1; it now records and replays the caller's
  requested QoS, so a QoS 0 subscription is no longer silently upgraded
  on reconnect.
- **The PINGRESP watchdog no longer trips on a single delayed pong.**
  It now tolerates one unanswered PINGREQ and only declares the socket
  dead after two consecutive misses (≈ one full KeepAlive). A lone
  late/dropped PINGRESP — a GC pause, a scheduler stall on a
  CPU-throttled host, a momentary network blip — previously forced a
  spurious `mqtt.tcp.ping_timeout` + reconnect; a genuinely half-open
  socket is still detected, one ping interval later.

## [0.1.0] - 2026-07-02

Initial release. This module is the shared MQTT 3.1.1 transport layer,
extracted from the `go-*2mqtt` bridges (`go-mtec2mqtt`, `go-daikin2mqtt`,
`go-homeconnect2mqtt`, `go-zendure2mqtt`) where it previously lived four
times over as `internal/mqtt`. Consolidating it here means a fix lands
once and every bridge picks it up via `go get -u`, instead of drifting
across four copies.

### Added

- **`protocol` package** — MQTT 3.1.1 wire codec (CONNECT / CONNACK /
  PUBLISH / PUBACK / SUBSCRIBE / SUBACK / UNSUBSCRIBE / UNSUBACK /
  PINGREQ / PINGRESP / DISCONNECT), QoS 0 and 1. Includes a 1 MiB
  frame-size cap that rejects an oversized `remaining length` **before**
  allocating a body buffer, closing an OOM/DoS vector against a
  malicious or malfunctioning broker.
- **`mqtt` package** — `TCPClient` for `tcp://` and `tls://` brokers
  with subscription replay on reconnect, a PINGRESP watchdog that
  detects half-open sockets, a `ConnectionLost()` channel for
  event-driven reconnect, and SUBACK return-code handling that surfaces
  broker-rejected subscriptions.
- **`Lifecycle`** — a reconnect loop with exponential backoff and
  jitter that waits for the loop to exit before disconnecting (no
  teardown race).
- **`NewClientTLSConfig`** — always sets `ServerName` and keeps
  certificate verification on unless an explicit opt-in disables it.
- No third-party dependencies — standard library only. MIT licensed
  (openccu-loom provenance).
