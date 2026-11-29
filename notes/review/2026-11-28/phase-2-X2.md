# go-mqtt review, phase 2, unit X2: application-message data from publishers

- **Unit:** X2, IDs MQ-P2-<theme>-50..99. Reviewer: Opus, 2026-11-29, read-only on the
  worktree.
- **HEAD:** `416f9f0`.
- **Trust:** every publisher on a subscribed topic is untrusted, and so is the broker that
  forwards its data (decision 6).

## 1. Flows walked

| Flow | Files and lines it crosses |
| --- | --- |
| Frame in | `pump.go:40-83` `readLoop` → `protocol/wire.go:159` `ReadFrame` → `pump.go:74` `ValidateFlags` → `pump.go:192-241` `handleFrame` |
| Decode | `pump.go:247-259` `handlePublish` → `protocol/publish.go:107-172` `DecodePublish`, in this order: topic (`readString`, `wire.go:397-418`, then the wildcard check), packet id, `protocol/properties.go:446-487` `decodeProperties` / `:552-743` `decodeOne`, payload (`publish.go:177-182` `readRest`, a copy) |
| Alias | `pump.go:297-316` `resolveTopicAlias`; the per-link table is set by the broker, not by publishers |
| Dispatch | `pump.go:272-288` QoS switch; `:322-356` QoS 2 receiver; `:376-380` `dispatchOn`; `:707-772` `dispatch` (paths with and without Subscription Identifiers); `protocol/topic.go:86-127` `MatchTopic`; `:784-802` `callHandler` |
| Handler and ack | `pump.go:828-852` `toMessage`; ack after dispatch (`:284`, `:354`); the Message contract at `client.go:68-138` |
| Logs and errors | every `c.logger.*` call in `pump.go` and `adapter_tcp.go` that carries a value from the connection; every error string `protocol` builds while decoding a PUBLISH |

## 2. What was probed

- **Probe directory:**
  `/tmp/claude-1000/-home-markus-Dokumente-GitHub/a8e291ff-37d8-4fd2-8648-04e0e927c631/scratchpad/p2/X2-probe/src/`
  (`git archive HEAD` plus the probe files).
- **Probe files:**
  - `zz_probe_X2_test.go`: root package, mock broker raw injection.
  - `protocol/zz_probe_X2_test.go`: MatchTopic.
  - `zz_x2broker/zz_probe_x2_broker_test.go`: a matrix of what real brokers forward. A raw
    publisher sends to a raw subscriber, and the subscriber runs each frame it gets through
    `protocol.DecodePublish`.
  - `zz_x2loop/`: a real `TCPClient` plus `Lifecycle` against a real broker.
- **Real brokers:** the e2e images `eclipse-mosquitto:2` (Mosquitto 2.1.2) and
  `emqx/emqx:5.8` (EMQX 5.8.6), default configuration. They ran in throwaway containers on
  127.0.0.1 and were removed afterwards.
- **Fuzz:** `FuzzPublishDecodeRoundTrip` for 45 s with `-parallel 1`, about 544k execs.
  Green.

## 3. Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| held: MQ-P2-peer-50 | high | held | — |
| MQ-P2-data-50 | low | open | Every handler of a message gets the same `*Message`, so a field one handler rewrites is what the next handler sees |
| MQ-P2-data-51 | low | open | A message carrying a Subscription Identifier the client never assigned is acknowledged and dropped without any log line |
| MQ-P2-data-52 | note | open | `Message.PayloadFormatUTF8` is the publisher's claim, not a check; both brokers forward PFI 1 with ill-formed UTF-8 |
| MQ-P2-bound-50 | note | open | `mqtt.tcp.properties_dropped` is written once per message, not through the per-link `warnPeerNoise` limit |

Counts: high 1 (held), medium 0, low 2, note 2.

## 4. Findings

### MQ-P2-data-50 — handlers share one mutable `*Message` (low)

- **Where:** `pump.go:769-771` passes the one `msg` built at `:274/:276/:340` to every
  matching handler. `client.go:131-132` says the `*Message` "and its slices are owned by
  the caller for the duration of the call only". It does not say the value is shared
  between handlers, or that handlers must not write to it.
- **Claim:** handler A sets `m.Topic`, writes into `m.Payload[i]` or writes into
  `m.UserProperties[i]`. Handler B of the same message, called next in registration order,
  sees A's values. Neither handler can see that this happened.
- **Reference:** the contract at `client.go:110-138` and the CLAUDE.md "Dispatch" paragraph
  ("delivers to every matching subscription").
- **Failure path:** two overlapping filters with no Subscription Identifier both receive a
  copy (the fallback at `pump.go:735-743`). The first handler normalises in place, for
  example trimming a payload or rewriting a topic prefix. The second handler then acts on
  data the publisher never sent. No consumer under `consumers/` writes to Message fields at
  `origin/main`, checked by grep.
- **Measured:** `TestProbeX2HandlersDoNotShareMutations` is red. The second handler saw
  `"second:rewritten:Xn"` and user property `"rewritten"`, where the message as received
  was `"x2/a"`, `"on"` and `"orig"`.
- **Proposed fix (smallest, additive):** document on `MessageHandler` that the `*Message`
  is shared by every handler the message reaches and must be treated as read-only.
  Alternative: give each handler a shallow struct copy. That isolates `Topic` and the
  scalar fields for one allocation per extra handler, but the slices stay shared, so the
  doc line is needed either way.
- **Guard:** the probe, rewritten to assert the documented rule. If the copy is chosen, it
  asserts `Topic` isolation.
- **Break:** no.
- **Needs coordinator:** no. The doc is a public-API comment.

### MQ-P2-data-51 — a message for an unknown Subscription Identifier is dropped with no log line (low)

- **Where:** `pump.go:711-726` collects only the subscriptions named by the message's
  identifiers. When none of them is registered, `handlers` is empty. `stamped` stays 0,
  because it is counted only on the other path (`:735-738`), and `mismatched` stays 0. So
  neither warning at `:746-768` fires. The QoS 1 PUBACK follows at `:284`; for QoS 2 the
  PUBREC follows at `:354`.
- **Claim:** this drop is intended (the comment at `:703-706`), but it is the only one of
  the three drops in `dispatch` that leaves no trace. The client acknowledges a message
  that no handler saw, and the logs say nothing.
- **Reference:** [MQTT-3.3.4-6] (v5 txt line 3994): a client's PUBLISH must not carry an
  identifier.
- **Measured:**
  - `zz_x2broker` `TestX2BrokerSubIDFromPublisher` and the forwarding matrix. EMQX 5.8.6
    forwards an identifier the publisher put on its PUBLISH (`0B 05`) unchanged to a
    subscriber whose subscription carries none. On identified subscriptions it replaces
    the identifier with the right ones. Mosquitto 2.1.2 disconnects such a publisher with
    0x82.
  - `TestProbeX2UnknownSubscriptionIDDropIsLogged` is red: PUBACK sent, handler not
    called, log output only `mqtt.tcp.connected`.
- **Reach:** only the publisher's own message is suppressed, so this is low. What it
  costs is the operator's ability to see why a message vanished.
- **Proposed fix:** count the drop on the identifier path. When `len(handlers) == 0` and
  no listed identifier is registered, call `warnPeerNoise(l, "mqtt.tcp.unknown_subscription_id_dropped", slog.Int("identifiers", len(ids)))`,
  without the topic. `dispatch` has no `*link` today, so the call has to be threaded
  through `dispatchOn`.
- **Guard:** the probe.
- **Break:** no.
- **Needs coordinator:** no.

### MQ-P2-data-52 — `PayloadFormatUTF8` is a claim, not a validation (note)

- **Where:** `client.go:96-99` and `pump.go:848-850`.
- **Measured:** the forwarding matrix, case `pfi-1-payload-illformed`. Mosquitto 2.1.2 and
  EMQX 5.8.6 both forward PFI 1 with the payload `C3 28`, and the client hands it to the
  handler unchecked. That is allowed: §3.3.2.3.2 (v5 txt lines 3662-3680) says a receiver
  *MAY* validate.
- **Fix (docs, phase 3):** add to the field's doc that the payload is not validated and a
  handler must not assume well-formed UTF-8. Keep the client from validating, which would
  add a §5.4.9 teardown or rejection path for nothing.
- **Break:** no.

### MQ-P2-bound-50 — `properties_dropped` is logged once per message (note)

- **Where:** `pump.go:267-270` writes one warn for every PUBLISH that exceeds
  `MaxRepeatedProperties`. The other repeatable events from the connection go through
  `warnPeerNoise` (`:810-816`).
- **Measured:** `TestProbeX2PropertiesDroppedWarningIsRateLimited` is red: 50 lines for 50
  messages, where `warnPeerNoise` would allow at most 10.
- **Reach:** each such message is at least about 5 KB on the wire for one log line of about
  150 B. That is not an amplification, which is why this is a note. It is still the one
  repeatable event in the decoder that a publisher triggers and that does not use the
  per-link limit.
- **Fix:** `c.warnPeerNoise(l, "mqtt.tcp.properties_dropped", …)`.
- **Guard:** the probe.
- **Break:** no.

### held: MQ-P2-peer-50 (high)

Held. The full detail is in `held/phase-2-X2-held.md`.

## 5. Walked and found sound

- **Logs and errors carry no data a publisher chose.** Every `logger` call in `pump.go`
  logs fixed strings, counts, packet ids or reason codes. None logs a topic, payload,
  property value or panic value (`pump.go:754-767`, `:784-802`). Decode errors are fixed
  texts plus a property id in hex (`protocol/errors.go:74`, `properties.go:470-541`). A
  topic of valid UTF-8 with ESC, LF and U+2028 reaches the handler byte for byte and
  appears in no log message (`TestProbeX2ControlCharacterTopicReachesHandlerVerbatim`,
  green; EMQX 5.8.6 forwards such topics). Consumers log through slog's Text or JSON
  handlers, which escape; no consumer formats `msg.Topic` with `fmt` (grep over
  `consumers/`).
- **No buffer aliasing between messages.**
  - Topic and property strings are `string(...)` copies (`wire.go:406`).
  - The payload is a copy (`publish.go:177-182`).
  - Binary properties are copies (`wire.go:441-453`).
  - The repeatable slices are fresh for each packet.
  - Shown by `TestProbeX2RetainedSlicesNotOverwrittenByLaterMessages`, green: 20 kept
    messages are unchanged after the later ones. The doc's "must copy to retain" is
    stricter than the code needs, which is safe.
- **`$`-topics and `$share` in `MatchTopic`.**
  - `#` and `+` never match a `$` first level, before or after `$share` is stripped.
  - `$share/g/$SYS/#` matches `$SYS/a`.
  - A shared filter never matches the literal topic `$share/g/x`.
  - Empty levels behave as levels.
  - A wildcard misplaced in the filter fails closed.
  - Shown by `TestProbeX2MatchTopicDollarAndShare`, green (17 cases).
- **Size and count bounds a publisher reaches.**
  - The frame cap is `MaximumPacketSize` (default 1 MiB): v5 brokers do not send more, and
    v3.1.1 oversize is skipped and acknowledged (MQ-P0-bound-20 fix, `pump.go:131-188`).
  - Repeatable properties are capped at 1024 each (MQ-P0-bound-21), and memory stays
    bounded by the frame.
  - `containsID` and `MatchTopic` are linear and do not allocate.
  - The duplicate-property bitmap covers every id up to 0x2A in a `uint64`
    (`properties.go:462-481`).
- **Duplicate and dropped delivery under the publisher's control.** None found beyond
  MQ-P2-data-51. A publisher-supplied Subscription Identifier cannot steer a message to
  another handler: EMQX replaces it on identified subscriptions (measured), and
  `pump.go:721` still requires the filter to match the topic. QoS 2 duplicate suppression
  depends on packet ids the broker assigns, not on publisher data.
- **Strictness the brokers enforce at ingress.** Topic UTF-8, U+0000 and wildcards, and an
  unknown property id. Both brokers disconnect the publisher, so nothing reaches the client
  (matrix).
- **Decoder.** `FuzzPublishDecodeRoundTrip` ran 45 s with no failure.

## 6. Carried rows

| Row | Disposition |
| --- | --- |
| held: MQ-P0-peer-21 | confirmed, measured and generalised → held: MQ-P2-peer-50 (severity changed; detail in `held/`) |

## Appendix: held rows, published with the phase 2 pull request

From `held/phase-2-X2-held.md`; the fixes merge with this pull request (`phase-2-register.md`).


Not for commits, `CHANGELOG.md`, `MIGRATION.md`, docs or public notes until the
fix merges. The public report (`notes/review/2026-11-28/phase-2-X2.md`) names
this only as "held: MQ-P2-peer-50".

HEAD `416f9f0`, go-mqtt module at that commit, 2026-11-29. Reviewer X2 (Opus).
Probe directory:
`/tmp/claude-1000/-home-markus-Dokumente-GitHub/a8e291ff-37d8-4fd2-8648-04e0e927c631/scratchpad/p2/X2-probe/`
(`src/` = `git archive HEAD` plus the probe files below).

### MQ-P2-peer-50 — high, held (confirms and generalises MQ-P0-peer-21)

**Title.** One PUBLISH whose application-message properties carry ill-formed
UTF-8, U+0000 or a Payload Format Indicator above 1 ends the connection of
every go-mqtt MQTT 5.0 subscriber that receives it. EMQX 5.8.6 with its default
configuration forwards all of these. With a retained message (or QoS > 0 on a
resumed session) the client gets the message again on every reconnect, so it
keeps reconnecting for as long as the message is stored.

**Disposition of MQ-P0-peer-21:** confirmed → MQ-P2-peer-50, severity raised
from low to high. The phase-0 precondition was "a broker that does not validate
property strings, not measured against Mosquitto 2 or EMQX 5.8". That
precondition is now measured: EMQX 5.8.6 (the e2e image `emqx/emqx:5.8`,
digest `sha256:a1e3d10f…cd13`, default config) meets it. Mosquitto 2.1.2 (the
e2e image `eclipse-mosquitto:2`, digest `sha256:6f8d8a94…9797`) does not.

### Code path (HEAD 416f9f0)

- `pump.go:43` `ReadFrame` → `pump.go:195` `handlePublish` →
  `pump.go:248` `protocol.DecodePublish`. On any error `pump.go:256-258`
  logs `mqtt.tcp.malformed_publish` and calls `protocolError(l, 0x81)`.
  On v5 that sends DISCONNECT 0x81 and tears the link down
  (`pump.go:610-616`). No PUBACK or PUBREC is sent.
- The checks a publisher controls, which the broker forwards unchanged when it
  does not validate them itself:
  - `protocol/wire.go:397-418` `cursor.readString`: ill-formed UTF-8 at `:407`
    (Go's `utf8.ValidString` rejects surrogates and overlong forms) and U+0000
    at `:410`. It is used for Content Type (`protocol/properties.go:566-571`),
    Response Topic (`:572-577`) and User Property key and value (`:704-711`).
  - `protocol/wire.go:420-439` `cursor.skipString`: the same checks on User
    Properties beyond `MaxRepeatedProperties` (`properties.go:694-702`).
  - `protocol/properties.go:211-213` `propertyValueViolation`: Payload Format
    Indicator > 1, reached through `readPropByte` at `properties.go:554-559`.
  - Topic name: `protocol/publish.go:128-134` (UTF-8, U+0000, `+`/`#`).
    Both brokers reject these at ingress (measured below), so the topic is not
    reachable through them.
  - Structural checks: duplicate non-repeatable property
    (`properties.go:475-481`), unknown property (`:468-471`), property not
    allowed in PUBLISH (`:472-474`), Subscription Identifier 0 (`:589-591`).
    Both brokers re-encode the properties: EMQX keeps the last of a duplicate
    pair and drops a CONNECT-only property; Mosquitto disconnects the
    publisher. None of these reaches the subscriber through either broker.

### Measured

1. **What each broker forwards.** Probe
   `src/zz_x2broker/zz_probe_x2_broker_test.go`,
   `TestX2BrokerForwarding`. It needs two broker containers on
   127.0.0.1:31883/31884; the probe started and then removed them. Command:
   `X2_BROKERS=mosquitto=127.0.0.1:31883,emqx=127.0.0.1:31884 GOMAXPROCS=1 go test -p 1 -count=1 -v -run TestX2BrokerForwarding ./zz_x2broker/`.
   A raw v5 publisher sends one QoS 1 PUBLISH per case. A raw subscriber on
   `x2/#`, once on v5 and once on v3.1.1, runs every frame it receives through
   `protocol.DecodePublish`.

   | Case (publisher's PUBLISH) | Mosquitto 2.1.2 | EMQX 5.8.6 → v5 subscriber | EMQX → v3.1.1 subscriber |
   | --- | --- | --- | --- |
   | User Property value `C3 28` | publisher closed | **forwarded, client decode fails → 0x81** | forwarded without properties, decodes |
   | User Property key `FF` | publisher closed | **forwarded → 0x81** | decodes |
   | User Property value surrogate `ED A0 80` | publisher closed | **forwarded → 0x81** | decodes |
   | User Property value with U+0000 | publisher closed | **forwarded → 0x81** | decodes |
   | User Property value overlong `C0 80` | publisher closed | **forwarded → 0x81** | decodes |
   | Content Type `C3 28` | publisher closed | **forwarded → 0x81** | decodes |
   | Payload Format Indicator 2 | publisher DISCONNECT 0x82 | **forwarded → 0x81** | decodes |
   | Response Topic `C3 28` / `r/#` | 0x82 | publisher DISCONNECT 0x82 | — |
   | Content Type twice | 0x82 | forwarded with one ("b"), decodes | decodes |
   | Property 0x11 in PUBLISH | 0x82 | forwarded without it, decodes | decodes |
   | Unknown property 0x7F | 0x81 | 0x81 | — |
   | Topic `C3 28` / U+0000 / `+` | 0x81 | publisher DISCONNECT 0x90 | — |
   | Topic or User Property with C0/C1 control characters, U+FFFF | publisher closed (topic) / closed (prop) | forwarded, decodes, delivered verbatim | decodes |
   | PFI 1 with ill-formed payload | forwarded, decodes | forwarded, decodes | decodes |

   EMQX acknowledged every forwarded case to the publisher with PUBACK 0x00.

2. **The reconnect loop, end to end.** Probe
   `src/zz_x2loop/zz_probe_x2_loop_test.go`,
   `TestProbeX2RetainedIllFormedPropertyKeepsSubscriberConnected`.
   Command: `X2_LOOP_BROKER=127.0.0.1:31884 …` against EMQX 5.8.6. A
   retained QoS 1 PUBLISH whose User Property value is `C3 28` sits on
   `x2loop/<t>/poison`. A real `TCPClient` (v5, CleanStart) runs under
   `NewLifecycle(DefaultLifecycle(), c)` and subscribes `x2loop/<t>/#` once
   (later reconnects re-subscribe it). Over 20 s: **connects=5,
   `mqtt.tcp.malformed_publish`=5, delivered=0**, plus
   `mqtt.reconnect_flap streak=4 delay=8s`, then `streak=5 delay=16s`.
   **Red.** In the steady state the client is connected for a moment once every
   `MaxBackoff` (30 s by default) and offline the rest of the time. In that
   time every subscription on the link is gone, and Publish returns
   `ErrNotConnected`. The probe clears the retained message afterwards.
3. **The client reaction in isolation.** Probe `src/zz_probe_X2_test.go`,
   `TestProbeX2PublisherPropertyStringsDoNotEndLink`, which uses the mock
   broker's raw injection. The run is
   `GOMAXPROCS=1 go test -p 1 -count=1 -run TestProbeX2PublisherPropertyStringsDoNotEndLink .`.
   All 8 subtests are red. Each has no PUBACK, `ConnectionLost` fires, and the
   log shows `mqtt.tcp.malformed_publish`. The subtests are: User Property
   value ill-formed, key ill-formed, surrogate, U+0000, overlong; Content Type
   ill-formed; Response Topic ill-formed (not reachable via EMQX, which checks
   it, but included because the fix covers it); PFI 2.

### Inferred

- **Reach.** Any client allowed to publish on any topic that a go-mqtt v5
  subscriber's filter matches, through an EMQX 5.x broker in its default
  configuration. Example topics are a Home Assistant command topic or
  `homeassistant/status`. Every consumer under `consumers/` defaults to
  MQTT 5.0 (`openccu-loom/internal/north/mqtt/client.go:42-43`,
  `cmd/openccu-loom/daemon_north.go:508-511`; the other seven leave
  `ProtocolVersion` zero = v5).
- **Variants.**
  - QoS 0 without retain: the attacker repeats the publish to keep the client
    down. The flap damping limits the reconnect rate, but it does not shorten
    the outage.
  - QoS 1 or 2 with `CleanStart=false` and a session expiry: the client
    reconnects asking to resume the session (since MQ-P1-sess-50), so the
    broker resends the queued message on every reconnect. Not measured.
- **Config.** EMQX's `mqtt.strict_mode` (default false) is the switch that
  would validate UTF-8 at ingress. This is not measured here; it is an
  operator setting outside this client.
- **v3.1.1 is not reachable this way.** EMQX drops the v5 properties for a
  v3.1.1 subscriber, and both brokers validate topics.

### Specification

- MQTT 5.0 §1.5.4 [MQTT-1.5.4-1] (spec txt line 1043) and [MQTT-1.5.4-2]
  (line 1047) put the requirement on the sender. A receiver that gets
  ill-formed UTF-8 or U+0000 has a Malformed Packet and handles it per §4.13.
  §1.5.7 [MQTT-1.5.7-1] (line 1244) says the same for a User Property pair.
- §4.13.1 (lines 7185-7192): "When a **Client** detects a Malformed Packet or
  Protocol Error … it **SHOULD** close the Network Connection". Only the
  Server's close is a MUST ([MQTT-4.13.1-1], line 7206). §4.13.1 also says how
  strictly to check is a compromise that includes "the consequences of
  continuing to process a packet that is incorrect" (lines 7155-7168).
  **Correction to the phase-0 held text:** the close is not "mandated by
  [MQTT-1.5.4-1]". For a client it is a SHOULD, so a tolerant client departs
  from a SHOULD, not from a MUST.
- §5.4.9.2 (line 7462ff.) describes exactly this loop. In §5.4.9.3, remedy 2
  (line 7503ff.) is "a client library that tolerates … can either process or
  discard messages … so long as it continues the protocol". §5.4.9.2 also
  lists "Reject the Application Message by sending a Reason Code ≥ 0x80 in a
  PUBACK (QoS 1) or PUBREC (QoS 2)". Strictly, §5.4.9 covers *disallowed*
  code points. It applies to ill-formed strings only by analogy (the phase-0
  wording), and the line-7446 sentence extends it to the payload format.
- §3.3.2.3.2 (line 3662ff.): PFI is 0 or 1. [MQTT-3.3.2-4] (line 3676)
  requires the Server to forward the PFI **unaltered**, so EMQX forwarding 2
  is conforming forwarding of a non-conforming publisher's value. The
  receiver MAY answer 0x99 (line 3677).
- MQTT 3.1.1 §1.5.3 [MQTT-1.5.3-1]/[-2] (3.1.1 txt lines 702, 705): there a
  receiver **MUST** close. No reason codes exist on v3.1.1.

### Proposed fix (smallest; coordinator)

Phase-1 lesson: the decoder stays lenient where strictness lets a publisher
end subscribers' connections. Here strictness is kept as the decision, but its
consequence is moved from the connection to the message.

1. **Protocol, additive.** In `DecodePublish` (v5 only), separate *content*
   failures from *framing* failures. Content failures are fields whose length
   prefix is intact but whose bytes break a content rule:
   - Content Type, Response Topic, User Property key/value: ill-formed UTF-8
     or U+0000;
   - PFI > 1.

   For a content failure the decoder keeps reading, which is possible because
   every length prefix is intact. It returns a new error type that still
   `errors.Is(err, ErrMalformedPacket)`, so existing callers see no change:

   ```go
   // PublishContentError reports a PUBLISH whose framing is intact but
   // whose application-message property content breaks §1.5.4/§3.3.2.3.2.
   type PublishContentError struct {
       QoS      byte
       PacketID uint16
       Reason   ReasonCode // 0x99 for PFI, 0x80 otherwise
       Field    string     // "user property", "content type", ...
   }
   func (e *PublishContentError) Error() string { … }   // no peer bytes
   func (e *PublishContentError) Unwrap() error { return ErrMalformedPacket }
   ```

   The topic and every structural rule stay as they are: a truncated field,
   an unknown, misplaced or duplicate property, alias 0, QoS 3, packet
   identifier 0 and a wildcard in the topic are all still fatal. Both brokers
   reject these at ingress, or the broker itself produces them (that is X1's
   area). Optional, owner's choice: give an ill-formed topic the same
   treatment with 0x90. It is not reachable through Mosquitto 2.1.2 or
   EMQX 5.8.6.
2. **`pump.go` `handlePublish`.** On `errors.As(err, &ce)` on a v5 link:
   - no dispatch;
   - QoS 1: send PUBACK with `ce.Reason`;
   - QoS 2: send PUBREC with `ce.Reason`, with no dedup record and no
     `inboundQoS2` entry, because a PUBREC ≥ 0x80 ends the exchange (§4.3.3);
   - QoS 0: drop;
   - in all cases log `warnPeerNoise(l, "mqtt.tcp.publish_rejected",
     slog.String("field", ce.Field), slog.Int("reason", …))`, with no topic
     and no value;
   - continue reading.

   The negative acknowledgement is honest: the client does not claim a
   delivery it did not make. It also ends the broker's redelivery, so a
   retained or queued message costs one warn line per connect instead of a
   reconnect.
3. **v3.1.1 unchanged:** the close is a MUST there and is not reachable via
   the measured brokers.
4. **Docs, after merge:** a security-section line "a message whose properties
   are malformed is refused with a negative acknowledgement and logged, not a
   disconnect". `CHANGELOG.md` gets a behaviour line under commit-safe wording.

**Trade-off.**

- *For:* §4.13.1 SHOULD, §5.4.9.3 remedy 2, §5.4.9.2 option "reject with ≥
  0x80". One publisher can no longer take down every subscriber's link.
- *Against:* a deviation from a SHOULD. A client that keeps reading after a
  content error trusts the framing of a packet that was produced wrongly.
  The risk is low, because every length prefix was bounds-checked, which is
  the same reason `MaxRepeatedProperties` drops rather than closes. A broker
  that sends garbage in general is still caught by the structural checks.
- *Alternative:* deliver the message with the field replaced (U+FFFD or
  dropped). It is rejected here because it hands a handler data that differs
  from what was sent without telling it, and a handler cannot tell.
- *Alternative:* document "requires a validating broker". It is rejected
  because EMQX's default configuration does not validate and the consumers do
  not choose their broker.

**Guard.**

- `TestProbeX2PublisherPropertyStringsDoNotEndLink`, lifted into
  `mockbroker_raw_test.go`. It must also assert the reason code of the PUBACK
  (`b.Acks()[i].ReasonCode`, 0x80 or 0x99), and that a QoS 2 variant gets a
  PUBREC ≥ 0x80 and no dedup record.
- A protocol test that `DecodePublish` returns `*PublishContentError` with the
  packet identifier for each content case, and the plain error for each
  structural case.
- An e2e test, EMQX only, built from `zz_x2loop`. It asserts one connect in
  10 s with a retained message whose User Property is ill-formed, and it
  clears the retained message in `t.Cleanup`.

**Break:** no. The change is additive in `protocol` (new type), and
`DecodePublish` still returns an error that `errors.Is` `ErrMalformedPacket`.
It changes wire behaviour (PUBACK ≥ 0x80 instead of DISCONNECT 0x81).
**Needs coordinator:** yes (wire behaviour, public `protocol` API).

### Wording for the public side until merge

"held: MQ-P2-peer-50 (high)". Probe test names describe the behaviour
("…PropertyStringsDoNotEndLink", "…KeepsSubscriberConnected"), not the
attack. The published threat model keeps listing "held: MQ-P0-peer-21",
now superseded by MQ-P2-peer-50.
