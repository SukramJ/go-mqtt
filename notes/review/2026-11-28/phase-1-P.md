# Phase 1, unit P: the codec (`protocol/`)

- Unit: P, the codec. Reviewer: Opus. HEAD `7d8d646` (branch `review/p1`).
- Pinned specifications: `spec/mqtt-v5.0-os.txt`, `spec/mqtt-v3.1.1-os.txt`
  (the scratchpad copies named in the brief). Spec line numbers below refer
  to those text files.
- Files read whole (lines): `wire.go` 441, `properties.go` 743,
  `publish.go` 300, `subscribe.go` 319, `connect.go` 205, `control.go` 141,
  `topic.go` 226, `reason.go` 151, `version.go` 35, `errors.go` 75,
  `doc.go` 92. Tests read: `fuzz_test.go` 455, `limits_test.go` 212,
  `properties_test.go` 345 (tables and the spec-driven test),
  `review_round1_test.go` 78; the other test files (`wire_test.go` 493,
  `publish_test.go` 373, `subscribe_test.go` 327, `connect_test.go` 295,
  `control_test.go` 212, `topic_test.go` 131, `reason_test.go` 101,
  `truncation_test.go` 250, `review_round4_test.go` 1028) by test list and
  spec-citation grep. `testdata/fuzz` holds corpora for
  `FuzzPropertiesRoundTrip` and `FuzzPublishRoundTrip` only.
- Root call sites read for reach: `pump.go:43-80`, `:190-230`, `:455-480`;
  `adapter_tcp.go:444-470`, `:505-530`, `:1100-1125`; `publish.go:225-305`;
  `options.go:66-125`.
- Consumers read (git archive copies): `go-hamqtt/publisher/command.go:1435-1575`,
  `command_test.go:1540-1595`; grep over all eight for `sukramj.dev/go-mqtt/protocol`.
- Probe: `scratchpad/p1/P-probe/protocol/zz_probe_p_test.go` (copy of HEAD),
  run as `GOMAXPROCS=1 go test -p 1 -count=1 -run TestProbe ./protocol`
  and one 30 s fuzz run (`FuzzProbeDecodeErrorsWrapMalformed`,
  92 888 execs, `-parallel 1`). Results are quoted per finding as "measured".

## Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P1-wire-04 | low | open | Encoders write topic names, filters and a Response Topic that the codec's own decoder or the peer rejects |
| MQ-P1-wire-05 | low | open | SUBSCRIBE encoder lets No Local through on a shared subscription ([MQTT-3.8.3-4]) |
| MQ-P1-doc-01 | low | open | `doc.go` still says repeatable properties have no count limit (6–7 MB per frame); phase 0 added `MaxRepeatedProperties` |
| MQ-P1-cite-02 | low | open | Session Present + refusal cited as [MQTT-3.2.2-4] for 5.0; the 5.0 statement is [MQTT-3.2.2-6] |
| MQ-P1-test-09 | low | open | Spec-driven property test is generated from the table it checks; no UTF-8 edge or sentinel oracle guards |
| MQ-P1-cite-03 | note | open | Packet-identifier, UTF-8 and varint citations use the wrong statement or only the 5.0 numbering |
| MQ-P1-wire-06 | note | open | Reason codes checked per packet only on SUBACK/UNSUBACK; every other packet accepts any byte |
| MQ-P1-wire-07 | note | open | `ValidateFlags` and the dispatch are version-blind: type 15 and a server DISCONNECT on 3.1.1 |
| MQ-P1-err-08 | note | open | `ReadFrame` reports a frame cut after its first byte as `io.EOF`, not `io.ErrUnexpectedEOF` |
| MQ-P1-api-10 | note | open | `MatchTopic` fails open on an unvalidated filter (`a/#/b` matches `a/x`) |
| MQ-P1-api-11 | note | open | Unused exported surface (`V3ConnackError`); 3.1.1 return codes 6–255 collapse to 0x80 |
| MQ-P1-wire-12 | note | open | Empty-but-present string/binary properties decode as absent; empty user name cannot be sent |
| MQ-P1-wire-13 | note | open | 3.1.1 CONNECT with an empty ClientID and CleanSession 0 is encoded ([MQTT-3.1.3-7]) |

Counts: high 0, medium 0, low 5, note 8. Held: none.

## Findings

### MQ-P1-wire-04 — encoders accept what the decoder and the peer reject

- `protocol/publish.go:36-79` (`PublishPacket.Encode`: topic only through
  `appendString`), `protocol/subscribe.go:94-103`, `:251-255` (filters only
  through `appendString`), `protocol/properties.go:296-305` (Response Topic
  as a plain string), `protocol/connect.go:101-113` (Will Topic).
- Claim: the encoders check UTF-8, U+0000 and length, but not the topic
  rules. `PublishPacket.Encode` writes `a/+`, `#`, and an empty topic on
  3.1.1 or on 5.0 without a Topic Alias; `SubscribePacket.Encode` writes
  `a/#/b`; a Response Topic `r/#` is written.
- Reference: [MQTT-3.3.2-2] (5.0 l.3643, 3.1.1 l.2204), [MQTT-4.7.3-1]
  (5.0 l.6642, 3.1.1 l.3942), [MQTT-3.3.2-14] (5.0 l.3752); the codec's
  own contract "what encode accepts, decode accepts"
  (`properties.go:145-146`) and "encode never silently produces wire bytes
  this codec's own decoder … would then reject" (`wire.go:277-280`).
- Failure path: a direct caller of `protocol` (the mock broker, a fuzz
  harness, a future server side) encodes a PUBLISH with `a/+`; the peer
  closes with 0x81/0x82. Production reach today is nil: the root validates
  every one of these before encoding (`publish.go:32`, `:50`, `:237`,
  `:314`; `adapter_tcp.go:460-466`).
- Measured: `TestProbePublishEncodeAcceptsWhatDecodeRejects` — all four
  PUBLISH shapes encode, the package's own `DecodePublish` rejects each;
  `TestProbeSharedNoLocal` (filter `a/#/b` encodes); Response Topic `r/#`
  encodes.
- Proposed fix: call `ValidateTopicName` in `PublishPacket.Encode` (empty
  allowed only on 5.0 with `TopicAlias` set) and for `Will.Topic` and a
  non-empty `ResponseTopic`; `ValidateTopicFilter` per filter in both
  subscribe encoders. Error stays `ErrProtocolViolation`.
- Guard: a table test of the shapes above asserting `ErrProtocolViolation`
  from each encoder, plus a fuzz oracle "Encode succeeds ⇒ own decoder
  succeeds". `fuzz_client_test.go:401` encodes fuzzed topics and must keep
  skipping invalid ones.
- Break: no (rejects only inputs that a conforming peer refuses).
- Needs coordinator: yes (wire encoding).

### MQ-P1-wire-05 — No Local on a shared subscription is encoded

- `protocol/subscribe.go:30-48` (`subscribeOptionsByte`), `:72-106`.
- Claim: on 5.0 the encoder sets bit 2 for a `$share/…` filter.
- Reference: "It is a Protocol Error to set the No Local bit to 1 on a
  Shared Subscription [MQTT-3.8.3-4]" (5.0 l.4737). The doc comment at
  `subscribe.go:69-71` promises illegal options surface
  `ErrProtocolViolation`.
- Failure path: caller `Subscribe(ctx, "$share/g/x", q, h, WithNoLocal())`
  passes `ValidateTopicFilter` (`publish.go:237`) and is encoded with No
  Local (`publish.go:254`); a conforming broker answers with DISCONNECT
  0x82 and drops the whole connection — every other subscription and the
  in-flight QoS exchanges with it — instead of the caller getting an error
  for its own call. The handler is rolled back (`publish.go:298-300`), so
  no resubscribe loop is expected (inferred; the window between teardown
  and rollback against a `Lifecycle` reconnect is X3's).
- Measured: encode succeeds, bytes `…2473686172652f672f6104` (options 0x04).
  The broker reaction is inferred.
- Proposed fix: in `SubscribePacket.Encode`, on 5.0, reject
  `Options.NoLocal` when `splitShared(sub.Filter)` reports a shared filter.
- Guard: `TestEncodeSubscribeSharedNoLocalRejected` (red today).
- Break: no. Needs coordinator: yes (wire encoding).

### MQ-P1-doc-01 — `doc.go` describes the pre-phase-0 property bound

- `protocol/doc.go:63-75`.
- Claim: the package doc says repeatable properties are "bounded only by
  the frame-size cap, not by a count limit" and a 1 MiB frame decodes to
  "6-7 MB of live heap (~210k user properties …)". Since phase 0
  (MQ-P0-bound-21) the decoder keeps at most `MaxRepeatedProperties` (1024)
  per kind and counts the rest in `Properties.Dropped`
  (`properties.go:61-79`, `:592-596`, `:694-703`), guarded by
  `TestRepeatedPropertiesAllocationBounded`.
- Failure path: a reader sizing `MaximumPacketSize` from the package doc
  is told the wrong bound and is not told that values are dropped.
- Measured (reading). Fix: rewrite the paragraph to the cap and
  `Dropped()`. Guard: none (doc); phase 3 docs re-reads. `CLAUDE.md:79`
  also lists five fuzz targets and misses `FuzzMatchTopicWalk`
  (`limits_test.go:152`) — for phase 3 docs.
- Break: no. Needs coordinator: no.

### MQ-P1-cite-02 — the 5.0 Session Present statement is mis-numbered

- `protocol/connect.go:145`, `:166`; `review_round4_test.go:841`;
  `fuzz_test.go:52`; `truncation_test.go:114`.
- Claim: "a server refusing the connection MUST set Session Present to 0" is
  cited as [MQTT-3.2.2-4] for 5.0. In 5.0 that is [MQTT-3.2.2-6]
  (l.3072-3074); 5.0 [MQTT-3.2.2-4] is the client's duty to close on an
  unexpected Session Present 1 (l.3063-3065). The 3.1.1 number
  ([MQTT-3.2.2-4], l.2018, §3.2.2.2) is right.
- Behaviour is correct (`connect.go:171-173`). Fix: cite "[MQTT-3.2.2-6]
  (5.0) / [MQTT-3.2.2-4] (3.1.1)". Guard: phase 3 cite script.
- Break: no. Needs coordinator: no.

### MQ-P1-test-09 — guards that do not check what they claim, and missing ones

- `protocol/properties_test.go:102-150`; `fuzz_test.go:187-222`,
  `:255-321`; `limits_test.go:106-130`; `review_round1_test.go:20-40`.
- Claims:
  1. `TestPropertiesRoundTripFromSpec` is "generated directly from
     propertySpec" — it iterates the table under test, so a wrong bit in
     `propertySpec` passes. I checked the table against Table 2-4
     (5.0 l.1631ff.) by hand: it holds today; nothing keeps it so.
  2. No test feeds a surrogate (`ED A0 80`), an overlong form (`C0 AF`,
     `C0 80`), a code point above U+10FFFF or a BOM ([MQTT-1.5.4-1], -3;
     3.1.1 [MQTT-1.5.3-1]). Measured with `TestProbeUTF8Edges`: the first
     four are rejected as malformed, the BOM is kept (`efbbbf61`) — correct,
     but unguarded (it rests on `utf8.ValidString`).
  3. `FuzzReadFrame` has no oracle beyond "no panic"; the contract that
     every decode failure wraps `ErrMalformedPacket` (`errors.go:11-20`) is
     not asserted. Measured: a 30 s fuzz with that oracle over every decoder
     and both versions found no violation.
  4. `FuzzPublishRoundTrip` builds the packet from a struct with only a
     Topic Alias property; no target round-trips a PUBLISH decoded from
     arbitrary bytes (decode → encode → decode).
  5. `matchTopicBySplit` (`limits_test.go:106`) copies `MatchTopic`'s `$`
     rule and `$share` strip, so the walk-vs-split differential cannot catch
     a fault in those two; `FuzzTopicMatch` covers them by property only.
- Fix: a literal copy of Table 2-4 as a test table (id → packet names)
  compared with `propertySpec`; a UTF-8 edge table on `DecodePublish` and a
  property; the `errors.Is(err, ErrMalformedPacket)` oracle in
  `FuzzReadFrame`; a PUBLISH decode-encode-decode fuzz target.
- Guard: the tests themselves; each shown red by flipping one
  `propertySpec` bit / removing the `utf8.ValidString` call.
- Break: no. Needs coordinator: no.

### MQ-P1-cite-03 — citations with the wrong statement or one numbering

- `protocol/publish.go:84`, `publish_test.go:209` cite [MQTT-2.2.1-2] for
  "QoS > 0 needs a non-zero identifier"; 2.2.1-2 is "QoS 0 MUST NOT carry
  one" (5.0 l.1568). The server's obligation is [MQTT-2.2.1-4] (l.1574);
  3.1.1 [MQTT-2.3.1-1] (l.1154).
- `publish.go:203`, `:249`, `subscribe.go:162`, `:274` cite
  [MQTT-2.2.1-3] (the client's send rule, l.1571) for decoding the
  server's acknowledgements; fits `EncodeAck` only.
- `wire.go:277`, `:381-382` cite [MQTT-1.5.4-1/2] for both dialects; the
  3.1.1 statements are [MQTT-1.5.3-1/2] (l.702, l.705).
- `wire.go:233-239`, `:357-360` apply [MQTT-1.5.5-1] (minimal varint, 5.0
  only) on 3.1.1 too; 3.1.1 §2.2.3 (l.1046-1064) only implies minimality
  by its table. Stricter than 3.1.1 requires; acceptable, but say so.
- Measured (reading). Fix: correct the comments. Guard: phase 3 cite.
- Break: no. Needs coordinator: no.

### MQ-P1-wire-06 — reason-code checks are per packet only for SUBACK/UNSUBACK

- `protocol/subscribe.go:119-157` (closed sets, match 5.0 Table 2-6 and
  3.1.1 §3.9.3); `connect.go:190-191`, `publish.go:280-284`,
  `control.go:85`, `:128` (any byte accepted).
- Claim: CONNACK, PUBACK/PUBREC/PUBREL/PUBCOMP, DISCONNECT and AUTH accept
  every reason byte. Measured (`TestProbeConnackUndefinedReasonAccepted`,
  `TestProbeAckUndefinedReasonAccepted`): CONNACK 0x01, 0x04, 0x10, 0x18,
  0x7F decode with `IsError() == false`, so `adapter_tcp.go:515` treats
  them as an accepted connection; PUBACK 0x01, PUBREL 0x10, PUBCOMP 0x87,
  DISCONNECT 0x01 decode.
- Reference: senders MUST use the per-packet table ([MQTT-3.2.2-8],
  [MQTT-3.4.2-1], [MQTT-3.6.2-1], [MQTT-3.7.2-1], [MQTT-3.14.2-1],
  [MQTT-3.15.2-1]); there is no receiver rule, and §2.4 (l.1820-1822)
  makes every code below 0x80 a success, which is what `IsError` uses. A
  hostile broker gains nothing it could not get by sending 0x00.
- The inconsistency: SUBACK/UNSUBACK refuse an undefined code as Malformed
  (0x81) while §1.2's definitions make a parsable but disallowed value a
  Protocol Error (0x82).
- Fix (owner choice): either per-packet tables for all, classified
  `ErrProtocolViolation`, or document the §2.4 reading and keep SUBACK as
  is. Guard: a table test per packet. Break: no. Needs coordinator: yes
  (wire decoding).

### MQ-P1-wire-07 — version-blind fixed-header validation

- `protocol/wire.go:116-144`; root `pump.go:206-218`.
- Claim: on 3.1.1, type 15 is "Reserved / Forbidden" (3.1.1 l.929-931) and
  DISCONNECT is client-to-server only (l.925-927). `ValidateFlags` passes
  type 15 with flags 0 (measured, `TestProbeV311Type15`), and a server
  DISCONNECT decodes on 3.1.1 (`control.go:67-71`).
- Outcome is equivalent today: the root closes on both (`protocolError`,
  `handleServerDisconnect`), only the log key (`mqtt.tcp.unexpected_auth`)
  is misleading on 3.1.1.
- Fix: `ValidateFlags` takes a `Version`, or the root checks type 15 on
  3.1.1 as malformed. Break: yes if the signature changes (only root
  callers: `pump.go:74`, `fuzz_test.go:192`); additive alternative
  `ValidateFlagsFor(v)`. Needs coordinator: yes.

### MQ-P1-err-08 — truncation mid-frame looks like a clean close

- `protocol/wire.go:155-186`, `:214-220`.
- Claim: the doc says a short reader surfaces `io.EOF / io.ErrUnexpectedEOF`.
  A stream cut after the header byte, mid-varint, or before the first body
  byte returns `io.EOF` (measured, `TestProbeReadFrameTruncation`), because
  each `io.ReadFull` started at zero bytes. Only a body cut after ≥1 byte
  gives `io.ErrUnexpectedEOF`.
- Reach: the root does not compare with `io.EOF` (grep of `pump.go`,
  `adapter_tcp.go`), so the effect is diagnostic only.
- Fix: after the first byte, map `io.EOF` to `io.ErrUnexpectedEOF`.
  Guard: three-case table test. Break: no (error value only).
  Needs coordinator: yes (wire).

### MQ-P1-api-10 — `MatchTopic` fails open on an invalid filter

- `protocol/topic.go:83-94`, `:105-125`.
- Claim: `MatchTopic("a/#/b", "a/x")` is true (measured); `matchLevels`
  returns at the first `#` level. The doc tells callers to validate first
  (`topic.go:83-85`), and the root does (`publish.go:237`), so no live
  path. go-hamqtt's `MatchFilter` deliberately fails closed for the same
  input (`go-hamqtt/publisher/command.go:1549-1558`), so the two exported
  matchers disagree on invalid filters (excluded from its differential by
  construction, `command_test.go:1553-1556`).
- Fix: in `matchLevels`, return `!filterMore` at `#` (no allocation).
  Guard: one case in `TestMatchTopic`. Break: no (invalid input only).
  Needs coordinator: no (not wire).

### MQ-P1-api-11 — unused exported surface; 3.1.1 refusal codes lose their byte

- `protocol/reason.go:139-151` (`V3ConnackError`), `connect.go:177-186`.
- Claim: `V3ConnackError` is called nowhere outside its own tests (root,
  mock broker and the eight consumers grepped); the root builds its error
  from `DecodeConnack`'s mapped code, where 3.1.1 codes 6–255 become
  `UnspecifiedError` (0x80) and the broker's byte is lost from the
  `ReasonError`. `DecodeAuth` and `EncodePingResp` serve only the mock
  broker. The consumers use `MatchTopic`, `ValidateTopicName`,
  `ValidateTopicFilter` and `V50` only (tests, plus go-hamqtt's mirror).
- Fix: for the `/v2` ledger (phase 4) and phase 3 arch: drop or use
  `V3ConnackError`; keep the raw 3.1.1 code available (e.g. a field on
  `ConnackPacket`, additive). Break: yes only if removed (no call sites).
  Needs coordinator: yes (public API).

### MQ-P1-wire-12 — empty-but-present properties and an empty user name

- `protocol/properties.go:20-23`, `:296-315`; `connect.go:53-54`.
- Claim: a Content Type, Response Topic, Reason String … of length 0 on the
  wire decodes to "" and is dropped on re-encode; Correlation Data of
  length 0 decodes to `[]byte{}` and is dropped on re-encode (measured,
  `TestProbeEmptyStringPropertyLost`: re-encoded `300400017400`). An empty
  user name with the flag set (legal in both versions) cannot be encoded.
  Documented for properties (`properties.go:21-23`); a duplicate empty
  property is still rejected (measured).
- Fix: none required; document the user-name case on `ConnectPacket`.
  Break: no. Needs coordinator: no.

### MQ-P1-wire-13 — 3.1.1 empty ClientID with CleanSession 0

- `protocol/connect.go:49-127`; root `adapter_tcp.go:53-56`, `:1105-1110`.
- Claim: "If the Client supplies a zero-byte ClientId, the Client MUST
  also set CleanSession to 1 [MQTT-3.1.3-7]" (3.1.1 l.1814). Encode
  accepts it (measured, `TestProbeV311EmptyClientIDNoClean`); the root
  does not check; the broker answers 0x02 ([MQTT-3.1.3-8]), surfaced as
  "Client Identifier not valid".
- Fix: reject in `ConnectPacket.Encode` (V311, `ClientID == ""`,
  `!CleanStart`) or in `NewTCPClient`'s config check (G). Guard: encode
  test. Break: no. Needs coordinator: yes (wire).

## Read and found sound

- Variable byte integer: ≤ 4 bytes, fifth continuation rejected, non-minimal
  rejected on both readers by one helper (`wire.go:214-239`, `:361-377`);
  `appendVarint` minimal; `writePacket` refuses bodies > 268 435 455.
- `ReadFrame` cap: total size per §2.1.4, overflow-free comparison, no body
  allocation before the check; `FrameTooLargeError` positions the reader.
- UTF-8 strings: well-formedness via `utf8.ValidString` (surrogates,
  overlongs, > U+10FFFF rejected — measured), U+0000 rejected, BOM kept
  ([MQTT-1.5.4-3]); the same checks on encode and on skipped properties.
- Fixed-header flags per packet type (`wire.go:116-144`) for both versions:
  PUBREL/SUBSCRIBE/UNSUBSCRIBE 0b0010, QoS 3 and DUP at QoS 0 rejected,
  reserved type 0 rejected.
- `propertySpec` matches 5.0 Table 2-4 row by row (checked against l.1631ff.);
  repetition: only 0x26 anywhere and 0x0B on PUBLISH; 0x0B on SUBSCRIBE at
  most once on encode and decode; value ranges (`propertyValueViolation`)
  match §3.1.2.11, §3.2.2.3, §3.3.2.3; Subscription Identifier 0 rejected.
- Property identifier read as one byte: equivalent to the varint form,
  since every defined id is < 0x80 and any byte ≥ 0x80 is unknown anyway.
- Allocation before the cap: body ≤ cap; strings and payload copied once;
  repeatable properties capped at 1024 each; SUBACK/UNSUBACK codes one
  byte per entry. No path amplifies beyond ≈ 2× the frame plus the capped
  slices.
- No panics: 30 s fuzz over every decoder × both versions (probe) and the
  standing targets; nil `*Properties` encodes to 0x00.
- CONNECT: protocol name/level, flag bits (reserved bit 0 clear; Will
  QoS/Retain zero without a Will; Will QoS ≤ 2), 3.1.1 password-without-
  user-name refused ([MQTT-3.1.2-22], 3.1.1 l.1604), property and Will
  property placement.
- CONNACK: reserved ack-flag bits, Session Present with a non-zero code
  refused, exact length on 3.1.1, mandatory property length on 5.0.
- SUBACK/UNSUBACK closed sets match the spec tables; 3.1.1 UNSUBACK exact
  length; at least one code required.
- Subscription options: 3.1.1 writes QoS bits only; 5.0 Retain Handling 3
  refused; reserved bits 6–7 never set.
- 3.1.1 decoders with 5.0 bytes: trailing bytes after an ack, CONNACK,
  UNSUBACK or DISCONNECT are malformed; a 5.0 SUBACK's property-length 0x00
  would read as an extra "granted QoS 0" code (count checks are the root's).
- Topics: `ValidateTopicName`/`ValidateTopicFilter` (empty, length, UTF-8,
  U+0000, wildcard placement, `$share/{ShareName}/{filter}` structure);
  `MatchTopic` for `+` on empty levels, `a/#` matching `a`, `$`-topics
  against a wildcard-first effective filter, `$share` stripping, no
  allocation.
- Consumer use: go-hamqtt `ValidateFilter`/`MatchFilter` mirror the codec's
  rules and are held to them by `TestFilterRulesAgreeWithGoMQTT`; the
  other consumers use `MatchTopic`/`ValidateTopicName` as test oracles and
  `protocol.V50` in one test. Sound.

## Carried rows from phase 0

No phase-0 row is assigned to unit P (`phase-0-register.md`: err-10 goes to
S; peer-03 to S; err-07, err-08 to G). The phase-0 codec fixes in this
unit's files were re-read: MQ-P0-bound-21 (`MaxRepeatedProperties`,
`skipString` keeps the UTF-8/U+0000 checks past the cap — holds; doc not
updated, see MQ-P1-doc-01), MQ-P0-bound-22 (`MatchTopic` walk — holds,
agrees with the split oracle), MQ-P0-bound-20 (`FrameTooLargeError` — holds),
MQ-P0-err-09 (`V3ConnackError` wraps `ErrConnectionRefused` — holds, but
the function is unused, MQ-P1-api-11).
