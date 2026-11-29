# Phase 3 verification — go-mqtt

Published with the phase 3 pull request (kept in `held/` until then). Verifier: one Opus agent,
2026-11-29, read-only on the worktree except this file. HEAD `f109b2d` (branch `review/p3`),
go1.27.4, pinned spec copies under `…/scratchpad/spec/` (cited "v5 l.N", "v3 l.N"). Inputs:
`notes/review/2026-11-28/phase-3-A.md` (IDs 01–49), `phase-3-D.md` (50–99), `phase-3-C.md`
(100–149). No unit wrote a held file; this verification adds none (section 6).

Probes: `/tmp/claude-1000/-home-markus-Dokumente-GitHub/be776e20-824b-4c7e-96d5-115783da77b6/scratchpad/p3/V-probe/`
(a `git archive f109b2d` copy) holding the units' probe files unchanged
(`zz_probe_A_test.go`, `zz_probe_A3_test.go`, `zz_probe_C_test.go`, `zz_probe_D_test.go`).
**State of that copy:** `mock_broker_test.go` carries A's proposed mock fix
(`p3/A-03-mock-fix.diff`); the pristine files are `p3/A-mock.orig` and `p3/V-pump.orig`
(`pump.go` restored after every mutation, `diff` clean). Every run
`GOMAXPROCS=1 go test -p 1 -count=N -run '<regexp>' ./<pkg>`; no repo-wide run.
Results are labelled **measured** (a probe or mutation at HEAD) or **inferred** (reading).

| Probe / mutation | Result (measured) |
| --- | --- |
| `TestProbeA_MockSendsPubrelAfterFailedPubrec` | red at HEAD ("mock sent PUBREL after PUBREC 0x80 …; client answered PUBCOMP 0x92"); green with the mock fix |
| Mutation: `refuseMessage` saves a `StoredInboundID` before the QoS 2 PUBREC 0x80 | original mock: `TestPublishContentRefusedAtQoS2EndsTheExchange` green `-count=20`; fixed mock: red 5/5 (`review_round7_content_test.go:149: refused QoS 2 message left a dedup record`); mutation removed, fixed mock: green `-count=10` with `TestRefused*` |
| Fixed mock against the QoS 2 / ack / refusal / mock-self tests (57 tests: every root test whose body names PUBREC/PUBREL/PUBCOMP, an inbound QoS 2 inject, `Refus*`, `*Content*`, `TestMockBroker*`) | all green; only `TestProbeA_PubcompNotFoundAfterSuccessfulPubrec` red (expected, sess-15) |
| e2e package with the five `test-e2e` variables on `127.0.0.1:9` | `ok sukramj.dev/go-mqtt/e2e`, 32 subtests SKIP, 2 parents PASS (`TestConnect`, `TestPubSubQoSRoundTrip`) |
| Mutation: `handlePubrec` sends PUBREL after a PUBREC ≥ 0x80 | no existing test red (`-run 'TestPublishRejectedPubrec|Pubrec|Pubrel|QoS2'`, `-count=3`); only the two A probes fail, as without it |
| `TestProbeCUnknownTopicAliasDisconnects0x82`, `TestProbeCTopicAliasZeroDisconnects0x94` | red: 0x94 for an unknown alias, 0x81 for alias 0 |
| `TestProbeA_PubcompNotFoundAfterSuccessfulPubrec` | red: `Publish = mqtt: PUBLISH rejected: Packet Identifier not found (0x92)` |
| `TestProbeA_UntrustedCertErrorType`, `TestProbeA_HandlerPanicLogRate` | green, as reported (reset-by-peer matches neither verification error type) |
| `TestProbeDSubscriptionIDOnV311IsRefused`, `TestProbeDV5AgainstV311OnlyBroker` | green, as reported (refused with `ErrProtocolViolation`; `malformed packet: truncated byte`, no `*ReasonError`) |

## 1. Mediums

### MQ-P3-test-01 — **confirmed medium**

Re-read: `mock_broker_test.go:302-314` (PUBREL on every client PUBREC), `pump.go:328-344`
(`refuseMessage`), `pump.go:457-465` (PUBREL deletes the dedup record),
`review_round7_content_test.go:137-158`. Spec: §4.3.3 (v5 l.6400-6402) "MUST send a PUBREL
packet when it receives a PUBREC … with a Reason Code value less than 0x80" [MQTT-4.3.3-4],
and l.6410-6412 "The Packet Identifier becomes available for reuse once the sender has received
the PUBCOMP packet or a PUBREC with a Reason Code of 0x80 or greater"; the receiver side
[MQTT-4.3.3-9] (l.6421-6424). A broker never sends that PUBREL; the mock's does the guard's
work. Measured as A reports (table above): the guard is blind with the HEAD mock and bites with
the fixed one. Medium stands: a guard for a peer-50 condition that does not guard, and the
defect it would hide is a silent QoS 2 loss.

**Mock fix check.** The fix resolves the `InjectPublish` PUBCOMP waiter on a failed PUBREC
and sends nothing. No test depends on the old PUBREL: the 57 tests above stay green, no
non-probe test greps `pubrel_unknown_id` after a refused QoS 2, and the only reader of
`PacketIdentifierNotFound` (`review_round4_test.go`) drives an unknown PUBREL itself.
Inferred caveat for the implementer: after the fix `InjectPublish(…, 2, …)` returns `nil`
for a refused message as for a completed one; a future test that needs the difference reads
`b.Acks()` (the PUBREC's code), which it already records before resolving.

### MQ-P3-test-02 — **confirmed, regraded medium → low**

Measured as reported (32 skips, `ok`). Regraded because CI reaches the vacuous pass only in an
abnormal state: `ci.yml:147-150` runs `make e2e-up`, which blocks until both brokers log
readiness and fails the job otherwise; the dial probe then meets the docker proxy, which
accepts while the container lives. What remains is a broker that exits after its readiness
line, or a port edited in `e2e-up` and not in `test-e2e` (`Makefile:211-218`). Real, cheap to
close, but not a guard that fails to guard in normal operation. A's fix
(`MQTT_E2E_REQUIRE=1` set only by `test-e2e`, `t.Fatalf` instead of `t.Skipf` in
`brokerURL`/`certsDir`) is right and touches no workflow.

## 2. Rows that need the coordinator or change wire behaviour or public API

| Row | Verdict | Notes |
| --- | --- | --- |
| MQ-P3-peer-104 (low) | **confirmed low** | v5 §3.3.4 l.4001-4022: rule 1 "A Topic Alias value of 0 or greater than the Maximum Topic Alias is a Protocol Error, the receiver uses DISCONNECT with Reason Code of 0x94"; rule 3a, no mapping and a zero-length Topic Name → "DISCONNECT with Reason Code of 0x82". HEAD: `pump.go:268-272` sends 0x94 for both `resolveTopicAlias` failures (`pump.go:357-367`), and alias 0 never reaches it: `protocol/properties.go:216-219` (`propertyValueViolation` 0x23) makes it `ErrMalformedPacket`, so `pump.go:255-265` sends 0x81. Probes red. **3.1.1:** the pinned 3.1.1 text has no Topic Alias (grep "topic alias": no match); `resolveTopicAlias` returns at once without properties, so no 3.1.1 path. Reach: alias 0 from any non-conformant v5 broker (0x81 instead of 0x94); the unknown-alias case only with `TopicAliasMaximum > 0`, set by no consumer. Teardown happens either way; only the reason byte differs. The fix changes a contract pinned by `TestInboundUnknownTopicAliasDisconnects0x94` and `CLAUDE.md:168-171` → owner question Q1 |
| MQ-P3-sess-15 (note) | **confirmed, regraded note → low** | §3.7.2.1 Table 3-7 (v5 l.4546-4566): 0x92 "The Packet Identifier is not known. This is not an error during recovery, but at other times indicates a mismatch between the Session State on the Client and Server". Ownership passed at the success PUBREC ([MQTT-4.3.3-8], l.6418-6420). HEAD reports `*ReasonError{Packet: "PUBLISH"}` (`pump.go:498-499`, `publish.go:235-238`); the `ReasonError` doc (`errors.go:75-78`) and the `Publish` doc promise it only for PUBACK/PUBREC ≥ 0x80, so the code breaks its own documented contract. Recovery itself is fine (inferred): after a reconnect the replayed PUBREL has no waiter (`completeOutbound`, `ack_replayed` debug), so the "not an error during recovery" case reports nothing wrong. Regraded low: a false rejection invites a caller retry and so a second delivery of an exactly-once message. Proposed: success plus a warn log (`mqtt.tcp.pubcomp_not_found`) — this aligns code with the documented contract, so it is a coordinator call, not an owner question; `CHANGELOG.md` line (Publish outcome changes). Guard needs the mock knob of test-05(e) |
| MQ-P3-api-16 (note) | **confirmed note** (read; consumer sites as cited) | additive public API (`PublishFits` or `PublishPacket.Size`, typed `ErrPacketTooLarge`). Not urgent: the consumers' 64-byte guess works. → owner question Q4 (when) |
| MQ-P3-api-17 (low) | **confirmed low** | `protocol/subscribe.go:30-47` writes No Local/RAP/RH on V50 only, silently; `publish.go:303-319` refuses only `WithSubscriptionID`. No accessor for the version: `TCPClient` exports `Publish, Subscribe, Unsubscribe, String, LogValue, ConnectionLost, IsConnected, LastConnectedAt, ConnectResult, Connect, Disconnect`; `ConnectResult` has no version field. Consumer evidence holds (`consumers/go-hamqtt/publisher/gomqtt/gomqtt.go`: `TransportV311`/`SplitV311` exist because the client gives no signal; `SubscribeNoLocal` passes `WithNoLocal()`). The refusal is a break for any 3.1.1 deployment wired through go-hamqtt's v5 adapter → owner question Q3 |
| MQ-P3-api-18 (note) | **confirmed note** (read) | renames only where additive; nothing for this wave; phase-4 API pass |
| MQ-P3-peer-19 (note) | **confirmed note** | §3.2.2.3.2 (v5 l.3207-3215): the server "uses this property to inform the Client that it is using a value other than that sent by the Client"; no client MUST. `adapter_tcp.go` reads `SessionExpiryInterval` only for the CONNECT (`:1625-1627`); `cleanStart()` (`:457-461`) uses the configured value. Session Present 0 still resets correctly. Additive `ConnectResult` field → Q4 |
| MQ-P3-test-14 (note) | **confirmed note; coordinator: no** | `e2e/harness_test.go:219-235` builds its own `tls.Config`; 8 consumer production call sites use `NewClientTLSConfigWithCA` (grep: openccu-loom ×2 plus its re-export, go-unifi2mqtt, go-zendure2mqtt, go-daikin2mqtt, go-homeconnect2mqtt, go-keba2mqtt, go-mtec2mqtt). The change is to an e2e test file only and leaves `tls_config.go` untouched: implementer, with a coordinator read since it is the TLS path |
| MQ-P3-doc-51 (low) | **confirmed low; wording needs two corrections** | see below → owner question Q2 |

**doc-51 in detail.** Every fix the proposed Security list names is fixed at HEAD and public:
`phase-0-register.md:22-24` (all phase-0 held rows published except peer-21),
`phase-1-register.md:26-28` (bound-105 published), `phase-2-register.md:24-28` ("No row is held
after this pull request"; peer-50, bound-01 published with their reproductions). So the section
discloses nothing the merged notes do not already disclose. It does, by its nature, describe
attack paths that are **open in the released v1.8.0** (every item: peer-50, P0-bound-20, P1-bound-105,
P0-bound-21, P0-data-23, P2-bound-01, P0-leak-18 and the Reason String row), and under decision 22 those stay
open for consumers until the single end-of-review tag. Publishing it on `main` before the tag
therefore advertises them in a second, more visible place without a release to upgrade to; the
CHANGELOG becomes the release body only at the tag (`release-on-tag.yml`, the "Extract
release notes" step). It also reverses the phase-0 wording rule ("behaviour only: no trigger,
ratio, rate or hostile", `phase-0-register.md:80`, MQ-P0-held-60), which was made while rows
were held. Corrections to D's text before it is used:

1. peer-50 bullet: the refused content is wider than "not well-formed UTF-8": also U+0000, a
   wildcard in the topic and a Payload Format Indicator above 1 (`phase-2-register.md` row
   peer-50, decision 37). Suggested: "… by publishing a message whose topic or string property
   breaks the encoding rules (ill-formed UTF-8, U+0000, a wildcard in the topic, a Payload
   Format Indicator above 1) …".
2. D's line references drift (e.g. the handler-panic line is `CHANGELOG.md:203-207`, not
   `:198-202`; the content-refusal line starts at `:66`); the fix wave places the section by
   heading, not by line.

The same precision applies to D's README "Security" text (doc-50): "is refused (PUBACK/PUBREC
0x80)" holds for QoS 1/2 only; a QoS 0 message is dropped with the log line and no ack
(`pump.go:333-343`). Suggested: "is dropped and logged; at QoS 1/2 it is answered with
PUBACK/PUBREC 0x80".

Is anything **still exploitable at HEAD** that the wording would advertise? No. Phase 3 found
no unfixed broker- or publisher-reachable path beyond the lows above (peer-104: reason byte
only; sess-15: needs a broker in session mismatch, which can drop the message anyway).

## 3. Sample of lows and notes

25 of 55 lows/notes re-checked (45 %; A 8 of 17, C 7 of 12, D 10 of 26), plus every row in
section 2. All reproduce unless noted.

| Unit | Rows | How | Result |
| --- | --- | --- | --- |
| A | test-03 | mutation (table) | confirmed low: no test catches a PUBREL after a failed PUBREC |
| A | test-08 | read `review_round7_premerge_test.go:97-100` | confirmed: `Sleep(100ms)` then `n != 1`, a positive after a window |
| A | test-10, test-11 | probes re-run | confirmed (note, low) |
| A | test-14, sess-15, api-17, peer-19 | section 2 | confirmed; sess-15 → low; test-14 coordinator → no |
| C | peer-104 | probes + spec | confirmed low |
| C | cite-100 | v5 l.3062-3074, v3 l.1996-2018 | confirmed: 5.0 refusal rule is [MQTT-3.2.2-6]; 3.1.1 [MQTT-3.2.2-4] is the refusal rule, [MQTT-3.2.2-1] the clean-session rule |
| C | cite-101 | v5 l.1567-1574 | confirmed for `publish.go:98` ([MQTT-2.2.1-2] is the QoS 0 rule; the server-PUBLISH rule is [MQTT-2.2.1-4]); other lines not re-read |
| C | cite-102 | `pump.go:229-232`, v5 l.3000-3003, v3 l.1911-1912 | confirmed: "MUST NOT send more than one CONNACK" is [MQTT-3.2.0-2]; 3.1.1 has no such statement |
| C | cite-103 | `adapter_tcp.go:1776-1777`, v5 TOC l.346-349 | confirmed: §3.2.2.3.14 is Server Keep Alive, §3.2.2.3.15 Response Information |
| C | cite-105 | `pump.go:443-446` | confirmed: PUBCOMP codes are §3.7.2.1 |
| C | cite-106 | `options.go:129-133`, `README.md:164-167`, v5 l.3966-3972 | confirmed: one copy is the MUST, further copies MAY |
| D | doc-52, doc-56 | `protocol/doc.go:63-75`, `protocol/errors.go:10-20` | confirmed (pre-phase-0 bound text; Version case missing) |
| D | doc-55 | `errors.go:75-81` | confirmed: `mqtt.NotAuthorized` does not exist in the root package (grep) |
| D | doc-57, doc-69 | probes re-run | confirmed low |
| D | doc-70 | `lifecycle.go:174-176` vs `:238-245` | confirmed: Start returns the first attempt's error |
| D | doc-50, doc-51 | section 2 | confirmed low, with the corrections above |
| D | sup-50 | `dependabot-auto-merge.yml:19-27` | confirmed: no `timeout-minutes` on the write-token job |
| D | sup-52 | `Makefile:58` `-timeout=60s`, `ci.yml:88` `-timeout=120s` | confirmed |

No row refuted. Not sampled and carried as reported: A test-04, -05, -06, -07, -09, -12, -13,
api-16 (read only), api-18 (read only); C cite-107…111; D doc-53, -54, -58…68 (except as
above), -71, -72, sup-51.

## 4. Deduplication

| Pair | Outcome | Survivor |
| --- | --- | --- |
| A api-17 vs D doc-57 (3.1.1 subscribe options) | same lines `options.go:91-93` (the `SubscribeOption` type doc); doc-57 also owns `options.go:146-150` (`WithSubscriptionID`); api-17 owns the behaviour question and the accessor | **doc-57** for both doc lines (its text already says "Options other than WithSubscriptionID have no effect on 3.1.1"); **api-17** keeps only the `ProtocolVersion()` accessor and the `WithNoLocal` refusal (Q3) |
| C cite-106 vs D doc-60 (README "Subscription identifiers") | different lines of one section: cite-106 `README.md:164-167` + `options.go:129-133` + `dispatch_test.go:248`; doc-60 `README.md:209-212` | **both**, one docs commit; cite-106's wording governs the "why it exists" sentence in both files |
| C cite-109 vs D doc-58 / doc-59 (`client.go` godoc) | different fields (`Message.Retain` `:77-80`; `MessageHandler` `:136-137`; `PayloadFormatUTF8` `:96-99`) | **all three**, one commit; doc-58 is coordinator wording |
| C cite-108 vs D doc-62 (replay order) | related claim, different lines (`adapter_tcp.go:698-701` spec claim vs `session.go:81-84` + `README.md:28` order of `Save`) | **both** |
| C cite-100 vs D doc-51 (Unreleased `CHANGELOG.md`) | cite-100 corrects the citation in the Changed line `:132`; doc-51 adds a section | **both** |
| A test-12 (second bullet, `CLAUDE.md` fuzz target list) vs D doc-68 (`CLAUDE.md:79`, `:288-291`) | same lines | **doc-68**; test-12 keeps its bullets 1 and 3 |
| A test-08 row 3 vs A test-09 (`lifecycle_test.go:126`) | same site; test-09's table already points to test-08 | **test-08** for that site |
| A test-05 row e vs A sess-15 | the mock knob is sess-15's guard | **both**; implement the knob with sess-15 |
| A test-05 row d vs A peer-19 | mock cannot send the CONNACK property; client ignores it | **both**; the mock part is the guard for peer-19 if it is ever implemented |
| D doc-50 README text vs D doc-67 (`MaximumPacketSize` doc) | same facts, two places | **both**, worded identically |

## 5. Severity calibration

After verification: **high 0, medium 1** (MQ-P3-test-01), **low 23, note 33** (57 rows: A 1/7/11,
C 0/5/7, D 0/11/15). Regraded: test-02 medium → low (section 1), sess-15 note → low
(section 2). The three units graded consistently otherwise: wrong spec citations with correct
behaviour are notes unless a MUST/SHOULD is misstated in a contract line (low: cite-100, -102,
-103, -106); doc rows that would mislead a caller into wrong code are low (doc-55, -57, -69,
-70); peer-104 is low and not note because it is a wire deviation from a stated rule, though
with no consequence beyond the reason byte.

## 6. Held

None. No row found in phase 3 is exploitable by a broker, a publisher or an outside
contributor and unfixed: test-01/02/03 are guard gaps over fixed code; peer-104 changes a
reason byte on a teardown that happens anyway; sess-15 needs a broker whose session state
already disagrees. The doc-51 question (section 2) concerns paths open only in the released
v1.8.0 and already public in the merged notes.

## 7. Fix-wave grouping

C = coordinator (public API, wire encoding, `tls_config.go`, credentials, flow-control/session
contracts, `CHANGELOG.md` security wording, workflows with a write token or secrets);
I = the one implementer (tests, mock broker, docs, internal code).

| Group | Rows | Who | Red probe → regression test |
| --- | --- | --- | --- |
| A guards and mock | **test-01** (mock fix `p3/A-03-mock-fix.diff`), test-03, test-04 (`newLink` constructor; drops `pump.go:416-421` and `adapter_tcp.go:1226-1227` nil branches — internal), test-05 a/c/d/e, test-07, test-08, test-09, test-10, test-11, test-12 (bullets 1, 3), test-13, test-02 (`MQTT_E2E_REQUIRE`; no workflow change), test-06 (`-fuzzminimizetime` in `fuzz-run`) | I | `TestProbeA_MockSendsPubrelAfterFailedPubrec` inverted → `test_mock_broker_test.go`; bite proof for `TestPublishContentRefusedAtQoS2EndsTheExchange` = the `StoredInboundID` mutation (red with the fixed mock); test-03: `TestPublishRejectedPubrecYieldsReasonError` + `findAck(…, Pubrel, id)` absent, bite = the PUBREL mutation; test-04: `if false && c.inboundQuotaExceeded(l)` must fail with the guard's message, not a nil-map panic; `FuzzProbeAPublishContentErrorContract` → `protocol/fuzz_test.go`; `TestProbeA_HandlerPanicLogRate` → `review_round5_test.go`; test-11: `errors.As(err, new(*tls.CertificateVerificationError))`; test-02: brokers down under `make test-e2e` → red |
| A' e2e TLS | test-14 | I, C reads | e2e TLS scenarios through `mqtt.NewClientTLSConfigWithCA`; the wrong-ServerName case through it too |
| B wire behaviour | **peer-104** (if Q1 = fix), **sess-15**, doc-69 optional code fix (v5 client, 3.1.1-format CONNACK 0x01 → `*ReasonError` 0x84) | C | `TestProbeCUnknownTopicAliasDisconnects0x82`, `TestProbeCTopicAliasZeroDisconnects0x94` → `inbound_qos1_test.go`, `TestInboundUnknownTopicAliasDisconnects0x94` renamed and flipped to 0x82; `TestProbeA_PubcompNotFoundAfterSuccessfulPubrec` → `ack_edges_test.go` with a mock `PubcompReason` knob (test-05 e); `TestProbeDV5AgainstV311OnlyBroker` inverted for the doc-69 code fix |
| C contract and security docs | doc-50 (+ `SECURITY.md`), doc-51 (Q2, with the two corrections), doc-54, doc-57, doc-58, doc-60, doc-61, doc-62, doc-67 (`MaximumPacketSize`), doc-71 (`tls_config.go:27` only), api-17 doc part (folded into doc-57) | C | doc-57: `TestProbeDSubscriptionIDOnV311IsRefused` → regression asserting `ErrProtocolViolation`; doc-55's example as an `Example` test (group D) |
| D godoc, CLAUDE.md, MIGRATION, citations | doc-52, -53, -55, -56, -59, -63, -64, -65, -66, -67 (rest), -68, -69 (text), -70, -71 (rest), -72; cite-100, -101, -102, -103, -105, -106, -107, -108, -109, -110, -111 | I | doc-55: `ExampleReasonError` (compile-checked); cite rows: the phase-3 cite script with C's per-version table of IDs that differ between the texts |
| E supply | sup-50 (auto-merge job `timeout-minutes`: write-token workflow), sup-51, sup-52 | C for sup-50; I for sup-51, sup-52 | sup-50: yamllint `key-duplicates` over `.github/` (lesson); sup-52: one timeout in `Makefile` and `ci.yml` |
| Later: phase 4 API pass | api-16, api-17 accessor and refusal, api-18, peer-19 (if Q4 = phase 4) | C | — |

**API breaks (→ phase-4 `/v2` ledger, decision 21; none fixed now):** MQ-P3-api-17 "`WithNoLocal`
(and the other 5.0-only subscribe options) refused on 3.1.1" — consumer site go-hamqtt
`publisher/gomqtt/gomqtt.go` (`SubscribeNoLocal`, `SubscribeAttributed`); MQ-P3-api-18 only if
`EncodeAck` or the sentinel texts are removed rather than aliased.

**Wire or behaviour changes needing a `CHANGELOG.md` line (C):** peer-104 (DISCONNECT 0x82 for an
unknown alias, 0x94 for alias 0); sess-15 (`Publish` succeeds after PUBREC Success + PUBCOMP
0x92, logged); doc-69 code fix if taken (error type for a 3.1.1-only broker). Test, doc and
supply rows need none.

## 8. Owner decisions needed

Q1 — **MQ-P3-peer-104: follow §3.3.4 for the topic-alias reason codes?**
- (a) **Recommended:** fix in v1 — 0x94 for alias 0 or above the maximum, 0x82 for an alias
  with no mapping; flip `TestInboundUnknownTopicAliasDisconnects0x94`, reword `CLAUDE.md:168-171`,
  one `CHANGELOG.md` line. Teardown unchanged; only the reason byte differs; no consumer
  branches on it.
- (b) Keep the pinned behaviour and document the deviation (comment + `CLAUDE.md`).

Q2 — **MQ-P3-doc-51/doc-50: a `### Security` section in `CHANGELOG.md` (and `SECURITY.md`) before the tag?**
- (a) **Recommended:** add both in the phase-3 fix wave with the corrected wording; every row
  is already public in the merged notes, the section only makes the upgrade's urgency legible,
  and it reaches consumers as the release body with the one end-of-review tag (decision 22).
  It supersedes the phase-0 "behaviour only" wording rule for the Unreleased section.
- (b) Write both now but commit them with the tag commit only, so `main` does not carry the
  list before a release exists.
- (c) No Security section; keep the behaviour-only lines (status quo).
- Sub-choice for `SECURITY.md`: supported versions "latest release only" (recommended,
  decisions 3/8) and whether to promise a response time (recommended: no promise).

Q3 — **MQ-P3-api-17: 5.0-only subscribe options on a 3.1.1 link**
- (a) **Recommended:** now, additive: `TCPClient.ProtocolVersion()` and the per-option 3.1.1
  behaviour in the godoc (doc-57's text); the refusal of `WithNoLocal` on 3.1.1 goes to the
  phase-4 `/v2` ledger.
- (b) Refuse `WithNoLocal` on 3.1.1 in v1 like `WithSubscriptionID` (behaviour break for a
  3.1.1 consumer wired through go-hamqtt's v5 adapter; fails at `Subscribe`, which is the
  point).
- (c) Docs only, no accessor.

Q4 — **Additive public API proposed in phase 3 (api-16 size API, api-17 accessor, peer-19
`ConnectResult` session-expiry field): when?**
- (a) **Recommended:** in phase 4's API pass together with api-18 and the `/v2` ledger, so the
  surface is decided once (api-17's accessor moves there too if Q3 = a is read as "now" only
  for the docs).
- (b) In the phase-3 fix wave (coordinator), each additive.

Coordinator calls (not for the owner): sess-15 direction (success + warn, which matches the
documented `ReasonError` contract; recommended over "keep the error, document `Packet:
"PUBCOMP"`"); doc-69's optional code fix; test-14 stays a test-only change.
