# Phase 3, unit A (arch and tests) — package cut, exported surface, mock broker, tests and guards

- **Unit:** A ("arch and tests"), finding IDs MQ-P3-*-01..49. Reviewer: Opus.
- **HEAD:** `f109b2d` (branch `review/p3`). Every `file:line` below is at this HEAD.
- **Probe dir:** `scratchpad/p3/A-probe/` (repo archive at HEAD). Probe tests:
  `A-probe/zz_probe_A_test.go` and `A-probe/zz_probe_A3_test.go` (root),
  `A-probe/protocol/zz_probe_A_test.go`, `A-probe/protocol/zz_probe_A2_test.go`; at HEAD
  `TestProbeA_MockSendsPubrelAfterFailedPubrec` and `TestProbeA_PubcompNotFoundAfterSuccessfulPubrec`
  fail as expected, the others pass. Mutations were applied one at a time and restored
  (`scratchpad/p3/A-bite.py`, the pristine `pump.go` and mock are `p3/A-pump.orig`,
  `p3/A-mock.orig`; the proposed mock fix of MQ-P3-test-01 is `p3/A-03-mock-fix.diff`).
  Every run `GOMAXPROCS=1 go test -p 1 -count=1 -run '<name>' ./<pkg>` unless stated.
- **What was read:**
  - Exported surface: `go doc -all .` (1 132 lines) and `go doc -all ./protocol` (761 lines),
    dumps `p3/A-doc-root.txt`, `p3/A-doc-protocol.txt`; every exported root identifier counted
    against the eight consumer archives (files importing `sukramj.dev/go-mqtt`, test and
    production apart); the five consumer files importing `protocol`; consumer workarounds
    (packet-size preflight in four bridges, go-hamqtt's `publisher/gomqtt`, openccu-loom's
    re-export layer).
  - Mock broker: `mock_broker_test.go` (all 1 378 lines), `mockbroker_raw_test.go:1-80`,
    `:252-265`, `test_mock_broker_test.go:244-270`; the r5 and fuzz fixtures that build a
    `link` by hand (`review_round5_test.go:80-100`, `fuzz_client_test.go:60-330`).
  - Tests: the list of every `review_round*` test (root 124, `protocol/` 31); bodies of the
    sampled ones; every `time.Sleep` in a root or `protocol` test (38 sites); all
    `t.Logf`-only outcomes; a scripted scan for tests without an assertion (none found).
  - Guards: `Makefile` (`fuzz-run`, `fuzz-smoke`, `cover-check`, `e2e-*`, `test-e2e`), the
    eleven fuzz targets and the committed corpus (`protocol/testdata/fuzz/`, four files),
    `e2e/harness_test.go`, `e2e/e2e_test.go:30-130`, `e2e/gencert/main.go` (all).
- **Measured:** 10 bite mutations on 9 guards (7 review-round guards, the watchdog threshold,
  the content-refusal guard), 3 more mutations for missing negatives or preconditions, coverage per package, two fuzz throughput runs of
  `FuzzTopicMatch`, a 30 s contract fuzz, the e2e suite against unreachable brokers, and a
  `GOMAXPROCS=1 -race -count=20` flake sample of 23 timing-heavy root tests
  (`p3/A-flake-run.txt`).

## Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P3-test-01 | medium | open | The mock sends PUBREL after the client's PUBREC 0x80; it erases the dedup record a regression would leave, so the peer-50 QoS 2 guard (and the whole root suite) stays green on the broken code (measured) |
| MQ-P3-test-02 | medium | open | e2e scenarios `t.Skip` on an unreachable broker even under `make test-e2e`: the required e2e check passes with 32 of 32 subtests skipped (measured) |
| MQ-P3-test-03 | low | open | No test asserts that an outbound PUBREC ≥ 0x80 ends the exchange without a PUBREL ([MQTT-4.3.3-4]); a mutation that sends one stays green |
| MQ-P3-test-04 | low | open | 13 test sites build `link` by hand, diverging from `Connect`'s construction; production carries two branches for them; one review guard bites only by a nil-map panic |
| MQ-P3-test-05 | note | open | Mock leniency inventory: no fixed-header flag check, CONNACK refusal keeps Session Present and the socket, a CONNACK property subset (Session Expiry, User Property, Reason String unscriptable), PUBCOMP always Success |
| MQ-P3-test-06 | note | open | `FuzzTopicMatch` "stall" is the fuzzer's input minimisation (default 60 s per new input): 2 511 execs in 45 s, 534 379 with `-fuzzminimizetime 1s` (carried implementer note) |
| MQ-P3-test-07 | note | open | No fuzz oracle checks the `PublishContentError` contract (packet non-nil, identifier and QoS as on the wire); probe target green over 511 036 execs (carried MQ-P2-test-166 fuzz part) |
| MQ-P3-test-08 | low | open | Timing class at HEAD: two positive-after-window assertions and a watchdog test with no precondition that pings happened (carried MQ-P2-test-114) |
| MQ-P3-test-09 | note | open | Fixed-window negatives (carried MQ-P0-test-04 rest): inventory of 17 sites; every one can be made event-driven without a production "frame processed" hook |
| MQ-P3-test-10 | note | open | The later-panic log rate has no test; probe test passes at HEAD and bites (carried MQ-P0-log-60) |
| MQ-P3-test-11 | low | open | `TestConnectTLSHandshakeFailsUntrustedCert` accepts any Connect error; its claim (a verification error) is only logged |
| MQ-P3-test-12 | note | open | Duplicates: `qos_test.go:293` is a weaker copy of `review_round4_test.go:864`; `TestBreakerConcurrentPublishNoRace` does not assert the transitions it says it drives |
| MQ-P3-test-13 | note | open | `gencert`: writes the three files non-atomically and its freshness check never ties key, leaf and CA together; untested, outside `cover-check` |
| MQ-P3-test-14 | note | open | The e2e TLS scenarios build their own `tls.Config`; `NewClientTLSConfigWithCA`, which eight consumer call sites use, never meets a real broker |
| MQ-P3-sess-15 | note | open | A PUBCOMP 0x92 after PUBREC Success makes `Publish` report the message rejected although the broker owns it (measured); the mock cannot send it |
| MQ-P3-api-16 | note | open | Four bridges re-derive a PUBLISH's wire size with a guessed 64-byte overhead to preflight against `ConnectResult.MaximumPacketSize`; no size API |
| MQ-P3-api-17 | low | open | On 3.1.1 `WithSubscriptionID` is refused but `WithNoLocal` (and every other 5.0 option) is dropped silently; go-hamqtt built a second adapter around it |
| MQ-P3-api-18 | note | open | Surface consistency: `AckPacket.EncodeAck` vs `Encode`, three error-string prefixes, `ReasonError.Packet` a string, `EncodePingResp` exported for the test double only |
| MQ-P3-peer-19 | note | open | The client ignores a CONNACK Session Expiry Interval (§3.2.2.3.2); the mock cannot send one, so nothing tests it |

No finding is held: none is exploitable by a broker or publisher against a consumer (the
two mediums are guards that do not guard).

Break ledger candidates (decision 21, phase 4): MQ-P3-api-17 (refusing `WithNoLocal` on 3.1.1
is a behaviour change), MQ-P3-api-18 (renames; additive aliases preferred). None other.

## Findings

### MQ-P3-test-01 — the mock's PUBREL after a failed PUBREC hides a lost-message regression (medium)

- **Where:** `mock_broker_test.go:302-314` (on every PUBREC from the client, the mock answers
  PUBREL, whatever the reason code); the guard it defeats:
  `review_round7_content_test.go:137-158` (`TestPublishContentRefusedAtQoS2EndsTheExchange`,
  "PUBREC 0x80, no dedup record"); the production line it guards: `pump.go:336-341`
  (`refuseMessage`, QoS 2 branch).
- **Claim:** a broker sends PUBREL only for a PUBREC below 0x80; after a PUBREC ≥ 0x80 the
  identifier is free again (§4.3.3, [MQTT-4.3.3-4]: "MUST send a PUBREL packet when it receives a
  PUBREC packet from the receiver with a Reason Code value less than 0x80"; same section: "The
  Packet Identifier becomes available for reuse once the sender has received the PUBCOMP packet
  or a PUBREC with a Reason Code of 0x80 or greater"). The mock sends PUBREL anyway, and the
  client's `handleInboundPubrel` (`pump.go:457-465`) deletes a `StoredInboundID` record on that
  PUBREL. So a regression in which a refused QoS 2 PUBLISH *does* leave a dedup record is
  cleaned up by the mock before the guard's `storeContains` check runs, and the guard's second
  half ("the well-formed reuse of the identifier is delivered") passes too.
- **Consequence of the masked defect:** against a real broker (no PUBREL) the record stays; the
  next message the broker sends under that identifier is taken for a retransmission
  (`pump.go:378-381`) and acknowledged without delivery — a QoS 2 message lost silently,
  [MQTT-4.3.3-9] violated.
- **Measured:**
  - `TestProbeA_MockSendsPubrelAfterFailedPubrec` (`A-probe/zz_probe_A_test.go`): red at HEAD,
    "mock sent PUBREL after PUBREC 0x80 (a broker must not); client answered PUBCOMP 0x92".
  - Mutation `_ = c.store.Save(StoredMessage{ID: pub.PacketID, Kind: StoredInboundID})` before
    `pump.go:341`: `TestPublishContentRefusedAtQoS2EndsTheExchange` green `-count=20`; the
    whole root package green (`ok sukramj.dev/go-mqtt 34.008s`).
  - With the mock fixed (`p3/A-03-mock-fix.diff`: on a PUBREC ≥ 0x80 resolve the waiter, send
    no PUBREL) the same mutation turns the guard red:
    `review_round7_content_test.go:149: refused QoS 2 message left a dedup record`; mutation
    removed → green (`-count=3`, with `TestRefused*`).
- **Proposed fix:** the diff above in `mock_broker_test.go` (4 lines). `InjectPublish` at QoS 2
  then returns when a failed PUBREC arrives (it resolves the PUBCOMP waiter), which is what a
  broker's exchange does.
- **Guard:** the existing `TestPublishContentRefusedAtQoS2EndsTheExchange` becomes the guard;
  bite proof is the mutation above. Lift `TestProbeA_MockSendsPubrelAfterFailedPubrec` inverted
  (into `test_mock_broker_test.go`) as the mock's own pin.
- **Break:** no. **Needs coordinator:** no (test files only).

### MQ-P3-test-02 — the required e2e check passes with every scenario skipped (medium)

- **Where:** `e2e/e2e_test.go:109-124` (`brokerURL`: unset variable, unparsable URL and a
  failed 2 s dial all `t.Skipf`), `e2e/harness_test.go:203-211` (`certsDir`: same);
  `Makefile:212-218` (`test-e2e` sets all five variables and runs `go test ./e2e/...`).
- **Claim:** `make test-e2e` is the run that is supposed to have brokers. There, a broker that
  is down, crashed after its readiness log line, or listens on another port than the Makefile
  says turns every scenario into a skip, and `go test` reports `ok`. The skip is right for a
  developer's plain `go test ./...`; it is wrong under the target that exists to run them.
- **Measured:** the five variables set as `test-e2e` sets them, all pointing at a closed port
  (`tcp://127.0.0.1:9`): `go test -count=1 -v ./e2e/` → 32 `--- SKIP` lines,
  `ok sukramj.dev/go-mqtt/e2e 0.013s`.
- **Proposed fix:** a sixth variable `MQTT_E2E_REQUIRE=1`, set only by `test-e2e`, under which
  `brokerURL` and `certsDir` call `t.Fatalf` instead of `t.Skipf`. Smallest alternative: fail
  the CI step when the `-json` output has a skip (workflow change, unit D's file).
- **Guard:** run `make test-e2e` with the brokers down → red.
- **Break:** no. **Needs coordinator:** no for the harness; yes if the workflow is touched.

### MQ-P3-test-03 — no negative for "no PUBREL after a failed PUBREC" (low)

- **Where:** `pump.go:580-591` (`handlePubrec`: error branch returns without PUBREL);
  `ack_edges_test.go:136-174` (`TestPublishRejectedPubrecYieldsReasonError` checks the
  returned `*ReasonError` only).
- **Claim:** [MQTT-4.3.3-4] (quoted in test-01) forbids a PUBREL after a PUBREC ≥ 0x80. No test
  checks the client does not send one.
- **Measured:** mutation `c.sendAck(l, protocol.Pubrel, id)` before the `return` at
  `pump.go:590`: the root package stays green except
  `TestTerminalAckSignalsTheWaiterBeforeFreeingTheIdentifier`, which panics on its bare link
  (`l.conn` nil, MQ-P3-test-04) — not an assertion; with that test skipped:
  `ok sukramj.dev/go-mqtt 33.648s`.
- **Proposed fix / guard:** in `TestPublishRejectedPubrecYieldsReasonError`, after the error
  arrives, a QoS 1 round trip (`assertStillConnected`) and then `findAck(b.Acks(),
  protocol.Pubrel, id)` must be absent.
- **Break:** no. **Needs coordinator:** no.

### MQ-P3-test-04 — hand-built `link` fixtures diverge from production (low)

- **Where:** production construction `adapter_tcp.go:676-686` (sets `conn`, `inboundQoS2`,
  `outboundMax`, `pingInterval`, `readBytes`); 13 `&link{...}` literals in tests
  (`fuzz_client_test.go:121`, `review_round5_test.go:83`, and in `internal_whitebox_test.go`,
  `review_round2_test.go`, `review_round3_test.go`, `review_round4_test.go`,
  `review_round7_test.go:626`); production branches that exist for them:
  `pump.go:416-421` ("a link built by a test may not have one") and `adapter_tcp.go:1226-1227`
  ("l.conn is nil only for the bare links package tests construct").
- **Claim:** each fixture copies a subset of the fields; when `Connect` gains a field the
  fixtures silently run without it, and production code grows nil-guards for test shapes (two
  today). It also changes what a guard proves:
- **Measured:** `TestInboundQoS2BeyondReceiveMaximum` bites the mutation `if false &&
  c.inboundQuotaExceeded(l)` (`pump.go:383`) only by `panic: assignment to entry in nil map`
  at `pump.go:408` — the r5 fixture has no `inboundQoS2`, so the guard's red is a crash, not
  its assertion (`review_round5_test.go:344`). The same class makes MQ-P3-test-03's only red a
  nil-conn panic.
- **Proposed fix:** one unexported constructor `newLink(conn net.Conn, r *bufio.Reader, w
  *bufio.Writer, ...)` used by `Connect` and by every fixture; drop the two production
  nil-branches. (The fuzz fixture keeps reading from a `bytes.Reader`; `conn` can be a
  `net.Pipe` end.)
- **Guard:** the mutation above turns red with the guard's own message.
- **Break:** no. **Needs coordinator:** no.

### MQ-P3-test-05 — mock leniency inventory (note)

What the mock accepts or sends that a broker would not, and what it cannot send. Each is
read at HEAD; none but test-01 was found to make a current test pass for the wrong reason
(checked by the mutations in this report and by grepping every `SetConnackProperties`,
`RejectNextConnect` and `SetSessionPresent` call).

| # | Where | Mock behaviour | Specification | Risk today |
| --- | --- | --- | --- | --- |
| a | `mock_broker_test.go:220-225` | never calls `frame.ValidateFlags()` on client frames | [MQTT-2.1.3-1] reserved flags | low: header bytes pinned by codec tests (`protocol/subscribe_test.go:67`, `publish_test.go:298`) |
| b | `:731-796` | CONNECT: protocol name, reserved bit 0, Will QoS/Retain without Will Flag, trailing bytes unchecked | [MQTT-3.1.2-3], [MQTT-3.1.2-11], [MQTT-3.1.2-13] | low: encoder has its own tests |
| c | `:870-888` | a refused CONNACK still carries Session Present if `SetSessionPresent(true)`, and the socket stays open after it | [MQTT-3.2.2-6] (5.0), [MQTT-3.2.2-4] (3.1.1); server closes after a refusal [MQTT-3.2.2-7] | none found (no test combines them) |
| d | `:892-938` | CONNACK properties: only the ten listed in `SetConnackProperties`'s doc; a Session Expiry Interval, User Property, Reason String, Response Information, Server Reference set on the struct are dropped silently | §3.2.2.3 | `ConnectResult.UserProperties` (`adapter_tcp.go:1769`) and the CONNACK Reason String are untested through the mock; see MQ-P3-peer-19 |
| e | `:284-291`, `:1196-1202` | PUBCOMP Success for every PUBREL, also for an identifier it never PUBREC'd | §3.7.2.1 (0x92) | the client's reaction to PUBCOMP 0x92 is untested: MQ-P3-sess-15 |
| f | `:270-282` | accepts more unacknowledged QoS > 0 PUBLISHes than its advertised Receive Maximum, any size past its advertised Maximum Packet Size | §3.3.4 (server answers 0x93; [MQTT-3.3.4-7] is the client's side), [MQTT-3.2.2-15] | none: tests count `b.Published()` themselves |
| g | `:271` | decodes the client's PUBLISH with the codec under test (`protocol.DecodePublish`) | — | a symmetric encode/decode bug is invisible to every mock test; only e2e sees it |

Proposal: (a) one line `if err := frame.ValidateFlags(); err != nil { b.t.Errorf(...) }` in
`serve`; (c) zero Session Present on a refusal and return after it; (d) either encode every
`Properties` field the mock knows (the decoder at `:543-715` already knows all 27) or fail the
test on an unsupported one; (e) a `PubcompReason(code)` knob. Break: no. Coordinator: no.

### MQ-P3-test-06 — `FuzzTopicMatch` "stalls": it is input minimisation (note; carried implementer note)

- **Where:** `protocol/fuzz_test.go:504-575`; `Makefile:123` (`fuzz-run` passes only
  `-fuzztime`, so `-fuzzminimizetime` stays at Go's default of 60 s per new interesting input).
- **Measured:** `go test -run '^$' -fuzz '^FuzzTopicMatch$' -fuzztime 45s -parallel 1
  ./protocol` (GOMAXPROCS=1): 2 511 execs in the first 3 s, then `(0/sec)` for the remaining
  42 s. A SIGQUIT to the worker while at 0/sec made the coordinator report "fuzzing process
  hung or terminated unexpectedly **while minimizing**"; the input it was minimising is a
  1-byte filter and an 865-byte topic, not a slow case (`MatchTopic` and the regexp oracle on
  4 000-level inputs take 0.27 ms and 34 ms, `TestProbeATopicMatchCost`). The same run with
  `-fuzzminimizetime 1s`: 534 379 execs in 40 s, 27 new inputs, no 0/sec interval.
- **Cause:** each new interesting input is minimised for up to 60 s and the exec counter does
  not move meanwhile; this target finds new coverage often (two string arguments, the
  `$share` and regexp branches) and each minimisation candidate re-runs `MatchTopic` four
  times, `ValidateTopicName`/`ValidateTopicFilter` and a `regexp.MustCompile`. In
  `fuzz-smoke` (10 s) the target therefore fuzzes for about 3 s.
- **Proposed fix:** `-fuzzminimizetime=5s` (or a count such as `1000x`) in `fuzz-run`; it
  costs nothing on the other targets. Optional: cache the compiled oracle regexp per filter.
- **Guard:** `make fuzz-run FUZZ_FOR=30s` output shows no `(0/sec)` line for this target.
- **Break:** no. **Needs coordinator:** no.

### MQ-P3-test-07 — no fuzz oracle for the `PublishContentError` contract (note; carried MQ-P2-test-166 fuzz part)

- **Where:** `protocol/fuzz_test.go:392-399` (`FuzzPublishDecodeRoundTrip` returns on any
  error, so a packet returned *with* a content error is never looked at); `FuzzReadFrame`
  (`:208`) checks only that the error wraps `ErrMalformedPacket`. The contract:
  `protocol/publish.go` doc of `PublishContentError` and `DecodePublish` ("Together with this
  error DecodePublish returns the decoded packet, whose packet identifier, QoS and Topic Alias
  are reliable"; "A structural failure anywhere in the packet still yields a nil packet").
- **Measured:** probe target `FuzzProbeAPublishContentErrorContract`
  (`A-probe/protocol/zz_probe_A_test.go`): for V50 and any header nibble/body, content error ⇒
  packet non-nil, QoS equal to the header's, identifier equal to the two bytes after the
  topic, `errors.Is(err, ErrMalformedPacket)`; other error ⇒ nil packet. 30 s, 511 036 execs,
  green. The contract holds; nothing keeps it.
- **Proposed fix:** lift the probe target into `protocol/fuzz_test.go` (add the Topic Alias
  check against a lenient re-parse of the property block), seeds from
  `review_round7_test.go`'s content cases; it then runs in `fuzz-smoke`.
- **Guard:** bite — return `nil, &PublishContentError{...}` from one content branch → red.
- **Break:** no. **Needs coordinator:** no (test only), though it pins a `protocol` contract.

### MQ-P3-test-09 — fixed-window negatives: inventory and proposal (note; carried MQ-P0-test-04 rest)

The rest of MQ-P0-test-04 assumed a production "frame processed" hook was needed. Read at
HEAD, every site can be made event-driven with what the tests already have. Barriers:
(B1) a QoS 1 round trip after the stimulus (`assertStillConnected`,
`mockbroker_raw_test.go:32-46`): the read loop is in order, so its PUBACK proves every frame
before it was handled; (B2) a client→broker marker (a QoS 0 PUBLISH recorded by
`b.Published()`): proves the broker read everything the client wrote before it;
(B3) `waitLinkDone` (`fuzz_client_test.go:350`): the read and keep-alive loops have exited;
(B4) a new mock signal "this connection's `serve` returned" (the client closed; nothing more
can arrive); (B5) `synctest` with the test's own fake `Connector` (no sockets).

| Site | Negative asserted | Barrier |
| --- | --- | --- |
| `adapter_integration_test.go:260` | no replay after a clean reconnect | B2 |
| `mockbroker_raw_test.go:260` | zero DISCONNECTs on 3.1.1 teardown | B4 |
| `internal_whitebox_test.go:134` | keep-alive loop with interval 0 stays idle | B5 (no socket) |
| `review_round3_test.go:546` | stale handler saves no dedup record | B3 |
| `lifecycle_test.go:126` | single dropped ping tolerated | poll `PingCount() ≥ 4`, then assert (see test-08) |
| `lifecycle_test.go:224` | no reconnect after a failed Start | B5 with a fake connector |
| `qos_test.go:284` | duplicate QoS 2 not re-dispatched | B1 |
| `review_round4_test.go:167` | flap damping upper bound | B5 (`f` is already a fake) — exact counts |
| `review_round4_test.go:453` | graceful teardown raises no lost signal | B3 |
| `review_round4_test.go:774` | 3.1.1 refusal sends no DISCONNECT | B4 |
| `review_round4_test.go:948` | no pings with Server Keep Alive 0 | keep (control broker; or whitebox: `l.pingInterval == 0`) |
| `review_round4_test.go:1195` | stale lost token drives no reconnect | B5 (fake `s`) |
| `review_round7_session_test.go:49` | replay ≤ Receive Maximum | B2 |
| `review_round7_session_test.go:152` | unacknowledged SUBSCRIBE not replayed | B2 |
| `review_round7_premerge_test.go:105` | ≤ Receive Maximum after a foreign PUBACK | B2 |
| `review_round7_liveness_test.go:250` | blocked handler not judged a stall | B1 after `close(release)`; the stall rule itself is time-based (AckTimeout), so the window stays ≥ AckTimeout |
| `review_round7_test.go:247` | "the big write now holds the send path" (assumed state, not a negative) | poll `!l.sendMu.TryLock()` (whitebox) |

Disposition: MQ-P0-test-04's rest is confirmed as this row; no production hook is proposed.
Break: no. Coordinator: no.

### MQ-P3-test-10 — the later-panic log rate has no test (note; carried MQ-P0-log-60)

- **Where:** `pump.go:878-899` (`callHandler`: the first `peerNoiseBurst` (10) panics with a
  stack, then one line per `peerNoiseEvery` (1 000) without); `review_round5_test.go:265-292`
  covers the first panic only.
- **Measured:** `TestProbeA_HandlerPanicLogRate` (`A-probe/zz_probe_A_test.go`, calls
  `callHandler` 2 000 times with a panicking handler): green at HEAD (10 lines with stack, 2
  without, `count=1000` and `count=2000`). Bite: `case n%peerNoiseEvery == 0:` → `default:`
  turns it red ("rate line without the expected count: … count=11").
- **Proposed fix / guard:** lift the probe test into `review_round5_test.go`.
- **Break:** no. **Needs coordinator:** no.

### MQ-P3-test-12 — duplicates and a near-vacuous assertion (note)

- `qos_test.go:293-322` (`TestPubrelUnknownIDStillAnswersPubcomp`) checks that an unknown
  PUBREL gets *a* PUBCOMP; `review_round4_test.go:864-910`
  (`TestUnknownPubrelIsAnsweredWithNotFound`) checks the same plus the 0x92 reason and the link.
  Delete the first or fold it in.
- `FuzzTopicMatch` (`protocol/fuzz_test.go:504`, regexp oracle and three invariants) and
  `FuzzMatchTopicWalk` (`protocol/limits_test.go:155`, split reference) fuzz the same
  function with two oracles. Both are cheap after test-06's fix; keep both, but `CLAUDE.md`'s
  target list names neither `FuzzMatchTopicWalk` nor the four root targets (unit D's file).
- `breaker_test.go:634-679` (`TestBreakerConcurrentPublishNoRace`) says it "wants to actually
  drive the state machine through Open/HalfOpen" but asserts only that `State()` is one of the
  three values (always true); its value is the race detector. Assert `transitions.Load() > 0`
  or reword the comment.

### MQ-P3-test-13 — `gencert` consistency (note)

- **Where:** `e2e/gencert/main.go:84-123` (`run`), `:138-166` (`serverCertFresh`).
- **Read:** ECDSA P-256 for CA and leaf, 128-bit random serials, 24 h validity with 5 min
  backdating, SAN `localhost`/`127.0.0.1`/`::1`, ServerAuth EKU, CA key never written,
  `server.key` 0600 and PKCS#8: sound for a throwaway test PKI.
- **Claim:** the three files are written one after another (`:112-120`), and the idempotency
  check reads only `server.pem`'s expiry. A run interrupted after `server.pem` and before
  `server.key`, or a `ca.pem` replaced by hand, leaves a set the next run accepts as fresh
  although key, leaf and CA do not belong together; the TLS e2e then fails with a handshake
  error that does not point at the cause. `os.WriteFile`'s mode applies only on create (the
  Makefile's `chmod` at `Makefile:177` repairs the key). `gencert` has no test and
  `cover-check` excludes it (`grep -v '/e2e'`, `Makefile:140`).
- **Proposed fix:** write to temp names and rename, key first; in `serverCertFresh` also
  verify the leaf against `ca.pem` and that `server.key`'s public key equals the leaf's.
- **Break:** no. **Needs coordinator:** no.

### MQ-P3-test-14 — e2e never exercises the library's TLS constructor (note)

- **Where:** `e2e/harness_test.go:219-235` (`clientTLSConfig` builds `&tls.Config{RootCAs:
  pool, ServerName: ..., MinVersion: tls.VersionTLS12}` itself); used at
  `e2e/connect_test.go:159`, `:174`. `NewClientTLSConfigWithCA` (`tls_config.go`) is what the
  consumers call (8 production call sites, e.g. openccu-loom `internal/north/mqtt/client.go`
  re-exports it).
- **Claim:** the TLS scenarios prove the client against mosquitto with *a* config, not with
  the one consumers build; the constructor's CA loading, ServerName handling and refusal of
  CA + insecure are covered only by unit tests (`tls_config_ca_test.go`).
- **Proposed fix:** build the e2e config with `mqtt.NewClientTLSConfigWithCA("localhost",
  filepath.Join(dir, "ca.pem"), false)` (and the wrong-ServerName case through it too).
- **Break:** no. **Needs coordinator:** yes (touches how `tls_config.go` is exercised; the
  test change itself is not `tls_config.go`).

### MQ-P3-test-08 — timing-dependent tests at HEAD (low; carried MQ-P2-test-114)

- **Inventory:** 38 `time.Sleep` sites in root and `protocol` tests (phase 2 listed 25; new since:
  `review_round7_session_test.go:49`, `:152`, `review_round7_test.go:247`, `:629`,
  `review_round7_liveness_test.go:140`, `:250`, `review_round7_premerge_test.go:27`, `:97`,
  `:105`). The negatives after a window are test-09's table. Three rows are the class that
  can turn red or pass for nothing on a slow runner:
  1. `review_round7_premerge_test.go:97-100`: `Sleep(100ms)` then `n != 1` — a **positive**
     after a window: if the mock's `serve` goroutine has not recorded the replayed PUBLISH
     within 100 ms the test fails although the client is right. Fix: `lcPoll` for `≥ 1`, then a
     B2 marker, then `== 1`.
  2. `review_round4_test.go:174` (`got < 2` after 300 ms, `TestLifecycleFlappingBrokerIsDamped`):
     positive after a window; ample margin (first retry after 50 ms), but the fake connector
     makes it a `synctest` candidate with exact counts (test-09, B5).
  3. `lifecycle_test.go:106-133` (`TestLifecyclePingWatchdogToleratesSingleDroppedPing`): no
     precondition that a ping was dropped and a later one answered. **Measured:** mutation
     `if true || l.pingInterval <= 0` at `pump.go:1006` (no PINGREQ ever sent) → green
     `-count=3`; mutation `pingTimeoutThreshold = 1` (`pump.go:27`) → red
     (`lifecycle_test.go:128: ConnCount = 2, want 1`). So it guards the threshold but not that
     the watchdog runs at all. Fix (replaces the phase-2 "`synctest`" proposal, which needs a
     dial seam because the mock listens on real TCP): `lcPoll` until `b.PingCount() >= 4`,
     then assert `ConnCount() == 1` and `IsConnected()` — event-driven and with the
     precondition.
- **Flake sample (measured):** 23 timing-heavy root tests (the lifecycle, watchdog, flap,
  stale-token, quota-wait, handler-blocked, replay-pacing, ctx-bounded write, TLS teardown and
  content-refusal tests; regexp in `p3/A-flake.re`), `GOMAXPROCS=1 CGO_ENABLED=1 go test -race
  -p 1 -count=20`: 460 of 460 green, `ok sukramj.dev/go-mqtt 351.515s`
  (`p3/A-flake-run.txt`). Phase 2's 1 250 runs were green too; no flake was measured on one
  core.
- **Three OSes (inferred, not run):** Windows' 15.6 ms timer tick makes the 30 ms ping interval
  of row 3 two ticks and the `Sleep(time.Millisecond)` polls 15.6 ms each; that weakens
  windows (fewer events per window) but turns none of the negatives red. Row 1 is the one a
  slow macOS or Windows runner can fail.
- **Break:** no. **Needs coordinator:** no.

### MQ-P3-test-11 — the untrusted-certificate test accepts any error (low)

- **Where:** `dial_tls_test.go:163-189` (`TestConnectTLSHandshakeFailsUntrustedCert`): asserts
  `err != nil` and `!IsConnected()`; the certificate check at `:183-185` only logs.
- **Claim:** the test's doc says Connect "fails with a certificate-verification error instead of
  silently succeeding". Any failure passes it — a broken TLS listener in the fixture, a
  dial error, a timeout.
- **Measured:** `TestProbeA_UntrustedCertErrorType` (`A-probe/zz_probe_A3_test.go`): against
  the fixture the error is `tls: failed to verify certificate: x509: certificate signed by
  unknown authority`, matching both `*tls.CertificateVerificationError` and
  `x509.UnknownAuthorityError`; against a listener that just closes the socket the error is
  `read: connection reset by peer` — matching neither, and the HEAD test would pass on it.
- **Proposed fix / guard:** `errors.As(err, new(*tls.CertificateVerificationError))` as a
  `t.Fatalf` (portable across the platform verifiers of macOS and Windows, which is presumably
  why `UnknownAuthorityError` was made informational).
- **Break:** no. **Needs coordinator:** no (test only; it exercises the TLS path).

### MQ-P3-sess-15 — PUBCOMP 0x92 after a successful PUBREC fails the `Publish` (note)

- **Where:** `pump.go:498-499` (PUBCOMP → `completeOutbound` with the PUBCOMP's code),
  `publish.go:235-238` (`res.code.IsError()` → `*ReasonError{Packet: "PUBLISH"}`).
- **Claim:** at a PUBREC with a code below 0x80 the receiver has "accepted ownership of the
  Application Message" ([MQTT-4.3.3-8]); a later PUBCOMP 0x92 means only that the identifier is
  unknown — "not an error during recovery, but at other times indicates a mismatch between the
  Session State on the Client and Server" (§3.7.2.1, Table 3-7). The client reports the
  publish as rejected ("mqtt: PUBLISH rejected: Packet Identifier not found (0x92)"); a caller
  that retries on that error republishes a message the broker already owns. A broker that
  answers this way is reachable only through a session mismatch, so the reach is small.
- **Measured:** `TestProbeA_PubcompNotFoundAfterSuccessfulPubrec` (`A-probe/zz_probe_A_test.go`,
  PUBCOMP dropped by the mock, then a raw PUBCOMP 0x92 injected): red at HEAD with the message
  above. The mock cannot produce this (MQ-P3-test-05 row e), so no test covers it.
- **Proposed fix:** a PUBCOMP code ≥ 0x80 after PUBREC Success completes the exchange
  successfully and logs a warning (the message was delivered); or keep the error but make it
  distinguishable (a documented `ReasonError` with `Packet: "PUBCOMP"`). The choice is a
  behaviour decision.
- **Break:** behaviour only (v1 fix with a `CHANGELOG.md` line). **Needs coordinator:** yes
  (session semantics).

### MQ-P3-api-16 — no way to know a PUBLISH's size before sending it (note)

- **Where (consumers, evidence only):** go-daikin2mqtt `internal/coordinator/bundle.go:251-290`
  and `cmd/daikin2mqtt/main.go:285-292`; go-homeconnect2mqtt `internal/haplane/plane.go:20-60`
  ("publishOverhead = 64 … the one number in this release that must never be REDUCED") and
  `cmd/homeconnect2mqtt/main.go:407-428`, plus `internal/haplane/bundle_test.go:551-562`, which
  encodes a `protocol.PublishPacket` to bound the guess; go-keba2mqtt
  `cmd/keba2mqtt/main.go:220-224`; go-mtec2mqtt `cmd/mtec2mqtt/main.go:351-355`.
- **Claim:** four bridges preflight a document against `ConnectResult.MaximumPacketSize` before
  a multi-step publish (retract, then publish), because `ErrPacketTooLarge`
  (`adapter_tcp.go:1224-1226`) only arrives from inside the `Publish` of the last step. Each
  re-derives the wire size as `len(topic) + len(payload) + 64` by hand; the overhead depends on
  QoS, the property block (user properties, content type, …) and the varint length, which the
  library knows and the consumers guess. The client already does the exact check — after
  encoding, under `sendMu`.
- **Proposed fix (additive):** `func (c *TCPClient) PublishFits(topic string, payloadLen int,
  qos QoS, opts ...PublishOption) (size uint32, limit uint32, ok bool)` or an exported
  `protocol.(*PublishPacket).Size() (int, error)`; and let `ErrPacketTooLarge` come wrapped in
  a typed error carrying size and limit (as `protocol.FrameTooLargeError` does inbound).
- **Break:** no. **Needs coordinator:** yes (public API).

### MQ-P3-api-17 — 5.0-only options on a 3.1.1 link: one refused, the rest dropped (low)

- **Where:** `publish.go:303-319` (`WithSubscriptionID` refused on 3.1.1, because "silently
  dropping the option would leave a caller believing its deliveries are attributable");
  `protocol/subscribe.go:30-47` (`subscribeOptionsByte`: No Local, Retain As Published and
  Retain Handling written only for V50, no error); `publish.go:458-462`
  (`buildPublishProps`: every `PublishOption` dropped on 3.1.1).
- **Claim:** `WithNoLocal` carries the same kind of promise as `WithSubscriptionID` — it is
  the echo protection a bridge relies on to not receive its own commands — and is dropped
  without a word on 3.1.1. The consumer evidence: go-hamqtt `publisher/gomqtt/gomqtt.go:38-100`
  had to add `TransportV311`/`SplitV311`, a second adapter that withholds the No Local
  capability, because the client gives no signal; the bridges and openccu-loom wire
  `hagomqtt.Split`/`Transport` (the 5.0 adapter) unconditionally
  (e.g. openccu-loom `internal/north/mqtt/instance.go:63`, go-zendure2mqtt
  `cmd/zendure2mqtt/main.go:155`) while `ProtocolV311` is a configurable value in three
  production call sites. Nothing on `Client`/`Subscriber` exposes the negotiated version.
- **Proposed fix:** additive first: `TCPClient.ProtocolVersion() ProtocolVersion` and the
  per-option behaviour on 3.1.1 in each option's doc (unit D has the `WithSubscriptionID` doc,
  MQ-P3-doc-57). Then a decision: refuse `WithNoLocal` on 3.1.1 like `WithSubscriptionID`
  (behaviour change; breaks a 3.1.1 consumer wired through go-hamqtt's 5.0 adapter at
  `Subscribe` time — which is the point).
- **Break:** yes for the refusal (phase-4 ledger: "`WithNoLocal` refused on 3.1.1", consumer
  sites: go-hamqtt `publisher/gomqtt/gomqtt.go:147-149`, `:186-188`); the accessor is additive.
  **Needs coordinator:** yes (public API).

### MQ-P3-api-18 — surface consistency (note)

Each read in `p3/A-doc-protocol.txt` / `A-doc-root.txt`; consumer use counted.

- `protocol.AckPacket.EncodeAck` (`protocol/publish.go:236`) where every other packet has
  `Encode`; no consumer calls it (the mock and tests do). Additive: an `Encode` method, then
  deprecate `EncodeAck` (break only if removed).
- Sentinel prefixes: `"mqtt: …"` for most, `"mqtt/tcp: …"` for `ErrAckTimeout`
  (`errors.go:38`), `"mqtt.lifecycle: …"` for `ErrLifecycleStarted`/`Stopped` (`errors.go:67-71`); the `protocol`
  sentinels also say `"mqtt: …"`, so an `ErrMalformedPacket` and a root error read alike in a
  log. No consumer matches strings (grep), so a change is a log change only.
- `ReasonError.Packet` is a free string (`"PUBLISH"`, `"SUBSCRIBE"`, …) although
  `protocol.PacketType` exists; no consumer reads `ReasonError` (0 uses). Ledger candidate only
  if `/v2` is cut.
- `protocol.EncodePingResp` (`protocol/control.go:21`) is a server-to-client packet the
  client never sends; it is exported for the mock and a fuzz seed. Same for the `CONNACK`/
  `SUBACK`/`UNSUBACK`/`AUTH` *absence* of encoders: the mock re-implements them by hand
  (`mock_broker_test.go:349-715`, a 27-case property decoder mirroring `propertySpec`), which
  is where test-05's drift risk comes from. No change proposed to the cut; a
  `protocol/internal/testcodec` (or `export_test.go` helpers) would let the mock reuse the
  real property encoder without widening the public surface.
- Exported and unused by every consumer (production and tests): `ConnectionNotifier`,
  `ErrAckTimeout`, `ErrBadBrokerURL`, `ErrConnectionLost`, `ErrInvalidCAFile`,
  `ErrInvalidConfig`, `ErrLifecycleStarted`, `ErrLifecycleStopped`, `ErrPacketIDExhausted`,
  `ErrPacketTooLarge` (named in comments only), `NewClientTLSConfig`, `ReasonError`,
  `RetainHandling` and its constants, `SessionExpiryNever`, `SessionStore`, `Starter`,
  `StoredKind`/`StoredMessage`/`StoredPublish`, `UserProperty`, and all `PublishOption`
  constructors and `WithRetainAsPublished`/`WithRetainHandling`. Most are a library's normal
  vocabulary (sentinels to match, 5.0 options); only the `SessionStore` group is a ledger row
  already (MQ-P1-api-110). Of `protocol`, consumers use `MatchTopic`, `ValidateTopicName`,
  `ValidateTopicFilter` (production) and `PublishPacket`, `Properties`, `V50` (one test).
- **Break:** no for the additive parts. **Needs coordinator:** yes (public API).

### MQ-P3-peer-19 — CONNACK Session Expiry Interval ignored, and untestable with the mock (note)

- **Where:** the client reads no `SessionExpiryInterval` from the CONNACK
  (`adapter_tcp.go:1721-1770`, `buildConnectResult`; the only use of the field is the CONNECT at
  `:1625-1627`); `cleanStart()` (`adapter_tcp.go:457-461`) decides resumption from
  `c.cfg.SessionExpirySeconds`. The mock cannot send the property (test-05 row d).
- **Claim:** §3.2.2.3.2: "The server uses this property to inform the Client that it is using a
  value other than that sent by the Client". A broker that caps the expiry to 0 has no session
  to resume; the client still connects with Clean Start 0 and relies on Session Present = 0 to
  reset. Inferred effect: no wrong delivery (the Session Present path resets the store,
  `adapter_tcp.go:841`), but `ConnectResult` hides the value the session actually runs under.
  Not a MUST; a note for phase 4 with test-05's mock extension.
- **Break:** no (an additive `ConnectResult.SessionExpiry` field). **Needs coordinator:** yes.

## Read and found sound

- **Package cut.** `protocol` is the codec with no import of the root package; the root
  package exposes `protocol` types only as aliases (`ProtocolVersion`, `ReasonCode`,
  `UserProperty`) and in `StoredMessage.Publish` (`*protocol.PublishPacket`, part of the
  ledgered `SessionStore` group). Consumers import `protocol` for topic validation and matching
  only (production), which is the right reason for it to be public. `testing` stays out of the
  library (`library_imports_test.go`).
- **Review-round regressions, bite sample** (`p3/A-bite.py`; each mutation applied alone,
  restored after): all red with the guard's own assertion —
  `TestConnectRefusesSessionPresentAfterCleanStart` (`adapter_tcp.go:651` disabled →
  `review_round4_test.go:754`), `TestKeepAliveIsClampedToTheCONNECTField` (`adapter_tcp.go:497`
  → `review_round6_test.go:597`), `TestUnknownPubrelIsAnsweredWithNotFound` (`pump.go:459`
  Success → `review_round4_test.go:899`), `TestStampedPublishMustMatchFilter` (`pump.go:809`
  → `review_round5_test.go:308`), `TestEmptyClientIDAlwaysStartsClean` (`adapter_tcp.go:460`
  → `review_round6_test.go:479`), `TestPublishDupAtQoSZeroRejected` (`protocol/wire.go:127` →
  `protocol/review_round4_test.go:506`; `protocol/publish.go:124` → `:520`),
  `TestLifecyclePingWatchdogToleratesSingleDroppedPing` on the threshold
  (`lifecycle_test.go:128`). Two guards bite for a side reason
  (`TestInboundQoS2BeyondReceiveMaximum`: nil-map panic, MQ-P3-test-04) or not at all for one
  of their claims (`TestPublishContentRefusedAtQoS2EndsTheExchange`, MQ-P3-test-01).
- **No assertion-free test:** a scan of every `func Test…(t *testing.T)` in root, `protocol`
  and `e2e` for a body with no `t.Fatal/Error/Fail/Skip` and no helper taking `t` found none.
  The `t.Logf`-only outcomes are test-11, test-12 (breaker) and two diagnostics
  (`review_round7_liveness_test.go:248`, `review_round7_premerge_test.go:62`) whose test
  asserts elsewhere.
- **Coverage gate** (`Makefile:138-158`): per package, `go tool cover -func` total, fails on a
  test failure and on an empty profile (`total: 0.0%`), `pipefail` set. Measured without
  `-race`: root 95.9 %, `protocol` 98.2 % against `COVER_MIN=90`. Excluded: `e2e` (by design)
  and `e2e/gencert` (by the same `grep -v '/e2e'`; test-13).
- **Fuzz harness.** `fuzz-run` (`Makefile:115-128`) walks every package, `set -e`, fails on an
  empty list (MQ-P0-test-05 fixed); eleven targets (seven in `protocol`, four in the root);
  `fuzz-smoke` excludes the two socket targets (decision 29). Oracles current after phases 1–2:
  `FuzzReadFrame`'s sentinel set includes `io.ErrUnexpectedEOF` (MQ-P1-err-08); the decode
  round trip skips a Response Topic the encoder refuses (MQ-P1-wire-04); the client targets'
  invariants (alias bound, quota + in flight = Receive Maximum, no waiter after teardown,
  `handleFrame`'s return agreeing with the link state) match `pump.go` at HEAD. Committed corpus:
  one regression input each for four targets; seeds in code cover every packet type both
  dialects (`protocol/fuzz_test.go:105-191`).
- **e2e harness.** The TCP proxy (`e2e/harness_test.go:18-196`) closes both halves once,
  waits for its goroutines on stop, and `Sever` keeps the listener; images by digest and
  loopback ports (MQ-P0-test-20 fixed); readiness by the brokers' own log lines.
- **Mock broker** beyond test-01 and test-05: the accept loop, per-link write lock, one-shot
  and counter knobs (`mockTakeCounter` CAS loop) and `InjectPublish`'s waiter registration
  before the write are race-free; `newMockBroker` closes the listener on cleanup.

## Carried rows assigned to unit A

| Row | Disposition |
| --- | --- |
| MQ-P0-test-04 rest (negatives after a fixed window; "frame processed" hook?) | confirmed → **MQ-P3-test-09**: 17 sites inventoried, each with an event barrier; no production hook needed |
| MQ-P0-log-60 (later-panic log rate untested) | confirmed → **MQ-P3-test-10**: behaviour correct (measured), probe test bites, lift it |
| MQ-P2-test-114 (timing-dependent tests as a class; `lifecycle_test.go:126` to `synctest`) | confirmed → **MQ-P3-test-08**: 460/460 green at GOMAXPROCS=1 -race; one positive-after-window row; the watchdog test lacks a precondition (measured); `synctest` replaced by an event-driven fix because the mock is real TCP |
| MQ-P2-test-166 fuzz part (round trip of the packet returned with a `PublishContentError`) | confirmed → **MQ-P3-test-07**: contract holds over 511 036 execs; no standing oracle |
| Phase-1 implementer note: `FuzzTopicMatch` stalls at 0 execs/s | explained → **MQ-P3-test-06**: minimisation (`-fuzzminimizetime` default 60 s); measured 2 511 vs 534 379 execs |
