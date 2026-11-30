# Phase 4, run 1 — unit C (caller side and API pass)

## 1. Header

- **Unit:** C = phase-1 unit G (`client.go`, `options.go`, `errors.go`, `publish.go`,
  `session.go`, `lifecycle.go`, `breaker.go`) plus the tests that guard them, with the
  phase 1–3 delta; Part 2 is the API pass (decision 43) and the `/v2` break ledger
  (decision 21, plan open question 1).
- **HEAD:** `0d6a5b9` (branch `review/p4`). IDs `MQ-P4-<theme>-140…179`.
- **Read whole:** `client.go` (239), `options.go` (285), `errors.go` (119), `publish.go`
  (498), `session.go` (513), `lifecycle.go` (572), `breaker.go` (484). Read in the parts the
  caller side reaches: `adapter_tcp.go` (`TCPConfig`, `cleanStart`, `Connect`, `applySession`,
  replay, `replaySubscriptions`, `Disconnect`, `writeFrameCtx`, `teardownLink`, waiters,
  subscription registry, `buildConnectResult`, `dial`, `brokerURLError`), `pump.go:260`,
  `protocol/errors.go`, `protocol/reason.go:136-157`, `protocol/properties.go:525-545`.
  Tests: `review_round7_liveness_test.go` whole, `review_round7_session_test.go:137-162`,
  `review_round6_test.go:55-100, 256-301`, `breaker_test.go:50-95`, `lifecycle_test.go:80-110`,
  `mock_broker_test.go:1-165` and its scripting API (`:165-1505`, method list and the
  knobs used here), `e2e/harness_test.go` and `e2e/e2e_test.go` (structure). Notes:
  `decisions.md`, phase 0–3 registers, `phase-3-A.md` (api-16..19), `phase-3-verify.md`
  rows 70-73, `phase-3-premerge.md` (peer-172), `phase-1-G.md` (sess-102 context).
- **Consumers (decision 23, evidence only):** the eight archives under
  `scratchpad/consumers/`: 76 import lines in 75 Go files (29 production, 46 test) plus
  8 `go.mod` lines; grep counts per identifier in section 6.
- **Probed / measured** (probe dir
  `scratchpad/p4/C-probe/`, `GOMAXPROCS=1 go test -p 1 -count=1`):
  `zz_probe_C_test.go` (four probes), `zz_probe_C2_test.go` (one), and a mutation run
  (`scratchpad/p4/C-tools/bite.py`, 15 mutations of the phase 1–3 fixes, each against the
  regression test the register names; results in section 4).

## 2. Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P4-api-140 | medium | open | `Breaker` never opens for a caller whose ctx deadline is shorter than `AckTimeout`: the degraded-broker case it exists for returns `context.DeadlineExceeded`, which is neutral (go-homeconnect2mqtt: 5 s against 20 s) |
| MQ-P4-sess-141 | low | open | carried MQ-P2-sess-163 confirmed: a reconnect between a SUBACK and `confirmSubscription` skips the filter; `Subscribe` returns nil and the new session holds no subscription until the next reconnect |
| MQ-P4-test-142 | low | open | carried implementer note confirmed: `TestBlockedHandlerIsNotAStalledQuota` never reaches the handler clause (`publish.go:120`); a test that does is given |
| MQ-P4-api-143 | note | open | a `BrokerURL` without a host (`tcp://`, `tcp://:1883`) is accepted and dials the local system |
| MQ-P4-conc-144 | note | open | `Start` after `Stop` while the previous `Start` still unwinds: the old error path clears `started`, the new `Start` connects and then reports `ErrLifecycleStopped` |
| MQ-P4-test-145 | note | open | the lost-arm stop check of the reconnect loop (`lifecycle.go:330-332`) is unguarded: removing it keeps every lifecycle test green (an `OnDisconnect` after Stop goes unseen) |

No high; one medium. Nothing held (no row is exploitable by a broker or publisher).

## 3. Findings

### MQ-P4-api-140 — the circuit breaker does not see a degraded broker through a caller deadline (medium)

- **Where:** `breaker.go:472-475` (`ctx.Err() != nil && errors.Is(err, ctx.Err())` → neutral);
  the waits that return the bare ctx error: `publish.go:463-464` (`waitAck`),
  `session.go:409-410` (send-permit wait), `adapter_tcp.go:1330-1335` (`sendMu`);
  the promise: `breaker.go:91-97` ("the broker stops acknowledging, so every QoS >= 1 publish
  blocks for the full AckTimeout. After FailureThreshold consecutive countable failures the
  circuit opens"), `:112` ("caller context cancellation" neutral).
- **Claim:** a publish that waits for an acknowledgement until the caller's deadline ends
  it returns `context.DeadlineExceeded`, never `ErrAckTimeout`, whenever the deadline is
  shorter than `AckTimeout` (default 20 s, `adapter_tcp.go:42`). `countableFailure` reads
  that as the caller's own cancellation, so a broker that keeps the link up and stops
  acknowledging never opens the circuit for such a caller: each publish stalls for the
  caller's deadline, for ever. "Cancellation" and "my deadline ran out while the broker had
  my message" are folded into one case; only the first is a statement about the caller.
- **Reach (consumer, evidence):** go-homeconnect2mqtt wraps the client in a `Breaker`
  (`cmd/homeconnect2mqtt/main.go:165-177`, comment: "degraded-broker phase … publishes fail
  fast with mqtt.ErrCircuitOpen instead of each stalling on the ack timeout"; QoS 1 by
  default, `internal/config/defaults.go:11`) and publishes state and retractions with a 5 s
  ctx (`internal/bridge/device.go:24`, `:548-553`; `internal/bridge/reconcile.go:240`), no
  `AckTimeout` set. Its breaker can never open; `internal/haplane/transport.go:122-125`
  documents the opposite expectation.
- **Measured:** `TestProbeCBreakerNeverOpensUnderCallerDeadline` (mock drops every PUBACK,
  `AckTimeout` 300 ms, threshold 2, four publishes): control with a background ctx → open
  after two `ErrAckTimeout`; with a 100 ms ctx → four `context deadline exceeded`, state
  `closed`.
- **Proposed fix (smallest, v1 behaviour):** count `context.DeadlineExceeded` when the ctx
  was still live at admission (the publish was let through and then waited on the broker:
  ack, send permit or a write the broker does not drain); keep `context.Canceled` and a ctx
  already done at admission neutral. `Breaker.Publish` records `ctx.Err() == nil` before the
  call and passes it to `record`; `countableFailure` gets the flag. Doc: `breaker.go:99-115`
  names the split; `CHANGELOG.md` line ("a publish cut by its ctx deadline counts").
  Alternative without behaviour change: document that a ctx deadline below `AckTimeout`
  disables the breaker and tell callers to set `AckTimeout` below their deadline — weaker,
  since the consumer above already misread it.
- **Guard:** the probe as a regression test (both subtests open).
- **Break:** no signature; behaviour (more failures count). **Needs coordinator:** yes
  (public behaviour of `Breaker`).

### MQ-P4-sess-141 — a reconnect between SUBACK and confirmation drops the subscription (low; carried MQ-P2-sess-163)

- **Where:** `publish.go:341-358` (`requestAck` returns after the read loop signalled the
  SUBACK; `confirmSubscription` runs afterwards, on the caller's goroutine);
  `adapter_tcp.go:1072-1079` (`replaySubscriptions` skips a pending registration with no
  `prev`); `adapter_tcp.go:1568-1580` (`confirmSubscription` clears `pending` regardless of
  which link the SUBACK came on).
- **Claim:** sess-109 marks a registration pending until its own `Subscribe` decides. The
  decision is taken on the caller's goroutine after the SUBACK. If the link drops after the
  SUBACK and a reconnect completes `replaySubscriptions` before that goroutine runs
  `confirmSubscription`, the filter is skipped (pending, no prev), then confirmed: `Subscribe`
  returned nil, the handler is registered and confirmed, and the new session (clean start,
  every consumer) holds no subscription for it until the next reconnect replays it.
  Silent loss of inbound commands for one connection's lifetime.
- **Measured:** `TestProbeCSess163ConfirmAfterReconnectLosesTheSubscription` (white-box:
  the registration in the window, Disconnect, Connect, confirm): registration confirmed,
  no `SUBSCRIBE cmd` on the new connection. **Inferred (reachability):** the window is a few
  instructions (`waitAck` return, `ids.ReleaseAt`, two checks); the goroutine the read loop
  readies goes into `runnext`, and the reconnect needs a dial and a CONNACK. Reachable only
  with the caller descheduled across a whole reconnect (heavy load, one P). Hence low, not
  medium; the consequence is silent.
- **Proposed fix:** confirm where the order is fixed: the read loop, on a successful SUBACK,
  confirms the registration before it signals the waiter (the waiter carries filter and
  token, `confirmSubscription` under `subsMu` inside `signalWaiter`'s success path). The read
  loop handles the SUBACK before the drop of its own link, and the reconnect's
  `replaySubscriptions` runs after that teardown, so the snapshot sees it confirmed. Smaller
  alternative: `Subscribe` checks after `confirmSubscription` whether `c.link.Load() != l`
  and, if so, sends the SUBSCRIBE again on the current link.
- **Guard:** the probe as a regression test.
- **Break:** no. **Needs coordinator:** no (session-internal).

### MQ-P4-test-142 — `TestBlockedHandlerIsNotAStalledQuota` does not guard its condition (low; carried implementer note)

- **Where:** `review_round7_liveness_test.go:218-266`; the rule `publish.go:120`
  (`stalled && (l.readProgress() == readBefore || l.handlerSince.Load() != 0)`).
- **Claim:** in the test the handler blocks the read loop for the whole permit wait, so no
  byte is read during it; the first clause (`readProgress() == readBefore`) already clears
  the verdict and the handler clause is never the deciding one. Removing it leaves the test
  green. The case the clause exists for (decision 38) is "bytes were read during the wait
  and a handler is running at its end".
- **Measured:** mutation `|| l.handlerSince.Load() != 0` removed: the existing test green
  (3 of 3); `TestProbeCBlockedHandlerWithProgressIsNotAStall` red 3 of 3 with "B … ended the
  connection while a handler ran"; unmutated green 8 of 8 at `GOMAXPROCS=1`. The probe: the
  mock drops the PUBACK of A (Receive Maximum 1), so A times out holding the only permit;
  B waits; a third of the way into B's wait the mock injects a PUBLISH (bytes read) whose
  handler blocks until after B returns.
- **Fix:** add the probe as the regression test (keeps the existing one for the no-progress
  case). Timing: the inject sits `AckTimeout/3` (200 ms) into a 600 ms wait, far from the
  15.6 ms Windows tick; no ack ordering is assumed.
- **Break:** no. **Needs coordinator:** no.

### MQ-P4-api-143 — a BrokerURL with no host dials the local system (note)

- **Where:** `adapter_tcp.go:613` (`url.Parse` only), `:1855-1869` (`host := u.Host`, an
  empty host becomes `":1883"`), `:1891` (`DialContext` on `":port"` reaches the local
  system).
- **Claim:** `tcp://`, `tcp://:1883`, `mqtt://` connect to whatever listens locally instead
  of failing with `ErrBadBrokerURL`; a configuration typo reaches the wrong broker with the
  real credentials. Caller trusted (decision 6), so a note; on `tls://` the empty
  `ServerName` fails the handshake unless `InsecureSkipVerify` is set.
- **Measured:** `TestProbeCEmptyBrokerHostDialsLocalhost`: `tcp://:<mock port>` connects.
- **Fix:** with MQ-P0-api-20 (ledger row below) one URL check in `Connect`: refuse an empty
  host (and userinfo) with `ErrBadBrokerURL`, which `ConnectWithRetry` treats as permanent.
  openccu-loom already refuses an empty host in its own config (`internal/config`
  test `TestMQTTBrokerURLMissingHost`); the bridges build `scheme://host:port`.
- **Break:** behaviour only. **Needs coordinator:** yes (with api-20).

### MQ-P4-conc-144 — a restart behind an unwinding Start is reported as stopped (note)

- **Where:** `lifecycle.go:242-248` (failed first connect: `l.started = false`
  unconditionally), `:250-262` (`!l.started` → Disconnect, `ErrLifecycleStopped`).
- **Claim:** Start A is in its first connect; Stop runs (cancels A's run ctx, clears
  `started`); an explicit Start B (the restart `Stop`'s doc allows, `:272-274`) sets
  `started` and connects. A's connect fails on its cancelled ctx and its error path clears
  `started`, which now belongs to B; B's connect succeeds, sees `!started`, disconnects and
  returns `ErrLifecycleStopped` though no Stop followed it.
- **Measured:** `TestProbeCRestartBehindAnUnwindingStart` (`zz_probe_C2_test.go`, gated
  fake connector, deterministic): A returns `context canceled`, B returns
  `mqtt.lifecycle: stopped during start` after a successful connect.
- **Reach:** none of the consumers restarts a `Lifecycle` (openccu-loom builds a new one per
  reload, `cmd/openccu-loom/daemon_north.go:936`); `ConnectWithRetry` goes through
  `startSince` and ends on the Stop. Note.
- **Fix:** a start generation: `start` stamps `l.runs++` under `mu` and the failure path and
  the `!started` check compare it (`if l.run == mine { l.started = false }`).
- **Break:** no. **Needs coordinator:** no.

### MQ-P4-test-145 — the lost-arm stop check is unguarded (note)

- **Where:** `lifecycle.go:326-333`; the connect is still guarded by the later check
  `:369-374`, so removing the first one changes only whether `OnDisconnect` fires (and the
  flap delay starts) for a loop whose run ctx already ended.
- **Measured:** mutation (section 4): `TestNoReconnectAttemptAfterTheRunContextEnds` and
  `TestLifecycleReportsDropsAndFailedReconnects` green without it.
- **Fix:** extend `TestNoReconnectAttemptAfterTheRunContextEnds` with an `OnDisconnect`
  counter that must stay 0 when the lost token and the cancel are ready together (signal
  `lostCh`, cancel, then let the loop run; `synctest` makes the select race repeatable over
  N iterations).
- **Break:** no. **Needs coordinator:** no.

## 4. Read and found sound

**Phase 1–3 fixes, bite check** (`C-tools/bite.py`; each mutation alone, the register's
test run, file restored):

| Mutation | Test (register) | Result |
| --- | --- | --- |
| `ErrNotConnected` counted (`breaker.go:456-459`) | `TestCountableFailureClassification`, `TestBreakerRidesOutAnOutage` | red |
| 0x87 counted (`breaker.go:441`) | `TestCountableFailureClassification` | red |
| `Reset` on closed: no epoch bump (`breaker.go:197-201`) | `TestBreakerReset` | red |
| `OnConnectError` not called (`lifecycle.go:388-390`) | `TestLifecycleReportsDropsAndFailedReconnects` | red |
| `OnDisconnect` not fired (`lifecycle.go:333`) | same | red |
| stop counter ignored (`lifecycle.go:201`) | `TestStopEndsConnectWithRetry` | red |
| `ErrInvalidConfig` not permanent (`lifecycle.go:492`) | `TestConnectWithRetryGivesUpOnPermanentErrors` | red by hang (retries for ever; binary killed) |
| `Unsubscribe` offline keeps the registration (`publish.go:387-389`) | `TestUnsubscribeWhileDisconnectedIsNotReplayed` | red |
| pending registration replayed (`adapter_tcp.go:1072`) | `TestReconnectDoesNotReplayAnUnacknowledgedSubscription` | red |
| Stop during the first connect not torn down (`lifecycle.go:251`) | `TestLifecycleStopDuringStartDisconnects` | red |
| `OnResubscribeError` not called (`adapter_tcp.go:1152-1154`) | `TestRejectedResubscribeReachesTheCaller`, `TestReplaySkipsSubscriptionTheBrokerCannotCarry` | red |
| `Disconnect` waits under `connMu` (`adapter_tcp.go:1201-1203`) | `TestDisconnectFromHandlerReleasesConnect` | red by hang (deadlock; binary killed) |
| stopped-loop check in the lost arm removed (`lifecycle.go:330-332`) | `TestNoReconnectAttemptAfterTheRunContextEnds`, `TestLifecycleReportsDropsAndFailedReconnects` | **green** — MQ-P4-test-145 |
| `Subscribe`'s done-ctx check removed (`publish.go:290-292`) | `TestDoneContextWritesNothing` | green: redundant, `writeFrameCtx`'s `lockCtx` refuses a done ctx (`adapter_tcp.go:1330-1341`) and the provisional registration is rolled back; the early return only spares that registration — sound |
| api-140 fix sketch (only `context.Canceled` neutral) | every `Breaker` and classification test | green (the fix breaks no existing test) |

**Read, sound:**

- Breaker classification (decisions 32/33): `breaker.go:451-483` — order of the arms makes
  `ErrAckTimeout`/`ErrConnectionLost` win over a wrapped ctx error, `ErrNotConnected`
  neutral, only 0x80/0x83/0x97 count; a failed write wraps `ErrConnectionLost`
  (`adapter_tcp.go:1308`) and counts; a write cut by a cancel wraps the ctx error and the
  socket error (`:1302-1304`) and is neutral (correct for a cancel; see api-140 for a
  deadline). `Reset` (`:195-209`) bumps the epoch also when closed, so stragglers are
  retired; `fireStateChanges` keeps order and survives a panicking callback.
- `ErrNotConnected` paths: `Publish` (`publish.go:66-69`), `Subscribe` (`:293-296`) before any
  registration; `Unsubscribe` while disconnected drops the registration token-checked
  (`:384-391`) and returns `ErrNotConnected`.
- `OnDisconnect` (`lifecycle.go:326-333`) does not fire for a stopped loop; `OnConnectError`
  (`:387-390`) not for `ErrAlreadyConnected` nor the first connect; `OnResubscribeError`
  on its own goroutine (`adapter_tcp.go:1151-1155`) so a callback that calls Connect does
  not deadlock under `connMu`.
- Stop/restart contract: `stops` counter read and compared under the lock that sets
  `started` (`lifecycle.go:199-212`); Stop during the first connect tears the session down
  (`:250-262`); `ConnectWithRetry` permanent errors (`:490-493`) include `ErrInvalidConfig`
  (raised only for will topics, `adapter_tcp.go:620-628`).
- `Disconnect` (`adapter_tcp.go:1182-1205`): DISCONNECT and teardown under `connMu`, the wait
  for loops outside it; a cancelled ctx still gets the DISCONNECT out
  (`context.WithoutCancel`, bounded by `AckTimeout`).
- Pending subscriptions (sess-109) across a reconnect: replay sends `prev` for a pending
  replacement and nothing for a pending first registration; `restoreSubscription` and
  `confirmSubscription` are token-checked. The one gap is sess-141.
- `quota` (`session.go:299-513`): `released` counts a permit handed to a queued replay
  entry, so a paced replay is "busy", not "stalled"; `seed`/`requeue`/`unqueue` are
  generation-checked.
- Timing tests as a class (the files read): the breaker tests run in `synctest` bubbles
  (`breaker_test.go:66-78`); `TestBusySendQuotaDoesNotCloseTheConnection`
  (`review_round6_test.go:66-90`) skips when the waiter wins the released permit, which at
  `GOMAXPROCS=1` it does not (the releaser takes it straight back); the lifecycle stability
  loop (`lifecycle_test.go:93-99`) samples 10 × 20 ms, tick-safe. No ack-ordering
  assumption found in the tests read beyond those the mock serialises per connection.
- e2e harness: the proxy relays and severs only the sockets it holds; brokers required under
  `MQTT_E2E_REQUIRE=1` (phase 3, test-02).

## 5. Carried rows

| Row | Disposition |
| --- | --- |
| MQ-P2-sess-163 | **confirmed → MQ-P4-sess-141 (low)**: proven white-box (`TestProbeCSess163ConfirmAfterReconnectLosesTheSubscription`); reachability inferred narrow; fix: confirm on the read loop before signalling the waiter |
| Phase-3 implementer note (`TestBlockedHandlerIsNotAStalledQuota`) | **confirmed → MQ-P4-test-142 (low)**: the existing test cannot reach the clause (no bytes read while its handler blocks); `TestProbeCBlockedHandlerWithProgressIsNotAStall` bites (3/3 red under the mutation, 8/8 green without) |
| Implementer note, `readBytes`/`closeSocket` nil branches | not in this unit's files (R); `closeSocket`'s `l.conn == nil` guard (`adapter_tcp.go:1406`) is reached only by hand-made links of tests since test-04 — leave or drop with R |
| MQ-P3-api-16, -api-17 (accessor), -api-18, -peer-19, -peer-172 | section 6 |
| MQ-P0-api-20, MQ-P1-api-110 (+MQ-P0-err-08), MQ-P1-api-11, MQ-P3-api-17 (refusal) | section 6, ledger |

## 6. API pass and break ledger

Consumer counts are grep over the eight archives (production + tests), qualified by the
package alias (`mqtt.`, `gomqtt.`, `protocol.`).

### 6.1 Additive items

**MQ-P3-api-16 — publish size.**
- *Now:* no size API; `ErrPacketTooLarge` is a bare sentinel from `writeFrameCtx`
  (`adapter_tcp.go:1264-1268`, `errors.go:42`) after encoding under `sendMu`.
- *Consumers:* four bridges preflight with `len(topic)+len(payload)+64` against
  `ConnectResult().MaximumPacketSize`: go-daikin2mqtt `cmd/daikin2mqtt/main.go:285-292`,
  `internal/coordinator/bundle.go:251-290`; go-homeconnect2mqtt `internal/haplane/plane.go:20-60`,
  `:100`, `cmd/homeconnect2mqtt/main.go:407-428`, `internal/haplane/bundle_test.go:551`
  (builds a `protocol.PublishPacket` to bound the guess); go-keba2mqtt
  `cmd/keba2mqtt/main.go:220-224`; go-mtec2mqtt `cmd/mtec2mqtt/main.go:351-355`.
  `mqtt.ErrPacketTooLarge` named 6× (comments/tests). None breaks.
- *Options:* (a) `protocol.(*PublishPacket).Size()` — a consumer cannot build the packet the
  client builds (`buildPublishProps` is unexported, `publish.go:473`), so it stays a guess;
  (b) a client method that runs `Publish`'s own validation and packet build and encodes to a
  counter; (c) typed error only. All additive.
- *Recommendation:* (b) + typed error:

  ```go
  // PublishSize reports the size in bytes of the PUBLISH packet Publish
  // would put on the wire for these arguments on this client's protocol
  // version (fixed header included; for QoS 1 and 2 with its packet
  // identifier). It returns the error Publish would return for invalid
  // arguments. Publish fails with an error matching ErrPacketTooLarge
  // exactly when the broker advertised a Maximum Packet Size
  // (ConnectResult.MaximumPacketSize, non-zero) below the returned size.
  func (c *TCPClient) PublishSize(topic string, payload []byte, qos QoS, opts ...PublishOption) (int, error)

  // PacketTooLargeError is the error a write returns for a packet above the
  // broker's Maximum Packet Size ([MQTT-3.2.2-15]). It matches
  // ErrPacketTooLarge under errors.Is.
  type PacketTooLargeError struct {
  	Size  int    // encoded size of the refused packet
  	Limit uint32 // the broker's Maximum Packet Size
  }
  func (e *PacketTooLargeError) Error() string // "mqtt: packet exceeds maximum packet size: %d > %d"
  func (e *PacketTooLargeError) Is(target error) bool { return target == ErrPacketTooLarge }
  ```
  Text of `ErrPacketTooLarge` unchanged; `errors.Is` callers unaffected. Lift: the four
  bridges may replace the 64-byte guess (optional, not forced).

**MQ-P3-api-17 — version accessor.**
- *Now:* no way to ask a `TCPClient` (or `ConnectResult`) for its version;
  `TCPConfig.ProtocolVersion` (`adapter_tcp.go:74`), `c.version` unexported
  (`adapter_tcp.go:415`, set once in `NewTCPClient`).
- *Consumers:* go-hamqtt `publisher/gomqtt/gomqtt.go:38-100` built `TransportV311`/`SplitV311`
  because the adapter only sees `mqtt.Publisher`/`mqtt.Subscriber`; three production sites
  configure `ProtocolV311` (openccu-loom `cmd/openccu-loom/daemon_north.go:508-516`,
  go-zendure2mqtt `internal/zendure/cloud/source.go:204`, openccu-loom
  `internal/north/mqtt/client.go:76` alias).
- *Options:* a `TCPClient` method; a `ConnectResult.ProtocolVersion` field (zero before the
  first connect); both. Limit of either: go-hamqtt gets interfaces, and the wrappers the
  consumers pass (`SplitClient`, openccu-loom's `lateSubscriber`, the `Breaker`) hide any
  extra method — the accessor helps only a caller that holds the `*TCPClient` (the
  composition root, which already holds the config).
- *Recommendation:* the method (cheap, additive, the version never changes):
  ```go
  // ProtocolVersion returns the MQTT version this client speaks:
  // TCPConfig.ProtocolVersion with the default applied. It is fixed for the
  // client's life; MQTT has no version negotiation, a broker that does not
  // speak it refuses the CONNECT.
  func (c *TCPClient) ProtocolVersion() ProtocolVersion
  ```
  Not a substitute for the refusal question (6.2).

**MQ-P3-peer-19 — CONNACK Session Expiry Interval.**
- *Now:* `buildConnectResult` (`adapter_tcp.go:1760-1813`) reads no 0x11; §3.2.2.3.2
  (v5 l.3205-3215: "If the Session Expiry Interval is absent the value in the CONNECT Packet
  used. The server uses this property to inform the Client that it is using a value other
  than that sent by the Client"); no client MUST.
- *Consumers:* none read session expiry (0 hits for `SessionExpiry` reads on `ConnectResult`).
- *Recommendation:* additive field, resolved value (no `…Set` twin):
  ```go
  // SessionExpirySeconds is the MQTT 5.0 Session Expiry Interval the session
  // runs under (§3.2.2.3.2): the broker's CONNACK value (property 0x11) when
  // it sent one, otherwise the value the CONNECT requested. Zero on MQTT
  // 3.1.1, which has no expiry interval.
  SessionExpirySeconds uint32
  ```
  Guard needs the mock extension of MQ-P3-test-05 row d (`SetConnackProperties` sending
  0x11). Optional v1 behaviour on top (not proposed now): `cleanStart()` also treating a
  broker-imposed 0 as "nothing to resume".

**MQ-P3-peer-172 — dedicated sentinel for Topic Alias 0.**
- *Now:* `pump.go:260` recognises alias 0 by "wraps `ErrProtocolViolation` and
  `ErrMalformedPacket`"; the only producer is `protocol/properties.go:536-543`; documented
  on `ErrProtocolViolation` (`protocol/errors.go:24-30`).
- *Consumers:* no consumer imports a `protocol` decoder (0 hits for `Decode`).
- *Recommendation:* additive sentinel, wrapped together with the two existing ones (so every
  `errors.Is` today still holds), matched by name in `pump.go:260`:
  ```go
  // ErrTopicAliasInvalid is wrapped by the error DecodePublish returns for a
  // Topic Alias of 0 ([MQTT-3.3.2-8]), together with ErrMalformedPacket and
  // ErrProtocolViolation. A receiver answers it with DISCONNECT 0x94
  // (Topic Alias invalid, §3.3.4).
  var ErrTopicAliasInvalid = errors.New("mqtt: topic alias invalid")
  ```
  and `protocol/errors.go:26-29` reworded to point at it.

**MQ-P3-api-18 — renames, additive only.**
- `AckPacket.EncodeAck` (`protocol/publish.go:232-241`): add `func (p *AckPacket) Encode(w
  io.Writer) error` (same body) and mark `EncodeAck` `// Deprecated: use Encode.` Consumers:
  0 (the root package's own uses — `adapter_tcp.go:980`, pump, mock, tests — move to
  `Encode`). Removal only under `/v2`.
- Sentinel texts: `ErrAckTimeout` `"mqtt/tcp: …"` (`errors.go:38`), `ErrLifecycleStarted`/
  `Stopped` `"mqtt.lifecycle: …"` (`errors.go:67`, `:71`). No consumer matches the texts in
  production (grep for the strings: 0; openccu-loom tests build their own `"mqtt: not
  connected"` error, `internal/north/mqtt/sweep_subscriber_test.go:216`, `:279`, which matches
  the unchanged `ErrNotConnected` text). Recommendation: unify to `"mqtt: …"` in v1 as a
  log-only change with a `CHANGELOG.md` line; not a break (identity, not text, is the
  contract — `errors.go:12-14`).
- `ReasonError.Packet` free string (`errors.go:90`), `EncodePingResp` (`protocol/control.go:21`):
  no change in v1; `ReasonError.Packet` as `protocol.PacketType` only if `/v2` is cut
  (consumers: 0 reads of `ReasonError`).

### 6.2 Ledger rows (breaks)

**MQ-P0-api-20 — reject userinfo in `BrokerURL`.**
- *Now:* userinfo is parsed and ignored (`adapter_tcp.go:613`, `dial` uses only host and
  scheme, `:1854-1891`); `String`/errors redact it (`:202-211`, `:1936-1951`).
- *Consumers:* five bridges build `scheme://host:port` (no userinfo possible:
  go-daikin2mqtt `internal/config/config.go:364`, go-keba2mqtt `:159`, go-unifi2mqtt `:288`,
  go-zendure2mqtt `:182`, go-mtec2mqtt via `MQTTBrokerURL()`); openccu-loom
  (`cmd/openccu-loom/daemon_north.go:525`, `:617`) and go-homeconnect2mqtt
  (`cmd/homeconnect2mqtt/main.go:456`) pass an operator-written URL; openccu-loom already
  redacts userinfo itself (`cmd/openccu-loom/mqtt_supervisor.go:1078`, test
  `mqtt_supervisor_test.go:303`). No code change in any consumer; a deployment whose URL
  carries userinfo fails at boot instead of connecting without the credentials it seems to
  pass.
- *Options:* (a) refuse in `Connect` with `ErrBadBrokerURL` (permanent for
  `ConnectWithRetry`) — no signature changes; (b) use the userinfo as Username/Password when
  those are empty — also behaviour, and a second credential source; (c) leave.
- *Recommendation:* (a) as a **v1 behaviour fix**, together with MQ-P4-api-143 (empty host):
  "`Connect` refuses a `BrokerURL` with userinfo or without a host (`ErrBadBrokerURL`)"; a
  `CHANGELOG.md` line, an operator note in openccu-loom's and go-homeconnect2mqtt's config
  docs in the lift wave. Consumer code cost: 0 lines.

**MQ-P1-api-110 (+ MQ-P0-err-08) — `SessionStore`.**
- *Now:* exported `SessionStore`, `StoredMessage`, `StoredKind` and three constants
  (`session.go:20-95`) that no configuration accepts (`session.go:72-75`); the client's
  store errors are dropped (`_ = c.store.Delete`, `_ = c.store.Reset()`,
  `publish.go:215`, `adapter_tcp.go:883`, `:1044`) — unreachable with `memStore`.
- *Consumers:* 0 (`mqtt.SessionStore`, `mqtt.StoredMessage`, `mqtt.Stored*`: no hits).
- *Options:* (a) wire it (`TCPConfig.SessionStore`) — additive, but the contract then has to
  carry what the code relies on and cannot express today: a conditional delete
  (`publish.go:203-214`), error semantics (err-08), the promptness rule (`:72-75`) — a
  design task, not a cleanup; (b) unexport — break, cost 0 consumers; (c) deprecate in v1:
  `// Deprecated: no configuration accepts a SessionStore; the type is internal and will be
  removed in the next major version.` on the six identifiers.
- *Recommendation:* (c) in v1; (b) folded into `/v2` only if `/v2` is cut for other reasons.
  err-08 closes as "unreachable, accepted" with it. Consumer cost: 0.

**MQ-P1-api-11 — `V3ConnackError` unused.**
- *Now:* `protocol/reason.go:145-157`, `ErrConnectionRefused` (`protocol/errors.go:43-45`);
  the client maps 3.1.1 return codes in `DecodeConnack` (`protocol/connect.go:198-201`) and
  returns `*ReasonError`; the function is used by its tests only.
- *Consumers:* 0.
- *Recommendation:* deprecate in v1 (`// Deprecated: the client reports a refusing CONNACK as
  *mqtt.ReasonError on both versions; ConnackPacket.ReasonCode carries the 3.1.1 return code
  mapped to its 5.0 equivalent.`); remove under `/v2` only. Cost: 0.

**MQ-P3-api-17 — refuse `WithNoLocal` (and the other 5.0-only subscribe options) on 3.1.1.**
- *Now:* `options.go:91-95` documents that they have no effect on 3.1.1 (doc-57);
  `publish.go:307-312` builds them, `protocol/subscribe.go:30-47` writes them only on 5.0
  (3.1.1 §3.8.3.1 requires the upper six bits zero, [MQTT-3-8.3-4], so they cannot go on the
  wire there); only `WithSubscriptionID` is refused (`publish.go:319-330`).
- *Consumers:* `mqtt.WithNoLocal` in go-hamqtt `publisher/gomqtt/gomqtt.go:149` (`SubscribeNoLocal`)
  and `:188` (`SubscribeAttributed`, together with `WithSubscriptionID`, already refused on
  3.1.1 — unchanged); `WithRetainAsPublished`/`WithRetainHandling`: 0. The break lands on
  openccu-loom configured `protocol_version: "3.1.1"` (`daemon_north.go:512-513`), which wires
  the 5.0 adapter `hagomqtt.Split` unconditionally (`internal/north/mqtt/instance.go:63`,
  `state_runtime.go:91`, `availability_runtime.go:45`, `discovery_runtime.go:33`,
  `command_subscriber.go:800`): go-hamqtt's router takes the `NoLocalSubscriber` path
  (`publisher/command.go:1111-1112`), `Subscribe` would fail, and `CommandRouter.Start`
  fails (`command.go:825-844`) — a boot failure for a 3.1.1 deployment that runs today
  (with the echo class open and `CheckDisjoint` as the guard). go-zendure2mqtt's 3.1.1
  client (cloud source) passes no subscribe option (unaffected).
- *Options:* (a) refuse (behaviour break; consumer fix = openccu-loom picks `SplitV311`
  when its config says 3.1.1, ~5 call sites in one package); (b) leave documented (doc-57,
  done) and let go-hamqtt decide — but its adapter cannot see the version through the
  wrappers (6.1, api-17); (c) additive opt-in: a `TCPConfig` field
  `RefuseUnsupportedOptions bool` — a knob nobody sets.
- *Recommendation:* (a) as a **v1 behaviour fix**, not a `/v2` reason: the refused option
  never had an effect, so no deployment loses a behaviour it had — it loses the silence;
  openccu-loom's lift item (select `SplitV311` by configured version) ships in the same lift
  wave that pins the new go-mqtt, so no deployed binary sees the refusal before its fix.
  Text for `options.go`: "Options other than … have no effect … " becomes "Subscribe refuses
  WithNoLocal, WithRetainAsPublished, a Retain Handling other than SendRetained, and
  WithSubscriptionID on an MQTT 3.1.1 link, with an error wrapping
  protocol.ErrProtocolViolation: the dialect cannot carry them (§3.8.3.1), and a caller that
  relies on one (No Local's echo protection above all) must learn that at Subscribe."
  If the owner prefers zero boot-time risk: (b), and the ledger row becomes "accepted,
  documented".

### 6.3 Bottom line

| Row | Worth a break? | Non-breaking route | Consumer cost |
| --- | --- | --- | --- |
| MQ-P0-api-20 | no signature change needed | v1 behaviour fix (refuse in `Connect`) | 0 code; operator docs in openccu-loom, go-homeconnect2mqtt |
| MQ-P1-api-110 / err-08 | no | deprecate in v1 | 0 |
| MQ-P1-api-11 | no | deprecate in v1 | 0 |
| MQ-P3-api-17 refusal | worth doing, not a module break | v1 behaviour fix (or accepted, documented) | openccu-loom ~5 sites in `internal/north/mqtt` (adapter choice); go-hamqtt doc lines `command.go:228-235`, `gomqtt.go:143-145` |
| MQ-P3-api-18 | no | additive `Encode`, deprecate `EncodeAck`; texts log-only | 0 |
| `ReasonError.Packet` type | only inside a `/v2` | none needed | 0 |

**Recommendation: `v1.9.0`, ledger empty** — every row moves to "v1 behaviour fix" or
"deprecated in v1"; nothing in the ledger changes a signature a consumer calls. `/v2`
(`v2.0.0`) would cost the eight consumers 76 import lines in 75 files plus eight `go.mod`
lines and the vanity-host proof (`sukramj.dev/go-mqtt/v2?go-get=1`), for the removal of
identifiers no consumer uses (`SessionStore` group, `V3ConnackError`, `EncodeAck`) — a
mechanical sed per repository, but a freeze of v1 (decision 8) and a module identity change
for nothing a caller can observe. The deprecations fit the owner rule (no deprecated
identifiers kept in consumers): no consumer uses any of them, so the lift wave has nothing
to migrate; the deprecated identifiers wait in go-mqtt for a future `/v2` that has a real
break to carry. Per option: **v1.9.0** — lift wave = version bump in 8 `go.mod` + the
openccu-loom adapter choice (if api-17 (a)) + optional size-API adoption in 4 bridges +
removal of the stale "Breaker counts ErrNotConnected" workarounds already listed in phase 1
(go-unifi2mqtt `internal/coordinator/plane.go:186`, go-homeconnect2mqtt
`internal/haplane/transport.go:128`, `cmd/homeconnect2mqtt/main_test.go:261`); **v2.0.0** —
the same plus 76 import rewrites and v1 frozen.
