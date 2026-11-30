# Phase 4, run 1 — verifier

## 1. Header

- **Unit:** verifier of run 1 (units R and C). IDs `MQ-P4-<theme>-180…199`.
- **HEAD:** `0d6a5b9` (worktree `go-mqtt-review`, branch `review/p4`).
- **Read:** `phase-4-run1-R.md`, `phase-4-run1-C.md` whole; `breaker.go` (doc `:89-125`,
  `admit`/`record` `:219-290`, classification `:448-484`); `publish.go:100-265`, `:440-466`;
  `session.go:370-421`; `adapter_tcp.go:110-130`, `:405-416`; `CLAUDE.md` (breaker row, API
  stability rules `:430-440`); `decisions.md` rows 31-33, 38; `CHANGELOG.md` breaker lines;
  `phase-1-register.md` (bound-105); v5.0 text §3.3.4 (`spec/mqtt-v5.0-os.txt:4031-4045`),
  §4.4 (`:6438-6447`), §4.9 (`:6845-6870`); consumer archives (grep per item, section 4).
- **Probe dir:** `scratchpad/p4/V-probe/` (HEAD archive + copies of the R and C probes +
  `zz_probe_v_test.go`); `scratchpad/p4/V-probe-fix/` (same plus the C fix sketch for api-140
  as a mutation of `countableFailure`). All runs `GOMAXPROCS=1 go test -p 1 -count=N -run …`.
  The test-142 mutation was run in a throw-away copy (removed).

## 2. Summary

| ID | Unit | Unit severity | Verdict | Notes |
| --- | --- | --- | --- | --- |
| MQ-P4-api-140 | C | medium | **confirmed medium**; fix shape **changed** | measured; C's fix sketch misclassifies (measured) |
| held: MQ-P4-bound-180 | V | — | **new, medium, held** | — |
| MQ-P4-sess-101 | R | low | confirmed low | probe red; [MQTT-3.3.4-8] read in the pinned text |
| MQ-P4-sess-141 | C | low | confirmed low | probe red (white-box) |
| MQ-P4-test-142 | C | low | confirmed low | mutation: old test green, probe red 3/3 |
| MQ-P4-sess-102 | R | note | confirmed note | probe red |
| MQ-P4-sess-103 | R | note | confirmed note (inferred) | see calibration |
| MQ-P4-api-143 | C | note | confirmed note | probe red; folds into api-20 |
| MQ-P4-conc-144 | C | note | confirmed note | probe red |
| MQ-P2-sess-167 (carried, R) | R | note | confirmed note | probe red |
| MQ-P4-wire-104, -test-105, -test-145 | R/C | note | accepted as written | not re-probed |

**Convergence:** run 1 yields new confirmed mediums (api-140, bound-180). **Run 2 is needed
after the fix wave.**

## 3. Verification per row

### MQ-P4-api-140 — Breaker blind under a caller deadline: confirmed medium

- **Re-run:** `TestProbeCBreakerNeverOpensUnderCallerDeadline` in `V-probe`: control
  (background ctx) → two `ErrAckTimeout`, then `ErrCircuitOpen`, state open; 100 ms ctx →
  four `context deadline exceeded`, state closed. Red as reported.
- **Defect or contract?** Both readings exist in the tree, and they disagree:
  - The exported doc (`breaker.go:89-97`) promises the degraded-broker case: "the broker stops
    acknowledging, so every QoS >= 1 publish blocks for the full AckTimeout. After
    FailureThreshold consecutive countable failures the circuit opens". Its neutral list
    (`:112`) says "caller context **cancellation**" — not "deadline".
  - The code comment (`breaker.go:472-475`) says "deadline/cancellation"; decisions 32/33 and
    the `CHANGELOG.md` breaker lines do not address ctx errors at all.
  So the deadline neutrality is an implementation choice that the public contract does not
  state, and the public contract makes a promise that fails for every caller whose deadline
  is below AckTimeout. A false guarantee in the doc with real reach (go-homeconnect2mqtt,
  `cmd/homeconnect2mqtt/main.go:165-177`, 5 s vs 20 s, and its own comment expecting the
  opposite) — medium per the brief. Not high: each publish is bounded and fails visibly.
- **C's fix sketch misclassifies (measured).** Mutation in `V-probe-fix` (`DeadlineExceeded`
  countable; ctx live at admission in every probe):
  - `TestZZVTinyBudgetAgainstHealthyBroker` — **healthy** mock that acks at once, every ctx
    live at admission with a 40 µs budget (the last publishes of a batch under one shared
    deadline, e.g. go-homeconnect2mqtt `internal/bridge/migrate.go:105`, 60 s for a whole
    bundle): HEAD keeps the breaker closed (3–13 of 20 succeed, 3 runs); the sketch opens it
    after three deadline cuts and refuses the rest (0 of 20). "Live at admission" says
    nothing about how much budget was left.
  - `TestZZVDeadlineCountingTurnsLateIntoNeverSent` — broker that acknowledges later than the
    caller's deadline: HEAD 6 of 6 PUBLISHes reach the broker (each stays in flight, the
    permit held, at-least-once delivered, `publish.go:243-252`); the sketch 2 of 6, four
    refused `ErrCircuitOpen`. Counting converts "delivered late, caller told it failed"
    into "never sent" for a healthy-but-slow broker.
- **Recommended shape:**
  1. Fix MQ-P4-bound-180 (held) — the library's own recovery for a withholding broker, which
     today also fails for short-deadline callers. That cures the degraded case for every
     caller, with or without a `Breaker`.
  2. `breaker.go:89-115`: state the limit — the breaker sees a withholding broker only through
     `ErrAckTimeout`; a ctx deadline below `AckTimeout` turns every such failure into a
     neutral `context.DeadlineExceeded`; set `AckTimeout` at or below the publish deadline
     (or use 3.).
  3. Additive, opt-in: `BreakerConfig.SlowPublish time.Duration` — "a publish ended by
     `context.DeadlineExceeded` after it waited at least SlowPublish (measured by the Breaker
     from admission) counts as a failure; zero (default) keeps a deadline neutral".
     `context.Canceled` stays neutral always. Default behaviour unchanged; the measured
     elapsed time, not ctx liveness, is the evidence. `BreakerConfig` already holds a func
     field (not comparable) and all eight consumers use keyed literals (grep `BreakerConfig{`:
     6 production, 4 test sites) — additive.
  4. Lift item: go-homeconnect2mqtt sets `AckTimeout` ≤ 5 s or `SlowPublish`.
  Break: no. Coordinator: yes (public behaviour of `Breaker`, doc).

### MQ-P4-bound-180 — new (held, medium)

Detail in the held file. Public line: held: MQ-P4-bound-180 — medium. Same root as api-140
(a caller deadline shorter than AckTimeout), different guard.

### MQ-P4-sess-101 — confirmed low

- Probe `TestZZRReplayedPubrelsAreNotPacedByReceiveMaximum` red: "re-sent 1 of 2 stored
  PUBRELs".
- Spec (pinned v5.0): §3.3.4 `:4042-4045` "The Client MUST NOT delay the sending of any
  packets other than PUBLISH packets due to having sent Receive Maximum PUBLISH packets
  without receiving acknowledgements for them [MQTT-3.3.4-8]. The value of Receive Maximum
  applies only to the current Network Connection." §4.4 `:6438-6444` [MQTT-4.4.0-1] requires
  the resend of unacknowledged PUBRELs on a resumed session; §4.9 `:6856-6859`
  [MQTT-4.9.0-2] decrements the quota only for a PUBLISH sent. The code violates a MUST.
- Calibration: low is right — completion is delayed, nothing lost; the tail case (broker
  withholds the first PUBCOMP) is bounded by the stall rule (and by bound-180's fix for short
  deadlines). R's "conservative" alternative (count the PUBREL as a permit, never queue it)
  is the smaller fix and keeps §4.9's increment on PUBCOMP from over-crediting.

### MQ-P4-sess-141 — confirmed low

Probe `TestProbeCSess163ConfirmAfterReconnectLosesTheSubscription` red. White-box: proves
the state machine, not the schedule. The window is a channel hand-off plus a few
instructions on the caller's goroutine against a full dial + CONNACK on the reconnect: low
(silent, but narrow). Prefer C's main fix (confirm on the read loop before signalling the
waiter); the "resend on current link" alternative leaves the race one step further on.

### MQ-P4-test-142 — confirmed low

Mutation (`publish.go:120` without `|| l.handlerSince.Load() != 0`):
`TestBlockedHandlerIsNotAStalledQuota` green 3/3, `TestProbeCBlockedHandlerWithProgressIsNotAStall`
red 3/3 ("ended the connection while a handler ran"); unmutated probe green. A decision-38
rule without a biting guard: low (could be note; kept low since the rule is the fix of a held
row's attack, MQ-P2-peer-03).

### Notes sampled

- **sess-102** — probe `TestZZRPubrecForQueuedEntryDoesNotOvercommit` red ("2 QoS 2
  PUBLISHes unacknowledged … Receive Maximum is 1"). Needs a broker that PUBRECs an
  identifier it was not sent on this connection; the cost lands on that broker (0x93). Note
  is right; fold into sess-101's fix.
- **sess-103** — inferred. `handleInboundQoS2` checks `isStopping` immediately before
  `store.Save` (`pump.go:410-421`); with `memStore` (the only store, no hook) there is no
  blocking call in the window; `skipOversizedPublish` adds one `storeContains` (a mutex).
  Narrower than sess-141 (no goroutine hand-off in the window) — note holds, though the
  outcome when hit (a fresh QoS 2 swallowed) is the same class as sess-141. Fix with
  sess-167 in one helper as R proposes.
- **api-143** — probe `TestProbeCEmptyBrokerHostDialsLocalhost` red (`tcp://:<port>`
  connects). Caller trusted (decision 6): note. Folds into api-20.
- **sess-167 (carried)** — probe red; note holds (bounded: phantom PUBREL answered 0x92).
- **conc-144** — probe red; no consumer restarts a `Lifecycle`: note.

## 4. API pass, item by item

### 4.1 "Additive" items — verified

| Item | Additive? | Check |
| --- | --- | --- |
| api-16 `(*TCPClient).PublishSize` | yes | method on a concrete type; no exported interface gains a method |
| api-16 `*PacketTooLargeError` (Is → `ErrPacketTooLarge`) | yes under the `errors.Is` contract (`errors.go:12-14`) | identity changes for `==`; consumers: 0 `==`/`!=`/`case` against any `mqtt.Err*` (grep). Text of the sentinel unchanged. go-mqtt's own tests may need `errors.Is` — implementer |
| api-17 `(*TCPClient).ProtocolVersion()` | yes | `TCPClient` embeds nothing (`adapter_tcp.go:412-415`), no field/method clash; helps only holders of `*TCPClient` (C's caveat stands) |
| peer-19 `ConnectResult.SessionExpirySeconds uint32` | yes | `ConnectResult` stays comparable; consumers: 0 `ConnectResult{` literals, 0 comparisons |
| peer-172 `protocol.ErrTopicAliasInvalid` | yes | wrapped alongside the two existing sentinels; no consumer decodes |
| api-18 `AckPacket.Encode` + deprecate `EncodeAck` | yes | `AckPacket` is not embedded anywhere; consumers: 0. The root package's own `EncodeAck` uses must move (SA1019 crosses packages) |
| api-18 sentinel text unification | log-only | consumers: 0 string matches for `mqtt/tcp:`, `mqtt.lifecycle:`, the texts |
| api-140 `BreakerConfig.SlowPublish` (this verifier) | yes | keyed literals in all consumers; struct already non-comparable |

### 4.2 Ledger rows moved to "v1 behaviour fix" — semver check

- **api-17 refusal of `WithNoLocal` (and the 5.0-only options) on 3.1.1 — NOT safe as v1.9.0.**
  A call that succeeds today starts failing. Chain: go-hamqtt `publisher/gomqtt/gomqtt.go:149`
  (`SubscribeNoLocal`) passes `mqtt.WithNoLocal()` unconditionally; openccu-loom wires that
  adapter (`hagomqtt.Split`) for its command plane regardless of dialect
  (`internal/north/mqtt/command_subscriber.go:800`) and offers `north.mqtt.protocol_version:
  "3.1.1"` as an operator option (`cmd/openccu-loom/daemon_north.go:506-513`,
  `docs/reference/configuration.md:208`, add-on CHANGELOG `:3229-3230` tells users of old
  Mosquitto to set it). openccu-loom documents at length that it engineered 3.1.1 to stay a
  dialect choice, not a boot failure (`command_subscriber.go:410-420`, `:760-840`,
  `sweep_subscriber.go:30-45`). With the refusal, `router.Start` fails → command plane boot
  failure on 3.1.1. Whether a deployment runs 3.1.1 cannot be seen from the archives; the key
  is documented and recommended for old brokers. The lift-wave argument ("fixed before any
  binary sees it") holds for the owner's binaries only; go-hamqtt is a library, and MVS hands
  v1.9.0 to any build that also requires it. Consumer cost: openccu-loom ~5 sites
  (`SplitV311` by configured version) + go-hamqtt doc lines; risk: boot failure if missed.
  **Recommendation:** "accepted, documented" (doc-57 done) + a one-time `Warn` per client on
  the first 5.0-only subscribe option on a 3.1.1 link + the `ProtocolVersion()` accessor;
  the refusal only under a `/v2`.
- **api-20 refusal of userinfo / empty host — acceptable as v1.9.0 with owner sign-off.**
  Consumer code: 0 changes. openccu-loom already refuses an empty host
  (`internal/config/config.go:2996-2998`); its userinfo URL appears only in a log-redaction
  test that never connects (`cmd/openccu-loom/mqtt_reload_assembly_test.go:188`,
  `mqtt_supervisor_test.go:303`). The five fixed-format bridges build `host:port` from a
  required server (daikin `internal/config/validate.go:81-82`). go-homeconnect2mqtt passes
  the operator URL with no host/userinfo check (`internal/config/validate.go:45`) — the one
  place where a working deployment could start failing: `tcp://user:pass@host` against an
  anonymous broker, or `tcp://:1883` meaning localhost. Both are misconfigurations (the
  first silently drops credentials the operator meant to send); the failure is loud and
  permanent (`ErrBadBrokerURL`). Lift: one operator note in go-homeconnect2mqtt.
- **SessionStore group / err-08, V3ConnackError deprecation — safe.** Consumers: 0 qualified
  references (`mqtt.SessionStore`, `mqtt.Stored*`, `protocol.V3ConnackError`; the
  `SessionStore` hits in openccu-loom are its own `auth.SessionStore`). The owner rule (no
  deprecated identifiers in consumers, SA1019) costs the lift wave nothing. Inside go-mqtt,
  same-package uses are not flagged by SA1019.

### 4.3 Bottom line: `v1.9.0` vs `/v2`

| Option | Consumer cost |
| --- | --- |
| v1.9.0 as C proposes (api-17 refusal in v1) | 8 `go.mod` bumps + openccu-loom adapter selection (~5 sites) + go-homeconnect2mqtt operator note; boot-failure risk for 3.1.1 deployments if the openccu-loom change is missed or a third-party go-hamqtt user exists |
| **v1.9.0, api-17 refusal deferred (recommended)** | 8 `go.mod` bumps + go-homeconnect2mqtt operator note + `AckTimeout`/`SlowPublish` there; optional size-API adoption in 4 bridges |
| v2.0.0 | the above + 76 import lines in 75 files, 8 `go.mod` module paths, vanity proof for `/v2`, v1 frozen — to remove identifiers no consumer uses |

**Recommendation: v1.9.0, ledger empty except "api-17 refusal: deferred to a future /v2,
documented + warned in v1".**

## 5. Fix groups

- **Coordinator — public API / behaviour:** api-140 (doc + `SlowPublish`); api-16
  (`PublishSize`, `PacketTooLargeError`); api-17 accessor (+ warn); peer-19 field; api-18
  (`Encode`, texts); api-20 + api-143 (URL refusal); api-110/err-08, api-11 deprecations;
  CHANGELOG.
- **Coordinator — session / flow control (wire-adjacent):** bound-180 (held; quota-level stall
  clock); sess-101 + sess-102 (replay pacing, permit-less PUBRELs); sess-141 (confirm on the
  read loop); sess-103 + sess-167 (one `underLink` helper).
- **Coordinator — wire codec:** peer-172 sentinel; wire-104 only if the owner wants it.
- **TLS / credentials:** api-20 (userinfo) is the credentials row; no TLS row this run.
- **Implementer — tests/mock/docs:** test-142 (probe as test), test-145 (`OnDisconnect` guard),
  test-105 (nil branches), conc-144 (start generation, small), every probe above lifted as a
  regression test; mock: `SetConnackProperties` with 0x11 for peer-19.

## 6. Owner questions (wizard; recommendation first)

1. **api-140 shape:** (a) bound-180 fix + breaker doc + opt-in `BreakerConfig.SlowPublish`
   *(recommended)*; (b) doc only, consumers lower `AckTimeout`; (c) C's rule (count
   DeadlineExceeded when the ctx was live at admission) — measured misclassification.
2. **API surface set:** (a) `PublishSize` + `PacketTooLargeError` + `ProtocolVersion()` +
   `SessionExpirySeconds` + `ErrTopicAliasInvalid` + `AckPacket.Encode` *(recommended)*;
   (b) the same without `PublishSize` (typed error only); (c) none in this wave.
3. **Module version:** (a) v1.9.0, api-17 refusal deferred *(recommended)*; (b) v1.9.0 with
   the api-17 refusal (openccu-loom must switch adapter in the same lift); (c) /v2.
4. **api-20 + api-143 URL refusal:** (a) refuse userinfo and empty host in v1.9.0 with a
   CHANGELOG line and a go-homeconnect2mqtt operator note *(recommended)*; (b) warn only in
   v1; (c) leave.
5. **Fix scope:** (a) every medium and low plus the notes with a one-line fix (sess-102,
   sess-103/167, api-143, conc-144, test-145, test-105) *(recommended)*; (b) mediums and lows
   only; (c) mediums only.

---

## Appendix: held material (published with the phase-4 pull request)

### Phase 4, run 1 — verifier, held material

Held per the common brief: a broker can trigger it and it is not fixed. Publish only with
(or after) the fix wave that closes it.

## MQ-P4-bound-180 — the stall rule (decision 31/38) never fires for a caller whose ctx deadline is shorter than AckTimeout (medium, held)

- **Where:** `publish.go:111` (`c.quota.acquireWithin(ctx, c.cfg.AckTimeout)`),
  `session.go:386-421` (`acquireUntil`: the `<-ctx.Done()` arm returns `0, false, ctx.Err()`;
  only the `<-expired` arm, i.e. a whole AckTimeout spent by *this* waiter, can return
  `stalled`); `publish.go:120-127` (close only on `stalled`); doc `adapter_tcp.go:119-128`
  ("When no permit at all came back during a whole permit wait … the client closes the
  connection").
- **Claim:** the fix of MQ-P1-bound-105 (high, held, `b3c557a`) recovers from a broker that
  keeps the link up and withholds acknowledgements by closing the connection after a
  permit wait of a whole AckTimeout. A caller whose per-publish ctx deadline is shorter than
  AckTimeout never waits a whole AckTimeout: every permit wait ends on its ctx, `stalled` is
  never computed, the link is never recycled. Once the broker has withheld Receive Maximum
  acknowledgements, every later QoS 1/2 publish of such a caller stalls for its deadline and
  fails with `context.DeadlineExceeded`, for as long as the broker keeps answering PINGREQ.
  Not a hang (each call is bounded), but the recovery bound-105 added does not happen; the
  `Breaker` does not see it either (MQ-P4-api-140), so nothing in the library recovers.
- **Reach (consumer, evidence):** go-homeconnect2mqtt publishes with a 5 s ctx
  (`internal/bridge/device.go:24`, `:438`; `internal/bridge/reconcile.go:240`) and leaves
  AckTimeout at the 20 s default; it is the one consumer that sets short publish deadlines.
- **Trigger:** a broker (untrusted, decision 6) that stops acknowledging while it keeps
  answering keep-alive — the bound-105 scenario unchanged.
- **Measured:** `TestZZVDeadlineBelowAckTimeoutDisablesStallRule`
  (`scratchpad/p4/V-probe/zz_probe_v_test.go`; Receive Maximum 1, every PUBACK dropped,
  AckTimeout 400 ms, six publishes with a 100 ms deadline each, 600 ms in all): six
  `context deadline exceeded`, broker saw 0 DISCONNECT and 0 closed connections; red 3 of 3
  at `GOMAXPROCS=1`.
- **Proposed fix (coordinator, session/flow control):** make the stall verdict a property of
  the quota, not of one waiter: `quota` records the time of its last release/reset/seed
  (`lastProgress`) and the link read counter at that moment; any waiter that leaves the permit
  wait without a permit (ctx or timer) judges `stalled` when `avail == 0`, the generation is
  unchanged, `now - lastProgress >= AckTimeout`, bytes were read since `lastProgress` and no
  handler runs (decision 38 unchanged). The close then comes at most one caller deadline
  after the AckTimeout window, independent of the caller's deadline. Decision 31's pacing
  (at most one close per AckTimeout) holds because `seed` resets `lastProgress`.
- **Guard:** the probe as the regression test, plus the existing
  `TestBusySendQuotaDoesNotCloseTheConnection`, `TestBlockedHandlerIsNotAStalledQuota` and
  the MQ-P4-test-142 test unchanged green.
- **Break:** no (behaviour: a stalled link is closed also for short-deadline callers).
  **Needs coordinator:** yes.
