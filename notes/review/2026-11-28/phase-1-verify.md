# Phase 1 verification — go-mqtt

Held in `held/` until the fix merged; published with the phase-1 pull request. Verifier: one Opus
agent, 2026-11-29, read-only on the worktree. HEAD `7d8d646`, go1.27.4, spec
copies under `…/scratchpad/spec/`. Inputs: `notes/review/2026-11-28/phase-1-P.md`,
`phase-1-S.md`, `phase-1-G.md`, `held/phase-1-G-held.md`.

Probes: `…/scratchpad/p1/V-probe/` (a `git archive 7d8d646` copy) with
`vprobe_test.go` and `vprobe2_test.go`, run
`GOMAXPROCS=1 go test -p 1 -count=1 -run TestVProbe .`. The reviewers' probes
re-run unchanged in their own directories (same command form). Every result
below is labelled **measured** (a probe at HEAD) or **inferred** (reading).

| Probe | Result at HEAD |
| --- | --- |
| V1 `TestVProbe105ReceiveMax1Breaker`: CONNACK Receive Maximum 1, `AckTimeout` 100 ms, ping interval 100 ms, a default `Breaker` in front, one PUBACK withheld | 1st publish: ack-timeout error, breaker **closed**; 2nd QoS 1 publish (ctx `Background`) **parked > 3 s**; pings answered 0→31, `IsConnected` true, breaker still closed; `Disconnect` then released it with `mqtt: connection lost` |
| V2 `TestVProbe105LateAckReleases`: same, then a late PUBACK for id 1 via `completeOutbound` | next publish succeeds: the permit is held only while the ack never comes |
| V3 `TestVProbe100OutageTiming`: `Breaker{RecoveryTimeout: 300ms}`, poll every 10 ms through a 1 s outage of `ErrNotConnected`, then success | **4** open transitions during the outage; the announce at "reconnect" → `mqtt: circuit open` |
| V4 `TestVProbe102CtxCancelled`: subscribe `sweep/#`, `Unsubscribe` with a cancelled ctx, TCP reset, reconnect | `context canceled`, registration kept, the filter re-SUBSCRIBEd on reconnect (the UNSUBSCRIBE had been written) |
| V5 `TestVProbe150CancelledCtxStillOnWire`: ctx cancelled **before** the call | `Publish(QoS1)` → `context canceled`, broker received the PUBLISH (0→1); `Subscribe` → `context canceled`, broker received the SUBSCRIBE (0→1), local registration rolled back |
| V6 `TestVProbe151NegativeAckTimeout`: `AckTimeout: -1s` | Connect ok; first QoS 1 publish → `write … i/o timeout`, link torn down |
| Re-run S: `TestSProbeSessionPresentWithoutState`, `…DisconnectFromHandler`, `…ReplayTooLargeKeepsPermit` | all red as reported (SP=1 accepted twice; Disconnect from handler not back in 2 s, concurrent 500 ms `Connect` still blocked at 1 s; store 1 entry, avail 9/10 over 3 reconnects) |
| Re-run G: `TestGProbeFailedResubscribeKeepsNewSubID` | red as reported (`subID=2` after rollback, stamped id-1 delivery dropped) |
| Re-run P: `TestProbeConnackUndefinedReasonAccepted`, `…AckUndefinedReasonAccepted` | as reported (CONNACK 0x01/0x04/0x10/0x18/0x7F accepted, `IsError=false`) |

## 1. High and medium

### MQ-P1-bound-105 (held) — **confirmed high**, reach corrected

Re-read: `publish.go:95-98` (`quota.acquire(ctx)` is the only bound),
`session.go:295-319` (select on `ctx.Done()` and `wake` only),
`publish.go:181-190` (permit kept on ack timeout), docs `publish.go:25-26`
("Each acknowledgement wait is bounded by ctx and the configured
AckTimeout"). The permit is released only by a late terminal ack
(`pump.go:451-463`, V2), `quota.fail` at teardown (`adapter_tcp.go:919-920`)
or `quota.reset` on reconnect (`adapter_tcp.go:652-663`).

Refutation attempts, all failed:
- *The watchdog recovers it.* No: the broker keeps answering PINGREQ (V1:
  31 pings answered, link up).
- *The breaker recovers it.* No: with Receive Maximum 1 the breaker has
  counted one failure when the second publish parks (V1, breaker closed);
  with a larger maximum the half-open probe parks holding the only slot
  (`breaker.go:211-216`), as G states.
- *Shutdown hangs too.* No: `Disconnect` → teardown → `quota.fail` releases
  the parked call with `ErrConnectionLost` (V1). `Lifecycle.Stop` therefore
  still works; the process does not hang, its publishing goroutines do.
- *Benign brokers never do this.* Withholding an ack on a live link is
  non-conforming, so reach is a hostile/buggy broker or an on-path party on
  `tcp://` (decision 6: untrusted). Not a publisher on a subscribed topic.

Reach, corrected:
- MQTT 5.0: the broker sets the bound itself (Receive Maximum; inferred:
  common brokers advertise small values, e.g. tens), so N withheld acks
  suffice; N = 1 is enough with a broker that advertises 1.
- MQTT 3.1.1: the quota is the caller's `MaxInflight`, default 65 535
  (`adapter_tcp.go:666-675`); practically unreachable at the default.
- Only QoS > 0 publishes with a deadline-less ctx park; QoS 0 is unaffected.
  Every consumer publishes with its run context (G's grep), and the
  `OnConnect` announce runs on the reconnect loop's goroutine with the run
  context (`lifecycle.go:124-144`), so a parked announce also stalls that
  loop until the link drops.
- Distinct from "the broker can always drop messages": here the caller's
  goroutine (a bridge's poll loop) stops while `IsConnected` is true and the
  breaker is closed, so the consumer cannot see or recover from it. That is
  the brief's "hang the consumer" (threat model A3), so it stays high.

Decision 22: the trigger named for the owner is "crash a consumer or read
credentials". This row is a hang, neither of those, so it does not need an
early-release call. It stays held until its fix merges and is released with
the single end-of-review tag (decisions 3, 22). It should still appear in the
owner hand-over as the one held high of phase 1, and the shape of its fix
is an owner question (Q1 below).

Fix check: bounding `quota.acquire` by `AckTimeout` (a timer in the select or
a derived ctx in `publishAcked`) is correct and small. On its own, though,
every later QoS > 0 publish then fails after `AckTimeout` until the link
drops: the outage becomes visible (and the breaker opens), but nothing
recovers it. The spec allows the client to close the network connection; it
forbids only the resend on the same one (§4.4, [MQTT-4.4.0-1]). A reconnect
is the only conforming way to get the permits back. Recommendation: bound the
wait, and when every send permit is held by an exchange that has already
timed out (no terminal ack since), tear the link down (5.0 DISCONNECT 0x80)
so that `quota.reset` recovers. Guard: V1 as the regression test (2nd
publish returns the ack-timeout sentinel within `AckTimeout`+slack; with
the teardown half, `ConnCount` rises and a 3rd publish succeeds after the
reconnect). Coordinator (flow-control contract, public error).
Fix it with, or after, MQ-P0-peer-03 (same function) and MQ-P1-err-103 (the
sentinel). Wording stays commit-safe until it merges ("bound the send-quota
wait"), with no trigger in `CHANGELOG.md`.

### MQ-P1-api-100 — **confirmed medium**

Re-read: `breaker.go:395-400` counts `ErrNotConnected`/`ErrConnectionLost`.
`breaker.go:95-101` documents this, and also says that conditions "raised
before any bytes reach the wire … never trip the circuit". `ErrNotConnected`
is exactly such a pre-wire fail-fast (`publish.go:55-58`), so the doc
contradicts itself, and the stated purpose (`breaker.go:87-89`, "the TCP
link is up") excludes it as well. There is no reset (`breaker.go:168-188`).

Measured (V3): with realistic timing a 1 s outage opened the circuit four
times. Each half-open probe meets `ErrNotConnected` and re-opens with a
fresh `openedAt` (`breaker.go:276-282`), so at reconnect the circuit is open
with probability ≈ 1 − (poll interval / `RecoveryTimeout`) and the
announce is refused.

Consumer call sites (scratchpad archives):
- `NewBreaker` in seven consumers: openccu-loom `cmd/openccu-loom/daemon_north.go:883`,
  go-unifi2mqtt `cmd/unifi2mqtt/main.go:307`, go-zendure2mqtt
  `cmd/zendure2mqtt/main.go:145`, go-daikin2mqtt `cmd/daikin2mqtt/main.go:164`,
  go-homeconnect2mqtt `cmd/homeconnect2mqtt/main.go:171`, go-keba2mqtt
  `cmd/keba2mqtt/main.go:173`, go-mtec2mqtt `cmd/mtec2mqtt/main.go:246`.
  None calls `Breaker.State()`.
- Two built a bypass for exactly this (unifi `main.go:316-327`,
  `internal/coordinator/plane.go:186-205`; homeconnect
  `internal/haplane/transport.go:128-141`).
- openccu-loom's `OnConnect` (`daemon_north.go:937-942`) sends
  `AnnounceOnline` **and** `RepublishDiscovery` through the breaker. Both are
  refused, so the reach is larger than G stated: after a broker restart the
  discovery configs are not re-published either.
- The only observer of the outage-open edge is openccu-loom's
  `CircuitBreakerOpened` counter (`daemon_north.go:884-890`). It would stop
  counting outages, which is a metric change and not a correctness
  dependency.

Is "neutral errors + `Reset()`" right, or is it a break?
- `Reset()` is additive. On its own it is not enough: every consumer would
  have to know to call it in `OnConnect`, and the default stays a trap.
- Making `ErrNotConnected` neutral changes a documented classification of an
  exported type, so it is **break: yes (semantics), zero signature
  change**. By decision 4/21 it goes on the `/v2` ledger unless the owner
  accepts it as a v1 bug fix. The case for a v1 fix is the self-contradiction
  in `breaker.go:95-101` and that no call site depends on the old behaviour.
- `ErrConnectionLost` is different: the PUBLISH may have reached the wire,
  and a watchdog teardown after unanswered pings *is* a degraded-broker
  symptom. I would keep it countable. G's "both neutral" goes further than
  the evidence needs: a single poll loop sees at most one
  `ErrConnectionLost` per drop.
- Recommendation (Q2): `ErrNotConnected` neutral in v1 with a
  `CHANGELOG.md` behaviour line and a ledger note, plus an additive `Reset()`
  (closed, epoch bump, queued `OnStateChange`).

Guard: V3 and G's probe as regression tests; `review_round4_test.go:280`
flips. Coordinator.

### MQ-P1-sess-102 — **confirmed medium**, one more trigger, fix refined

Re-read: `publish.go:317-320` and `:322-331` return before
`removeSubscriptionIfCurrent`; the replay is at `adapter_tcp.go:740-775`.

Measured: G's probe for the disconnected case. V4 adds the cancelled-ctx
case, in which the UNSUBSCRIBE **was written**: the broker dropped the
subscription and the client re-created it on the next connect.

Reach as stated by G. go-hamqtt's gate (`publisher/sweep.go:434-440`) keeps
the handler inert, but the wildcard SUBSCRIBE and its retained replay recur
on every reconnect of the shared client. openccu-loom contains it with a
throw-away client (`internal/north/mqtt/sweep_subscriber.go:55-62`).

Fix refinement: remove the local registration (token-checked) in every
outcome, but **keep returning the error** (`ErrNotConnected`, ack timeout,
ctx). G's "return nil when the session is clean" changes the error contract
for no gain: the error then means "the broker was not (or not provably)
told", and the registration is gone either way. With that change it is
break: no (the documented success path is unchanged). Call sites:
`go-hamqtt/publisher/gomqtt/gomqtt.go:193-195`, `publisher/sweep.go:459`,
openccu-loom `sweep_subscriber.go`, `retain_cleanup.go:563`. Their
workarounds stay correct.

Guard: G's probe, V4, and a timeout variant (the mock needs a
`DropNextUnsuback`; implementer). Coordinator.

## 2. Sample of lows and notes

| Row | Verdict | Note |
| --- | --- | --- |
| P wire-05 | **confirmed low** | `subscribe.go:30-48` sets 0x04 with no `$share` check; `splitShared` (`topic.go:41-51`) is available. Caller-supplied (trusted), so low; 5.0 l.4737 [MQTT-3.8.3-4]. Fix in the encoder (coordinator, wire), and better also in `Subscribe` (`publish.go:250-256`) so the caller gets a local `ErrProtocolViolation` before a registration is made. |
| P wire-06 | **confirmed note** | re-run; §2.4 makes < 0x80 success. Recommend documenting the §2.4 reading and leaving the decoders as they are (no owner question needed: no reach). |
| P api-10 | **confirmed note** | `topic.go:105-110` returns true at `#` without checking `filterMore`; one-line fix; implementer. |
| S sess-50 | **confirmed low**, fix options corrected | See Q4. S's "refuse via `refuseConnack`" alone turns a restarted `CleanStart=false` client into a **reconnect loop**: every reconnect sends Clean Start 0 again, the broker answers SP=1 again, and the client refuses again. A conforming fix must also start clean. Silent loss needs a QoS 2 exchange cut between PUBREC and PUBREL by a process death, plus a restart within the expiry ([MQTT-4.3.3-10]); no consumer runs `CleanStart=false`. |
| S sess-51 | **confirmed low** | re-run (1); (2) inferred and plausible (`teardownLink` keeps the store, `adapter_tcp.go:884-889`). Dropping the entry is the only option: a resend with the same identifier cannot change its QoS. Coordinator (session contract). |
| S conc-53 | **confirmed low**, fix corrected | re-run. The optional "goroutine-local marker" cannot be built in Go (no goroutine identity, and a handler gets no ctx), so drop it. Releasing `connMu` before the wait (`adapter_tcp.go:821-827`) is sound: `link` is already nil, and the old read loop releases against its own generations. Pair it with the `MessageHandler` doc line. Coordinator (lifecycle contract). |
| G sess-108 | **confirmed low** | re-run; `adapter_tcp.go:1070-1073` restores options/handler/token, not `subID`. One line plus the probe as a test; implementer. |
| G api-111 | **confirmed low**; no API change | Every identifier in `test_mock_broker.go` is unexported (grep: no exported type/func/var). `e2e/` is a separate package (`package e2e`) and cannot see it (grep: no use). No consumer references it (grep of all eight). Root tests are all `package mqtt`. The rename to `mock_broker_test.go` is break: no. One side effect for the fix wave: about 1 400 lines leave the root package's coverage denominator, so the coordinator must re-run `make cover-check` (COVER_MIN 90, `Makefile:138`) after the rename. `CLAUDE.md:66`, `:276-277` follow. Implementer. |
| G err-106 | **confirmed low** | `lifecycle.go:430-456` retries every error. Coordinator (semantics of an exported func). |

## 3. Missed findings

| ID | Severity | Where | Finding |
| --- | --- | --- | --- |
| MQ-P1-api-150 | low | `publish.go:85-88`, `:95` (a permit is granted "without consulting ctx", `session.go:289-294`), `:283`, `:322`; `requestAck` `publish.go:345-352` | A ctx already done before the call is never checked: QoS 0/1/2 `Publish`, `Subscribe` and `Unsubscribe` write their packet and then report `ctx.Err()`. **Measured (V5):** the broker received the PUBLISH and the SUBSCRIBE, and the caller got `context canceled`. For `Subscribe` the local handler is rolled back while the broker keeps the subscription, so its deliveries are dropped until a clean reconnect; for `Unsubscribe`, see sess-102. Caller-driven, hence low. Fix: `if err := ctx.Err(); err != nil { return err }` before the first wire step in all three (pre-wire, neutral for the breaker). Guard: V5. Break: no. Coordinator (public semantics). |
| MQ-P1-api-151 | note | `adapter_tcp.go:374-379` defaults only `== 0` | A negative `AckTimeout` (or `DialTimeout`) is kept. Every write deadline is then in the past, and the first QoS 1 publish tears the link down. **Measured (V6).** `Lifecycle` maps negatives to defaults (`lifecycle.go:95-122`), so this is inconsistent. Caller configuration, hence a note. Fix: `<= 0` → default. Guard: V6. Implementer. |

Checked and not missed: the half-open probe slot and bound-105 (G covers
it); a late SUBACK after an id was reused (sequential cursor, reuse only after
a 65 535 wrap, so not credible); QoS 2 inbound store growth (bounded by the id
space and flow-60); credential paths in `connect_retry` / reconnect warn lines
(`brokerURLError` redacts, peer reason strings escaped).

Duplicates to merge: P wire-13 = S sess-56 (1) (3.1.1 empty ClientID with
Clean Session 0, [MQTT-3.1.3-7]): one fix, in the encoder (wire, coordinator)
plus a local `Connect`/`NewTCPClient` check. P cite-02 = S doc-60 (the
second half of the same citation family): one phase-3 cite row.

## 4. Fix-wave grouping

C = coordinator (public API, wire encoding, `tls_config.go`, credentials,
flow-control/session contracts per `CLAUDE.md:476-479`); I = implementer
(tests, mock broker, docs, internal one-liners). "Later" = belongs to a
later phase; it is not taken here.

| Group | Rows | Who | Red test |
| --- | --- | --- | --- |
| A send quota and publish errors | **bound-105 (held)**, err-103 (`ErrAckTimeout`), MQ-P0-peer-03 (S ordering: waiter before `Save`, gated release), api-150 | C | V1; `errors.Is(err, ErrAckTimeout)`; `gatedStore` PUBACK-before-waiter (S); V5 |
| B breaker | api-100, api-101, `Reset()` | C (owner Q2, Q3) | V3 and G probe; `review_round4_test.go:270-290` table flips |
| C subscription registry | sess-102, sess-108, api-150 (Subscribe/Unsubscribe half), MQ-P0-err-07 (`OnResubscribeError`), peer-54 (`ConnectResult` flags) | C (sess-108 I) | G probe, V4, mock `DropNextUnsuback` (I builds); sess-108 probe; G `TestGProbeResubscribeRejectOnlyLogged`; mock CONNACK 0x29=0 |
| D session and connect contract | sess-50 (owner Q4), sess-51, sess-56 + wire-13, peer-52, bound-58, peer-55 (I), api-151 (I) | C (except as marked) | S probes as tests; V6 |
| E lifecycle | err-106, conc-107, conc-53, api-109 (new hooks), err-113, api-114 (I, doc) | C for err-106/conc-53/api-109; I for conc-107/err-113 | G probes; S `TestSProbeDisconnectFromHandler` |
| F codec | wire-04, wire-05, wire-07, err-08, err-61 (`tls_config.go`) | C | P probes as table tests; CA garbage-block case |
| F' codec, non-wire | api-10, test-09, wire-12 (doc), err-10 test (S) | I | `TestMatchTopic` case; Table 2-4 literal; UTF-8 edge table; `FuzzReadFrame` oracle |
| G build and test | api-111 rename (+ `cover-check` re-run by C), the `DropNextUnsuback` knob | I | `go list -deps . \| grep -x testing` empty |
| Later: phase 2 | bound-105 regression joins X1; conc-53, conc-107, conc-57, the api-100 timing, MQ-P0-conc-20 to X3; wire-05's reconnect race to X3 | — | — |
| Later: phase 3 docs/cite | doc-01, doc-59, doc-104, doc-112, cite-02/doc-60, cite-03, `CLAUDE.md:79` fuzz list | I (doc-104: C, it states protocol behaviour) | phase-3 cite script |
| Later: `/v2` ledger (phase 4) | api-110 (+ MQ-P0-err-08 contract lines), api-11, the api-100 reclassification if Q2 → option 3 | — | — |
| Accept as note | wire-06 (document §2.4) | I (doc) | — |

## 5. Owner questions (wizard; recommendation first)

1. **bound-105 fix shape (held high).** (a) Bound the send-quota wait by
   `AckTimeout` (returns `ErrAckTimeout`), and tear the link down when every
   permit is held by an exchange that has already timed out, so the
   reconnect recovers them. *Reason:* bounded and self-healing, and closing
   the connection is the spec's only conforming way to reclaim permits.
   (b) Bound the wait only: visible, but publishing stays dead until the
   link drops. (c) Document "give Publish a ctx deadline": no code, and
   every consumer has to change.
2. **api-100 breaker and outages.** (a) `ErrNotConnected` neutral in v1 (a
   behaviour fix with a CHANGELOG line and a ledger note), `ErrConnectionLost`
   still countable, plus an additive `Reset()`. *Reason:* it fixes five
   consumers without code changes, matches the type's own pre-wire rule, and
   no call site depends on the old behaviour. (b) Both neutral plus
   `Reset()` (G). (c) Additive only (`Reset()` + `Countable` hook); the
   reclassification goes to the `/v2` ledger.
3. **api-101 which broker rejects count.** (a) Count only 0x80, 0x83, 0x97;
   0x87/0x90/0x91/0x99 neutral; the same v1 behaviour line as Q2. *Reason:*
   a reason code is an immediate reply, so it never costs `AckTimeout`,
   which is what the breaker exists to save. (b) An additive
   `BreakerConfig.Countable func(error) bool`, defaults unchanged. (c) Leave
   as is.
4. **sess-50 Session Present without local state.** (a) The first connect of
   a `TCPClient` always sends Clean Start 1 (its in-memory store holds
   nothing to resume); later reconnects honour `CleanStart=false`; document
   that a process restart does not resume. *Reason:* conforming, no loop, no
   consumer affected (all use `CleanStart: true`); the break is semantic on
   `TCPConfig.CleanStart` with zero call sites. (b) Refuse SP=1 without state
   (0x82) and retry once with Clean Start 1: conforming, same result, more
   code. (c) Accept SP=1, document the QoS 2 identifier collision, and seed
   the identifier cursor randomly: keeps the broker's offline queue but
   violates [MQTT-3.2.2-4]. (d) Defer to the `SessionStore` decision
   (api-110, phase 4).
5. **Scope of the phase-1 fix wave** (decision 20, second table: put to the
   owner per phase). (a) Every confirmed row in groups A–G, with the
   phase-2/3 and `/v2` rows left where section 4 puts them. *Reason:* this
   matches phase 0 (decision 30), and the high and both mediums sit in
   A–C. (b) High and mediums only. (c) High, mediums and lows; notes
   accepted with a reason.

Not owner questions (coordinator calls, recommendation given above): the
sess-102 error contract (keep the errors), wire-06 (document), api-111
(rename).
