# Phase 2 verification — go-mqtt

Published with the phase 2 pull request (held until then in `held/`). Verifier: one Opus agent, 2026-11-29, read-only on the
worktree except this file. HEAD `416f9f0` (branch `review/p2`), go1.27.4,
pinned spec copies under `…/scratchpad/spec/`. Inputs:
`notes/review/2026-11-28/phase-2-X1.md`, `phase-2-X2.md`, `phase-2-X3.md`,
`held/phase-2-X1-held.md`, `held/phase-2-X2-held.md`.

Probes: `/tmp/claude-1000/-home-markus-Dokumente-GitHub/a8e291ff-37d8-4fd2-8648-04e0e927c631/scratchpad/p2/V-probe/src/`
(a `git archive 416f9f0` copy). It holds the three units' probe files
unchanged (`zz_probe_x1_test.go`, `zz_probe_X2_test.go`,
`protocol/zz_probe_X2_test.go`, `zz_probe_x3*_test.go`, `zz_x2broker/`,
`zz_x2loop/`) plus two verifier files:
`zz_x2broker/zz_probe_v_broker_test.go` (`TestVBrokerForwardingExtra`, 16 more
publisher cases) and `zz_x2broker/zz_probe_v_subid_test.go`
(`TestVBrokerSubIDMixedSubscriptions`). Root probes ran
`GOMAXPROCS=1 go test -p 1 -count=1 -run '<name>' .`; the broker probes ran
against throwaway containers `emqx/emqx:5.8` (127.0.0.1:31894) and
`eclipse-mosquitto:2` (127.0.0.1:31893), started for the run and removed
afterwards (`docker ps -a` shows none left). Every result is labelled
**measured** (a probe at HEAD) or **inferred** (reading).

| Probe | Result at HEAD (measured) |
| --- | --- |
| X2 `TestProbeX2PublisherPropertyStringsDoNotEndLink` (mock) | red, all 8 subtests: no PUBACK, connection closed |
| X2 `TestProbeX2RetainedIllFormedPropertyKeepsSubscriberConnected` (real `TCPClient` + `Lifecycle`, EMQX 5.8) | red: **connects=5, malformed_publish=5, delivered=0 in 20 s**, flap backoff 1→16 s; same as X2's run |
| X2 `TestX2BrokerForwarding` matrix | not re-run in full; the verifier's extra matrix below re-exercises the same harness |
| V `TestVBrokerForwardingExtra` (16 cases, v5 subscriber) | EMQX forwards and the decoder rejects: Content Type with U+0000; an ill-formed User Property **after** the 1024th (the `skipString` path). EMQX forwards and the decoder accepts: Subscription Identifier 268 435 455, two identifiers (forwards one), PFI twice (keeps the last), Message Expiry twice, Correlation Data twice, Reason String in a PUBLISH (stripped), Topic Alias 1 with a topic (consumed), 1100 User Properties, empty key/value. EMQX refuses at ingress: Subscription Identifier 0 (0x82), Topic Alias 0 (0x94), Response Topic with U+0000 or empty (0x82). Mosquitto 2 refuses every malformed case at ingress |
| V `TestVBrokerSubIDMixedSubscriptions` | subscriber holds `vm/#` with identifier 1 and `vm/b` without; publisher sends `vm/b` with Subscription Identifier 1. **EMQX: two copies, both stamped `[1]`** (without the publisher's identifier: `[1]` and `[]`). Mosquitto: publisher refused |
| X1 all 10 `TestX1Probe*` | 6 red, 4 green, exactly as reported (slow frame torn down after 121 ms at 40 ms pings; 4 in flight vs RM 2; DISCONNECT 0x80 to an acknowledging broker; Disconnect 1.91 s / QoS 0 Publish 1.86 s / Connect 2.09 s against a 200 ms ctx; never-acking loop paced at 8 closes/s) |
| X3 all 13 `TestX3*` | 7 red, 6 green, as reported (replay 3 vs RM 1; quota 3 vs RM 1; second Disconnect nil with 1 loop running; 3 concurrent handler runs; 28/60 connects after cancel; TLS teardown 5.31 s vs AckTimeout 0.3 s; raw `*net.OpError`) |
| X2 `TestProbeX2HandlersDoNotShareMutations`, `…UnknownSubscriptionIDDropIsLogged`, `…PropertiesDroppedWarningIsRateLimited` | red as reported |

## 1. High and medium

### MQ-P2-peer-50 (held) — **confirmed high**

Re-read at HEAD: `pump.go:247-259` (`DecodePublish` error → `malformed_publish`
warn → `protocolError(l, 0x81)`, no ack), `pump.go:610-616` (DISCONNECT then
teardown), `protocol/publish.go:107-172`, `protocol/wire.go:397-439`
(`readString`/`skipString` UTF-8 and U+0000), `protocol/properties.go:446-487`,
`:552-743`, `:211-213` (PFI > 1). The chain is as X2 describes.

Probe judgement: the mock probe only shows the client reaction; the claim
rests on the two real-broker probes, which I re-ran. The loop probe drives a
real `TCPClient` under the stock `Lifecycle` against unmodified EMQX 5.8.6 —
no mock artefact. The measured outcome is a persistent outage of every
subscription and every publish on that client (connected for an instant once
per `MaxBackoff`), for as long as the retained message exists, caused by any
client allowed to publish on any topic the consumer subscribes to. That is
the brief's "hang the consumer" class: high stands. Reach is EMQX in its
default configuration (measured) and any other broker that forwards property
strings unvalidated (not measured); Mosquitto 2 is not a carrier (measured).
v3.1.1 subscribers are not reached (EMQX strips the properties; both brokers
validate topics).

**Spec reading — confirmed.** §4.13.1 (v5 txt lines 7185-7192): "When a
Client detects a Malformed Packet or Protocol Error … it SHOULD close the
Network Connection"; only the Server's close is a MUST ([MQTT-4.13.1-1],
line 7206). [MQTT-1.5.4-1]/[MQTT-1.5.4-2] (lines 1040-1048) bind the
*sender* and classify the packet as Malformed, pointing to §4.13 for the
handling. X2's correction of the phase-0 text ("mandated by [MQTT-1.5.4-1]")
is right. On v3.1.1 the close is a MUST ([MQTT-1.5.3-1]/[-2], 3.1.1 txt lines
698-705), so the 3.1.1 path must stay as it is.

**Proposed fix — spec-conformant, with three conditions.**

- PUBACK/PUBREC with a reason ≥ 0x80 is a conforming reply: 0x80 and 0x99 are
  both in the PUBACK table ([MQTT-3.4.2-1], lines 4138-4189) and the PUBREC
  table (§3.5.2.1). §5.4.9.2 lists "reject the Application Message by sending a
  Reason Code ≥ 0x80 in a PUBACK (QoS 1) or PUBREC (QoS 2)" as one of the
  receiver's options, and §5.4.9.3 remedy 2 endorses a client that discards
  and "continues the protocol" (lines 7497-7510). Strictly §5.4.9 speaks of
  *disallowed* code points; for ill-formed UTF-8 and U+0000 the fix departs
  from a SHOULD, not a MUST — acceptable and to be stated in the commit body.
- QoS 2 with PUBREC ≥ 0x80 and **no** dedup record is exactly what
  [MQTT-4.3.3-9] (line 6424) requires: a later PUBLISH with that identifier
  is a new message. Not counting it in `l.inboundQoS2` is right (no exchange
  is open). Keep the existing order in `handleInboundQoS2`: a dedup record
  already present for the identifier still gets the success PUBREC.
- `PublishContentError` that `Unwrap`s to `ErrMalformedPacket`: additive; no
  consumer imports `sukramj.dev/go-mqtt/protocol` (grep over `consumers/`),
  so no call site changes. The error text must carry no peer bytes (field
  name and reason only), as X2 specifies.
- Reason code: prefer **0x80 for every content case**. 0x99 means "the
  payload does not match the Payload Format Indicator"; a PFI of 2 is an
  illegal property value, not a mismatch. 0x99 for PFI is tolerable but
  imprecise.

Conditions the implementation must meet (none is in X2's text):

1. **Topic alias registration.** `resolveTopicAlias` (`pump.go:297-316`)
   runs only on a decoded packet. When a rejected PUBLISH carries a topic and
   a Topic Alias, the alias must still be registered (and an invalid alias —
   0, above the maximum, unknown — stays fatal with 0x94), or the next
   PUBLISH that uses only the alias tears the link down with 0x94 — the same
   loop by another path. So `DecodePublish` has to hand the topic and alias
   back with the content error (fields on `PublishContentError`, or return
   the packet together with the error). Reach today is nil (no consumer sets
   `TopicAliasMaximum`, so a broker may not send aliases), but the guard must
   cover it.
2. **Every content site.** `readString` *and* `skipString` (the over-1024
   User Property path, which EMQX forwards — measured), Content Type,
   Response Topic, User Property key and value, PFI > 1. The decoder must
   keep reading after the first content error (every length prefix was
   already bounds-checked) and must still fail on a later *structural* error
   in the same packet.
3. **Topic (recommended, owner's call).** §5.4.9.2 names the Topic Name as
   the primary example. A topic with ill-formed UTF-8, U+0000 or a wildcard
   is length-intact and can take the same 0x80 path at no extra cost. Not
   reachable through either measured broker; recommended as defence in depth
   against other brokers.

**Does any publisher-controlled strictness remain?** Through EMQX 5.8.6 and
Mosquitto 2.1.2 in default configuration: **no**, once conditions 1–2 hold.
Of the 39 publisher cases measured (X2's 23 plus the verifier's 16), the only
ones forwarded and rejected are the content class above; every structural
case (duplicate, unknown or misplaced property, Subscription Identifier 0,
Topic Alias 0, wildcard/NUL/ill-formed topic, ill-formed Response Topic) is
refused at ingress or re-encoded by both brokers. What stays fatal and
publisher-reachable only through an unmeasured broker: the topic class (see
condition 3) and the structural class. Two other publisher levers are not
part of this row: the slow large frame (MQ-P2-bound-01, below) and a
publisher Subscription Identifier steering its own message (MQ-P2-data-150,
section 3) — the latter drops or doubles one message, never the link.

Guard (fix wave): X2's mock probe lifted into `mockbroker_raw_test.go`
asserting the PUBACK reason (`≥ 0x80`), a QoS 2 variant (PUBREC ≥ 0x80, no
`StoredInboundID`, a second PUBLISH with the same identifier dispatched as
new), an alias case (rejected PUBLISH registers alias 1; the next alias-only
PUBLISH is delivered), an over-1024 User Property case, and the 3.1.1 case
unchanged (close); a `protocol` table test (content → `*PublishContentError`
with packet id and topic/alias; structural → plain error; content followed by
a structural error → plain error); the env-gated EMQX e2e from `zz_x2loop`
(one connect in 10 s, retained message cleared in `t.Cleanup`).

Break: no. Coordinator: yes (public `protocol` type, wire behaviour).

### MQ-P2-bound-01 (held) — **confirmed medium**

Re-read: `pump.go:43` (`ReadFrame` reads a whole body), `:154`/`:167`
(`skipOversizedPublish`, one `io.CopyN`), `:172` and `:209` — the **only**
two places `outstandingPings` is reset (grep: `adapter_tcp.go:307`,
`pump.go:172`, `:209`, `:878`, `:899`), `pump.go:878-889` (teardown at 2
outstanding). A frame still arriving is not liveness today.

Probe judgement: the trickle scales the real ratio (frame transfer ≫ two ping
intervals) down to 600 ms vs 40 ms; the broker side holds PINGRESPs until the
frame ends, as a real broker must (no interleaving inside a frame). Not an
artefact. Re-run: red for both subtests at 121 ms.

Severity medium holds: the 3.1.1 path is a publisher-controlled reconnect
loop only where the broker accepts very large messages (Mosquitto's default
packet size is unlimited; EMQX's default is 1 MB) and the link is slower than
about 50–70 Mbit/s for 256 MB; go-zendure2mqtt's cloud link is pinned to
3.1.1 (`consumers/go-zendure2mqtt/internal/zendure/cloud/source.go:195-206`,
confirmed). On 5.0 the client advertises Maximum Packet Size
(`adapter_tcp.go:1273`), so only a frame within the limit over a very slow
link is reached. Hold it: a publisher can trigger it on 3.1.1.

Fix check: X1's counting reader is right. Count below the `bufio.Reader`
(wrap the `net.Conn`/`tls.Conn` read) or at it — both see progress, since the
read loop alone reads. A blocked handler does not read, so `handler_blocked`
stays detectable; a sender that sends nothing after the header still trips
the watchdog (X1's second guard). The same counter is what MQ-P2-peer-03's
fix needs; implement once.

### MQ-P2-sess-100 — **confirmed medium**

Re-read: `adapter_tcp.go:724-735` (seed `max(RM − inflight, 0)`),
`:777-805` (`replaySession` writes every stored PUBLISH, no quota),
`:815-846` (`dropUncarriable` ignores Receive Maximum). [MQTT-3.3.4-7]
(v5 txt line 4033) is a MUST on the client; §4.9 says the send quota is not
preserved across connections. Probe re-run red (3 replayed vs RM 1). The mock
counts PUBLISHes received; nothing in the setup forces the result (first
connect clean per decision 34, second honours `CleanStart=false`). Reach is
narrow — `CleanStart=false` plus a broker that lowers Receive Maximum on a
resumed session; none of the eight consumers sets `CleanStart=false`
(all `true`, grep) — but the violation is deterministic when triggered, and
an enforcing broker answers 0x93 and the client replays the same set again.
Inferred: the loop converges only if the broker acknowledges some PUBLISHes
before it disconnects. Medium kept.

### MQ-P2-sess-101 — **confirmed medium**; absorbs MQ-P2-sess-02

Re-read: `session.go:332-339` (`releaseAt` increments `avail` without a
ceiling), `:412-418` (`reset` keeps no ceiling), `pump.go:474-476`. Both
probes red (X3: `avail` 3 vs RM 1; X1: 4 in flight vs RM 2). Same reach as
sess-100, but the over-credit lasts the connection's lifetime. The fix shape
both reviewers propose (count in-flight against a ceiling: `reset(limit,
inflight)`, `acquire` while `inUse < limit`, `releaseAt` decrements with a
floor of 0) is right; a clamp of `avail` alone is not (X3's argument holds).
The stall detector must keep its `released` counter. Independent of
sess-100; both needed.

## 2. Deduplication

| Pair | Outcome | Surviving ID |
| --- | --- | --- |
| X1 sess-02 vs X3 sess-101 | same root cause (no quota ceiling), same fix; X1 graded low on reach, X3 medium on the MUST | **MQ-P2-sess-101** (medium). sess-02 struck as duplicate; its probe `TestX1ProbeReceiveMaximumShrinkOnResume` joins sess-101's guards (it checks the wire, which is the better regression) |
| X1 sess-02 vs X3 sess-100 | different defect (the replay burst itself); X1's failure path contains it but X1 measured only the post-ack state | **MQ-P2-sess-100** survives separately |
| X1 sess-05 (handed to X3) vs X3 | X3 has no row; its "walked and found sound" calls the `isStopping` window unreachable and says the read loop's releases are generation-checked. That is incomplete: the **identifier** generation is bumped only on a discarded session (`session.go:265-273`, `adapter_tcp.go:726-729`), so on a resumed session a stale read loop's `ids.ReleaseAt(id, l.idGen)` (`pump.go:475`) does free the id, and its `store.Delete` removes the entry the new link replayed | **MQ-P2-sess-05** survives as a note (inferred; nanosecond window with `memStore`). X3's sound-row wording should say "the quota release is generation-checked on every reconnect, the identifier release only across a discarded session" |
| X1 bound-04 vs X3 conc-104 | different causes and fixes (ctx not plumbed into `writeFrame`/`Disconnect` vs TLS `Close` sending close_notify before waiters fail); they compound on `tls://` (AckTimeout + 5 s) | **both survive**, same fix group D |

**bound-04 held?** No. It is bounded by `AckTimeout` (default 20 s), gives a
broker that stops reading nothing it does not already have (it can stall the
link anyway), and is a ctx-contract defect. Low, open.

## 3. Sample of lows and notes, and new rows

Sample (≥ 1 in 5, ≥ 2 per unit), all probes re-run, all reproduce:

| Unit | Rows sampled | Result |
| --- | --- | --- |
| X1 (5 rows) | peer-03, bound-04, sess-02 (+ the 4 green sound probes) | measured as reported. peer-03 is genuine (the read loop runs handlers, `pump.go:376-380`; releases only there) and low; its fix needs the bound-01 progress counter |
| X2 (4 rows) | data-50, data-51, bound-50 | measured as reported; data-52 confirmed by spec (§3.3.2.3.2 lines 3676-3680: receiver *MAY* validate) |
| X3 (13 rows) | conc-102, conc-103, conc-104, err-105, conc-106, conc-111, api-112 (+ 4 green) | measured as reported (conc-106 28/60 here vs 31/60). conc-106 re-read at `lifecycle.go:320-361`: the `lost` and timer arms run `connectOnce(ctx)` without a ctx check — confirmed |

Consumer check for err-105's behaviour change: no consumer branches on
`ErrConnectionLost`, `ErrNotConnected` or `*net.OpError` in code (grep; only
comments in openccu-loom and go-unifi2mqtt).

**New row — MQ-P2-data-150 (note, open, not held).** EMQX 5.8.6 copies a
publisher's Subscription Identifier onto the copy it forwards for an
**unidentified** subscription (measured: `TestVBrokerSubIDMixedSubscriptions`,
copies `[1] [1]` instead of `[1] []`). `dispatch` (`pump.go:711-726`) then
routes that copy by identifier: the identified handler (`vm/#`) runs twice,
the unidentified one (`vm/b`) never. X2's sound-row claim "a
publisher-supplied Subscription Identifier cannot steer a message to another
handler" holds only when all subscriptions are identified. Only the
publisher's own message is affected (it could publish twice anyway), so a
note. Fix: none in the client can tell the copies apart; document with
data-51 ("mixing identified and unidentified overlapping subscriptions is not
robust against a broker that forwards publisher identifiers") — phase 3 docs,
and optionally an upstream EMQX report (server side: [MQTT-3.3.4-6] forbids
the publisher's identifier; §3.3.4 makes the server stamp only its own).

No other missed finding.

## 4. Decision-22 judgement

The plan's bar (README.md:324-328): the owner is asked again "only if a
confirmed high lets a broker or publisher **crash a consumer or read its
credentials**". MQ-P2-peer-50 as confirmed does **not** meet that bar
literally: there is no panic, no process exit, no unbounded memory and no
credential path. It is a **persistent delivery denial**: a reconnect loop
that keeps the consumer's MQTT link down (connected for an instant once per
`MaxBackoff`) for as long as one retained message stays on an EMQX broker,
triggered by any authorised publisher on any subscribed topic, and it ends
by itself when the message is cleared. It is the brief's "hang" class, as
phase-1's held high was (bound-105, judged the same way in
`held/phase-1-verify.md`). Points the coordinator may weigh in putting it to
the owner: it is publisher-reachable (wider than broker-reachable), it
persists without the attacker staying connected (retained), and the fix is
small. The verifier's reading: decision 22's literal trigger is not met; the
row stays held and ships with the single end-of-review tag unless the owner
chooses otherwise.

## 5. Fix-wave grouping

C = coordinator (public API, wire encoding, `tls_config.go`, credentials, and
the flow-control/session contracts, as in phase 1, `CLAUDE.md:476-479`);
I = the one implementer (tests, mock broker, docs, internal code).

| Group | Rows | Who | Red probe → regression test |
| --- | --- | --- | --- |
| A inbound PUBLISH content (held) | **peer-50 (held)** with conditions 1–3; bound-50 (`warnPeerNoise` for `properties_dropped`); data-51 (log the unknown-identifier drop, thread `*link` into `dispatch`) | C for peer-50 (`protocol` type, wire behaviour); I for bound-50, data-51 | `TestProbeX2PublisherPropertyStringsDoNotEndLink` → `mockbroker_raw_test.go` (+ reason, QoS 2, alias, >1024, 3.1.1 cases); new `protocol` table test; `zz_x2loop` → env-gated EMQX e2e; `TestProbeX2PropertiesDroppedWarningIsRateLimited`; `TestProbeX2UnknownSubscriptionIDDropIsLogged` |
| B link liveness (held) | **bound-01 (held)** (counting reader), peer-03 (stall judged only with read progress and no handler running) | I for bound-01 with C review (held); C for peer-03 (changes decision 31's stall rule) | `TestX1ProbeSlowFrameKeepsTheLinkAlive` + a "header then silence" variant (must still trip); `TestX1ProbeBlockedHandlerIsNotAStalledQuota`; `TestSendPermitWaitIsBoundedAndRecovers`, `TestStalledSendQuotaIsReported` stay green |
| C session resume and quota | sess-100, sess-101 (+ struck sess-02), sess-05, sess-107, sess-110, sess-109 | C for sess-100/101 (quota and replay contract; `CLAUDE.md` "Flow control" and the replay design note change) and sess-109 (subscription registry); I for sess-05, sess-107, sess-110 | `TestX3ReplayHonoursTheNewReceiveMaximum`; `TestX3ReplayAcksDoNotCreditPastTheNewReceiveMaximum` + `TestX1ProbeReceiveMaximumShrinkOnResume`; white-box gated-store test for sess-05 (`saveGatedStore` pattern, `review_round6_test.go:98-115`); white-box ordering test for sess-107 |
| D teardown and write path | bound-04 (ctx into `writeFrame`, `Disconnect`, replay), conc-104 (fail waiters before TLS `Close`, or raw close when not graceful), conc-102 (client-level wait group), err-105 (wrap as `ErrConnectionLost`), conc-103 (log + `MessageHandler` doc) | I for bound-04, conc-104, conc-102; C for err-105 (error values) and conc-103's doc wording (public contract) | `TestX1ProbeDisconnectHonoursCtxWhenBrokerStopsReading`, `…PublishHonoursCtx…`, `…ConnectHonoursCtxDuringReplay`; `TestX3TLSTeardownFailsWaitersPromptly`; `TestX3SecondDisconnectWaitsForTheLoops`; `TestX3PublishOnATornDownLinkReportsConnectionLost`; `TestX3BlockedHandlerDoesNotMultiplyAcrossReconnects` rewritten to "logged and reported by Disconnect" |
| E lifecycle | conc-106 (`ctx.Err()` check after the select) | I | `TestX3NoReconnectAttemptAfterTheRunContextEnds` |
| Later: phase 3 docs/tests | data-50 (`MessageHandler`: `*Message` shared, read-only — C wording), data-52, data-150, peer-06, sess-108, conc-111, conc-113, api-112, test-114 (`lifecycle_test.go:126` to `synctest` with MQ-P0-test-04's rest), the post-merge security line and `CHANGELOG.md` line for peer-50 | I (data-50 C) | — |
| Later: `/v2` ledger | none new; every proposal above is additive | — | — |

API breaks: none. peer-50 adds `protocol.PublishContentError` (no consumer
imports `protocol`); err-105 makes `errors.Is(err, ErrConnectionLost)` true
where a raw `*net.OpError` came back (no consumer branches on either, grep).
Wire behaviour changes (C, `CHANGELOG.md`): peer-50 (PUBACK/PUBREC ≥ 0x80
instead of DISCONNECT 0x81 on v5), sess-100 (replay paced by Receive
Maximum), peer-03 (fewer DISCONNECT 0x80).

Held after this verification: MQ-P2-peer-50 (high), MQ-P2-bound-01 (medium);
MQ-P0-peer-21 superseded by peer-50. Public wording until merge: IDs and
severities only.
