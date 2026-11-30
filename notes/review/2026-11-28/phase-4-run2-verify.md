# Phase 4, run 2 — verifier

- **HEAD:** `5cd21c2` (branch `review/p4`). Verifier IDs `MQ-P4-<theme>-280…299`.
- **Inputs:** `notes/review/2026-11-28/phase-4-run2-R.md`, `held/phase-4-run2-R-held.md`,
  `notes/review/2026-11-28/phase-4-run2-C.md`; the code at the cited lines (`publish.go:155-200`,
  `:108-145`, `:210-280`, `:395-420`; `pump.go:30-90`, `:616-690`, `:975-1020`, `:1075-1100`;
  `session.go:349-505`; `adapter_tcp.go:90-140`, `:370-430`, `:630-648`, `:1100-1125`,
  `:1498-1535`, `:1585-1700`, `:1912-1922`; `breaker.go:60-76`, `:238-250`; `lifecycle.go:40-160`;
  `protocol/errors.go:45-53`, `protocol/reason.go:145-162`; `review_round9c_test.go:20-56`,
  `review_round9i_test.go:26-56`), consumers (`CleanStart`, `AckTimeout`, `MaximumPacketSize`,
  `ReceiveMaximum`, `ErrConnectionRefused`), README "Done", decisions 31/38.
- **Probes (own copies):** `scratchpad/p4/run2-V-probe/` (HEAD archive + R's and C's probe files +
  `zz_probe_v2_test.go`, `zz_probe_v2b_test.go`); candidate fix shapes in
  `scratchpad/p4/run2-V-probe-fix/` (diff `bound201-shape.diff`) and `scratchpad/p4/run2-V-probe-rshape/`.
  All `GOMAXPROCS=1 go test -p 1 -count=1 -run '<name>' .`. Nothing in the repository touched
  besides this file.

## 1. Severity calibration

| Row | Unit's severity | Verifier | Re-measured |
| --- | --- | --- | --- |
| MQ-P4-bound-201 | low | **low (upper edge), confirmed; escalated in effect: reconnect livelock measured** | R probe red; `TestZZV2SlowInboundFrameRecursAfterReconnect` red; `TestZZV2SmallFrameThenSlowFrameIsNotAStall` red |
| MQ-P4-conc-240 | low | **low, confirmed** | `TestProbeC2SupersededStartDisconnectsTheRestart` red (B down, back after 310 ms on its timer; OnConnect 3, OnDisconnect 0) |
| MQ-P4-test-244 | low | **low, confirmed** (reading + C's mutation M6; guard `TestProbeC2SubscribeWiresTheConfirmHook` green unmutated here) | guard green 1/1 at HEAD |
| held MQ-P4-sess-204 | note | **note, confirmed by reading** | not probed (scheduling window) |

### MQ-P4-bound-201 — the calibration in detail

**Re-measured.** `TestZZR2SlowInboundFrameIsNotAStall` (R's probe, copied): red at HEAD,
`send_quota_stalled`, DISCONNECT while the PUBACK sits behind a 4.5 kB frame trickled over
~900 ms (AckTimeout 600 ms).

**What happens after (measured, new).** `TestZZV2SlowInboundFrameRecursAfterReconnect`
(`run2-V-probe/zz_probe_v2_test.go`): the mock broker behaves as a broker does for an
unacknowledged inbound QoS 1 message of a persistent session (or a retained message on
resubscribe): it re-sends the same large frame on every connection, trickled slower than
AckTimeout, then the PUBACKs. A `Lifecycle` (backoff 50 ms, flap detection off) and three
goroutines publishing QoS 1 with Receive Maximum 1. In 5 s: **9 connections, 8 client
DISCONNECTs, the large message acknowledged 0 times, client PUBLISHes acknowledged 0 times.**
Each connection is cut mid-frame by the stall verdict, so the message that holds the PUBACKs
back is re-sent on the next connection and cut again: a reconnect livelock with zero
throughput, not a single spurious reconnect. With `FlapWindow` at its default the loop slows
to `MaxBackoff` but does not end. No data is lost (the store keeps the PUBLISHes; the broker
keeps its message).

**Reach (inferred).** Needs all of: (1) one inbound frame whose transmission takes longer than
AckTimeout — at the defaults (20 s, MaximumPacketSize 1 MiB, `adapter_tcp.go:27`, `:95-100`)
below ~52 kB/s (~420 kbit/s) for a 1 MiB frame, ~5 kB/s for 100 kB; (2) the send quota exhausted
while it arrives (Receive Maximum, or MaxInflight on 3.1.1) by QoS 1/2 publishes; (3) for the
livelock, the frame recurring on reconnect (persistent session or a retained message).
Consumers: all eight set `CleanStart: true` (e.g. `go-unifi2mqtt/cmd/unifi2mqtt/main.go:291`,
`openccu-loom/cmd/openccu-loom/daemon_north.go:538`), none sets AckTimeout or
MaximumPacketSize, payloads are small JSON: no consumer reach. A hostile broker gains nothing
(it can close the connection itself).

**Why low and not medium.** On a link where one frame takes longer than AckTimeout every
acknowledgement queued behind it already exceeds AckTimeout, so every Publish waiting on one
returns `ErrAckTimeout` with or without the stall rule; the deployment is already outside
AckTimeout's working envelope and AckTimeout is the documented knob that restores it (the stall
rule scales with it). The rule turns "degraded" into "livelock", which is why the row sits at the
upper edge of low and should be fixed in this wave — but its reach is a misconfiguration-adjacent
slow-link case with no consumer instance. Not a regression of a run-1 fix: R's probe is red at
`0d6a5b9` as well (R, measured), the bound-180 fix only widened who sees the verdict.
If the owner weighs general-purpose slow links with persistent sessions as real reach, the same
evidence reads medium; the practical consequence (fix now, narrow run 3, section 4) is the same.

### MQ-P4-conc-240 — calibration

Re-measured as C reports. Reach: no consumer restarts a `Lifecycle` (run-1 conc-144 reach
unchanged); the effect is a transient disconnect of B's session healed by B's own loop
(310 ms = `InitialBackoff`), plus an extra `OnConnect` run. Low because the fix's
`CHANGELOG.md:364-367` line is false for this path and the clause `|| l.runs != mine` has no guard
(C's M5). Not medium.

### MQ-P4-test-244 — calibration

A missing guard for a low-reach fix (sess-141 is low). Low.

### held MQ-P4-sess-204 — check

Confirmed by reading: `handlePubrec` checks `storeContains(id, StoredPublish)` at `pump.go:644`
outside `settleMu`; the rewrite inside `underLink` (`pump.go:663-672`) is unconditional; the
`PacketTooLarge` cleanup in `publishAcked` (`publish.go:258-272`) deletes the entry, frees the
identifier and the permit without `settleMu`. The interleaving R describes exists. It needs a
broker that acknowledges an identifier it never received inside a few-instruction window, and its
effects (a false "delivered", one permit over the broker's own limit) are ones a hostile broker
has anyway (decision 6). **Note, held stays correct** (broker-triggered, unfixed). R's fix (re-check
inside the closure, skip the PUBREL then) is the right shape and one line.

## 2. Sample of the notes

| Row | Verdict | Evidence |
| --- | --- | --- |
| MQ-P4-sess-202 (R) = MQ-P4-sess-246 (C) | **confirmed, note; duplicate — keep sess-202, close sess-246 as its duplicate** | `adapter_tcp.go:1503-1508` deletes the waiter under `waitersMu`, `:1526-1528` runs `onSuccess` after release; `replaySubscriptions` skips a pending filter with nil `prev` (`:1116-1123`). Lock check for the fix: every `subsMu` section (`adapter_tcp.go:1589-1700`, `pump.go:872`) is a leaf that takes no other lock, so `waitersMu → subsMu` adds no cycle. Window = a full teardown + reconnect while the read loop is preempted between two statements: note. |
| MQ-P4-api-242 | **confirmed, note** | `publish.go:60-67` refuses QoS above `MaximumQoS` and retain without `RetainAvailable`; `PublishSize` (`:121-141`) calls only `publishArgs`. C's probe re-run: `PublishSize = 9, nil`; `Publish` = protocol violation. The doc's "invalid arguments" can be read as excluding broker limits, but "exactly when" plus "the error Publish would return" overstate. Doc fix. |
| MQ-P4-api-243 | **confirmed, note** (by reading) | `breaker.go:243-247`: `start` is taken after `transition()` (synchronous `OnStateChange`), and spans the whole `b.pub.Publish` (permit wait `publish.go:168`, write lock). Consistent behaviour, doc names only the ack round trip. Doc fix. |
| MQ-P4-api-249 | **confirmed, note** | `ErrConnectionRefused` is wrapped only by the deprecated `V3ConnackError` (`protocol/reason.go:148-161`, `protocol/errors.go:49-51`), not deprecated itself; 0 consumer references. `url.Parse("broker:1883")` gives scheme `broker`, empty host → `adapter_tcp.go:643-645` "no host" before `dial`'s `unsupported scheme` (`:1918`). Error text only, still `ErrBadBrokerURL`. |
| MQ-P4-conf-203 | confirmed by reading, note | `protocolError` writes DISCONNECT, releases `sendMu`, then tears down; other writers can interleave. Effect nil in practice. |
| MQ-P4-conc-241 | confirmed (C's probe re-run: `already connected`), note | comment `lifecycle.go:220-224` vs behaviour `:248-258`. |

## 3. New rows from the verifier

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P4-test-280 | note | open | The guard set R proposes for bound-201 does not reject R's own fix shape's gap: a small complete frame after the quota's last progress, then the slow frame, still yields a stall verdict under "frame completed since + loop not busy" (`TestZZV2SmallFrameThenSlowFrameIsNotAStall` red under the R shape in `run2-V-probe-rshape/`). The fix wave must take the v2b variant and the recurrence probe as guards. |

No new high, no new medium.

## 4. Convergence verdict

Run 2 yields **no new confirmed high or medium** (R: 0H 0M; C: 0H 0M; verifier: 0H 0M, every
low confirmed at low, bound-201 at the upper edge). No regression of a run-1 fix to medium:
conc-240 regresses MQ-P4-conc-144 on one path at low; test-244 is a missing guard for
MQ-P4-sess-141. By README "Done" ("a convergence run over the then-current HEAD yields no new
high or medium") **phase 4 converges on run 2.** Condition: the bound-201 fix changes the stall
verdict (flow control, decision 31/38), the code class that produced bound-105, bound-180 and now
bound-201 — so its fix wave needs a narrow run 3 over the fix delta (section 6, Q2), not a new
full-cut run.

## 5. Fix proposals

### bound-201 — judging R's proposal and the minimal safe shape

R: stamp `frameAt` when `ReadFrame` returns and mark the loop busy across `handleFrame`; verdict
`stalled && frameAt > since && !busy`. It fixes the single-trickle case and the recurrence probe
(both green under the R shape), and variant (a). It **does not** fix a frame boundary that falls
after `since` followed by a slow frame (a SUBACK or a small PUBLISH, then the large retained
message: the realistic resubscribe order) — `TestZZV2SmallFrameThenSlowFrameIsNotAStall` red
under the R shape.

Minimal safe shape (measured): judge only when **the read loop sits at a frame boundary on an
empty pipe** and has completed a frame since the quota's last progress — i.e. the broker had the
chance to put an acknowledgement on the wire and the wire is drained:

- `link.waitAt` (monotonic time the read loop entered `ReadFrame` with `l.r.Buffered() == 0`,
  zero otherwise) and `link.frameAt` (when `ReadFrame` last returned a frame), both stored by the
  read loop around `protocol.ReadFrame` (`pump.go:46`);
- `publish.go:177`: `w := l.waitAt.Load(); stalled := stall.stalled && l.frameAt.Load() > stall.since && w != 0 && !l.readSince(w)`.

`waitAt != 0` implies no handler runs, no ack write is blocked and no `replayNext` runs (the loop
is in `ReadFrame`), so it subsumes the `handlerSince` clause and R's variant (a); `!readSince(w)`
excludes a frame that is mid-arrival. Candidate in `scratchpad/p4/run2-V-probe-fix/`
(`bound201-shape.diff`, 3 files, ~12 lines): all three probes green; existing guards green —
`TestStallRuleHoldsForShortCallerDeadlines` (withholding broker still closed),
`TestBlockedHandler*`, `TestQuotaStall*`, `TestStalledSendQuotaIsReported`, and the
`KeepAlive|Ping|Quota|ReceiveMaximum|Inflight|Watchdog` subset; `-race` clean on the stall set.
Refinement for the implementation: compare the byte counter, not the clock, for "nothing read
since the wait began" (store `read.n` at wait start), so a coarse monotonic clock cannot equate a
byte that arrived after the stamp with the stamp. Residual (accept, document): a backlog of many
complete frames longer than AckTimeout can still be judged in a momentary gap between frames;
that is the heuristic's inherent limit (an ack sent behind a long backlog is indistinguishable
from a withheld one), and the doc should say AckTimeout must exceed the time the downlink needs
for the largest burst. Variant (b) (a granted PUBLISH still waiting for `sendMu`): correct the
doc sentence `session.go:409-411` ("held by an exchange granted at least limit ago") rather than
add a stamp; the write deadline already bounds each outbound frame by AckTimeout. Also amend the
`AckTimeout` doc (`adapter_tcp.go:121-131`) and decision 38's wording ("judged only while the read
loop waits at a frame boundary with nothing pending, having read a frame since the last
progress"). **Coordinator** (flow control, decision 38). Break: no.

### Groups

| Group | Rows | Smallest fix |
| --- | --- | --- |
| **Coordinator** (flow control, session, public doc) | bound-201 (+ test-280 guards) | shape above, three probes as tests, doc + decision 38 amendment |
| | held sess-204 | re-check `storeContains(id, StoredPublish)` inside the `underLink` closure, skip the PUBREL if gone; publish only with the fix |
| | sess-202 (= sess-246) | run `onSuccess` under `waitersMu` before the delete; lock-order comment gains `waitersMu → subsMu`; soften nothing in `CHANGELOG.md` then |
| | api-242, api-243 | doc wording as C proposes |
| | api-249 (deprecation half) | `Deprecated:` paragraph on `ErrConnectionRefused` (decision 46 style) |
| **Implementer** (tests, lifecycle internals, docs, error text) | conc-240 | split the check: `runs != mine` → return `ErrLifecycleStopped`, touch neither connector nor `loopDone`; `!started && runs == mine` → Disconnect as today; C's probe + gated variant as guards; correct `CHANGELOG.md:364-367` |
| | test-244 | lift `TestProbeC2SubscribeWiresTheConfirmHook` |
| | test-247, test-248 | two cases; widen the margin (limit 200 ms) |
| | api-249 (message half) | check the scheme before the host |
| | conc-241 | reword the comment (no adoption); adoption would be a coordinator behaviour change, not needed |
| **Accept** | conf-203 | note, effect nil (the broker closes on the first DISCONNECT); a `disconnectSent` gate in the write path costs more risk than it removes |
| | MQ-P4-wire-104 (carried) | unchanged, stays accepted |

## 6. Owner questions (wizard, recommendation first)

1. **Fix scope for run 2's rows.**
   (a) *Recommended:* fix all confirmed rows (3 lows, held note, notes in the coordinator and
   implementer groups) in this phase-4 PR, accept conf-203 and wire-104 — the review ends with one
   PR and every row closed. (b) Lows and held only, notes to the register as accepted. (c) Accept
   bound-201 as documented (AckTimeout doc), fix the rest.
2. **Run 3 after these fixes?**
   (a) *Recommended:* yes, narrow — one unit + verifier over the fix delta only (stall verdict,
   read-loop stamps, `handlePubrec` re-check, `signalWaiter` order), because the fixes touch flow
   control and session code, the class that produced bound-105/180/201. (b) No run 3; the premerge
   verifier checks the delta. (c) Full-cut run 3.
3. **bound-201 fix shape.** (a) *Recommended:* frame boundary + empty-pipe wait (verifier shape,
   measured). (b) R's frame-boundary + loop-busy (fails the small-then-slow variant). (c) Doc only.
4. **conc-241.** (a) *Recommended:* reword the comment, no adoption. (b) Adopt a connected client
   in `Start` (behaviour change).
