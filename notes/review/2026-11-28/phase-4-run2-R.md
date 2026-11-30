# Phase 4, run 2 — unit R (peer side)

## 1. Header

- **Unit:** R (peer side). IDs `MQ-P4-<theme>-201…239`.
- **HEAD:** `5cd21c2` (branch `review/p4`).
- **Read whole:** the run-1 fix wave `git diff 0d6a5b9 5cd21c2` (code files, ~1180 diff lines) first;
  `pump.go` (1143), `session.go` quota half (`:300-559`), `tls_config.go`, `adapter_tcp.go` in the
  parts the wave and the brief name (link, Connect `:618-830`, `applySession`/`replaySession`/
  `replayNext`/`dropUncarriable` `:880-1100`, `replaySubscriptions`, `writeFrameCtx`, waiters and
  subscription registry `:1440-1700`, `dial`/`brokerURLError` `:1910-2018`); `publish.go`
  (`Publish`, `publishArgs`, `PublishSize`, `publishAcked`, `Subscribe`, `requestAck`);
  `protocol/` delta since `416f9f0` (lenient content cursor, Topic Alias sentinel, `AckPacket.Encode`).
  Run-1 R report, run-1 verifier report, decisions 44–48, `CLAUDE.md`.
- **Probed (measured):** `scratchpad/p4/run2-R-probe/` (HEAD archive + `zz_probe_r2_test.go`),
  `GOMAXPROCS=1 go test -p 1 -count=1 -run '<name>' .`. The same probe was run against the pre-wave
  baseline in `scratchpad/p4/run2-R-probe-base/` (`0d6a5b9` archive). `net/url` forms checked with a
  throw-away program in `scratchpad/p4/run2-R-urltest/`. The run-1 regression tests for the rows of
  this unit (`TestReplayedPubrelsAreNotPacedByReceiveMaximum`, `TestPubrecForQueuedEntryDoesNotOvercommit`,
  `TestStalePubrecRewriteDoesNotReachTheNewSession`, `TestUnderLinkSkipsAStoppedLink`,
  `TestSubackConfirmsBeforeTheWaiterWakes`, `TestStallRuleHoldsForShortCallerDeadlines`,
  `TestBlockedHandler*`) run green at HEAD.
- No repository file touched besides this report (and the held file).

## 2. Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P4-bound-201 | low | open | The stall rule closes the link of a healthy broker whose PUBACK is queued behind a slowly arriving inbound frame: "bytes read since the last progress" is not "acknowledgements could have been read" (pre-existing since decision 38, not a run-1 regression) |
| MQ-P4-sess-202 | note | open | Residual of the sess-141 fix: a preemption between the waiter's removal and `onSuccess` still lets a reconnect skip the pending filter (inferred) |
| MQ-P4-conf-203 | note | open | Nothing stops a frame (a second DISCONNECT from a concurrent stall waiter, an ack, a PINGREQ) after `protocolError`'s DISCONNECT and before the teardown; [MQTT-3.14.4-1] (inferred, pre-existing) |
| held: MQ-P4-sess-204 | note | held | — |

No high, no medium. No regression of a run-1 fix found.

## 3. Findings

### MQ-P4-bound-201 — a slowly arriving inbound frame is read as a withholding broker

- **Where:** `publish.go:177` (`stalled := stall.stalled && l.readSince(stall.since) && l.handlerSince.Load() == 0`),
  `pump.go:990-996` (`progressReader` stamps `read.at` on every byte read, below `bufio`, i.e. mid-frame),
  `pump.go:1018-1020` (`readSince`), `session.go:404-418` (doc: "Every permit is then held by an
  exchange whose terminal acknowledgement has been outstanding for at least limit"),
  comment `publish.go:169-176`, `TCPConfig.AckTimeout` doc `adapter_tcp.go:121-131`.
- **Claim:** The guard is meant to judge a stall only when acknowledgements could have been read
  (decision 38: "only while the read loop makes progress and no handler runs"). Byte progress inside
  one frame is not that: an acknowledgement sent after a large frame sits behind it in the stream
  while the frame trickles in. The keep-alive watchdog treats exactly these bytes as liveness
  ("a large frame on a slow link holds the PINGRESPs behind it", `pump.go:1084-1090`); the stall
  rule treats them as proof that the broker withholds.
- **Failure path:** Receive Maximum (or MaxInflight) exhausted at T0; the broker sends a large
  inbound PUBLISH that takes longer than `AckTimeout` to arrive, then the PUBACK. A permit waiter
  ending at T0+AckTimeout (on AckTimeout or, since bound-180's fix, on any shorter ctx) gets a stall
  verdict, bytes were read since T0, no handler runs → `mqtt.tcp.send_quota_stalled`, DISCONNECT
  0x80, reconnect and DUP replay. No loss; a spurious reconnect, repeatable while the large frame
  recurs (a large retained message redelivered on each resubscribe can feed it again).
- **Inferred variants (same root):** (a) the read loop read a frame after T0 and is now blocked in a
  write (`sendAck` waiting for `sendMu` behind a slow outbound write, `replayNext`) — the case the
  comment at `publish.go:169-176` names as excluded is excluded only when nothing was read since the
  last progress; (b) the permit last granted at T0 belongs to a Publish still waiting for `sendMu`,
  so its PUBLISH is not on the wire — the doc sentence at `session.go:410` is then false.
- **Measured:** `TestZZR2SlowInboundFrameIsNotAStall` (`scratchpad/p4/run2-R-probe/zz_probe_r2_test.go`):
  hand-rolled broker, RM 1, AckTimeout 600 ms, a 4.5 kB PUBLISH trickled over ~900 ms before the
  PUBACK: red — `WARN mqtt.tcp.send_quota_stalled`, "the client sent DISCONNECT (stall verdict)
  while the broker's PUBACK was queued behind a slowly arriving inbound frame (PUBACK sent: false)".
  Same probe at `0d6a5b9`: red as well — pre-existing since decision 38, not introduced by the
  bound-180 fix (which widened only *who* sees the verdict).
- **Reach / severity:** needs a frame slower than `AckTimeout` (default 20 s) on a full quota, i.e.
  a slow downlink with large payloads; the consumers' payloads are small. A hostile broker gains
  nothing (it can close the connection itself). Low.
- **Proposed fix (smallest):** judge on frame boundaries, not bytes: the read loop stamps
  `l.read.frameAt = monoNow()` after `ReadFrame` returns a frame (`pump.go:46`) and marks itself busy
  for the whole `handleFrame` (a `loopBusySince` beside `handlerSince`, which the watchdog keeps for
  its log); the verdict becomes `stall.stalled && frameAt > stall.since && loopBusySince == 0`.
  A withholding broker still completes PINGRESP frames and is still judged; the trickle case and
  variant (a) are not. Variant (b): correct the doc sentence, or stamp `progressAt` when the PUBLISH
  of a granted permit hits the wire.
- **Guard:** the probe (green after the fix); `TestStallRuleHoldsForShortCallerDeadlines` and
  `TestBlockedHandler*` must stay green.
- **Break:** no. **Needs coordinator:** yes (flow-control behaviour, decision 38 wording).

### MQ-P4-sess-202 — residual window of the sess-141 fix

- **Where:** `adapter_tcp.go:1502-1532` (`signalWaiter`: the waiter is deleted under `waitersMu` at
  `:1506`, the lock is released, `onSuccess` runs at `:1527`), `adapter_tcp.go:1116-1123`
  (`replaySubscriptions` skips a pending filter whose `prev` is nil).
- **Claim:** The fix moved the confirmation from the Subscribe goroutine to the read loop, which
  shrinks the window to the few instructions between the delete and `onSuccess`. A teardown plus a
  clean reconnect that runs there (the read loop preempted, no lock held) finds the waiter already
  gone (`failAllWaiters` does not fail it, Subscribe returns success) and the filter still pending
  (resubscribe skipped): the new session has no subscription for a filter the caller was told is
  subscribed.
- **Measured/inferred:** inferred; no hook stops the read loop between the two points. Same calibration
  as run 1's sess-103 (preemption window, note).
- **Proposed fix:** run `onSuccess` before the waiter leaves the table (under `waitersMu`; `subsMu`
  is a leaf and never held while `waitersMu` is taken — `replaySubscriptions` releases it before
  `registerWaiter`, `adapter_tcp.go:1106-1110`), or let `teardownLink` take `subsMu`… the first is
  one line. Document the new edge `waitersMu → subsMu` in the lock-order comment (`adapter_tcp.go:402-425`).
- **Break:** no. **Needs coordinator:** no (lock-order comment changes).

### MQ-P4-conf-203 — packets after the client's DISCONNECT

- **Where:** `pump.go:774-780` (`protocolError`: `writeFrame(DISCONNECT)` releases `sendMu`, then
  `teardownLink`); callers on the read loop, the keep-alive loop and — since decision 31 — every
  Publish goroutine whose permit wait ends stalled (`publish.go:177-182`).
- **Claim:** Between the DISCONNECT write and `close(l.stop)` any other writer may put a frame on
  the connection: a PINGREQ, an ack from the read loop, a QoS 0 Publish, or a second DISCONNECT from
  another stall waiter that got its verdict before `quota.fail` ran (several waiters ending at once
  each call `protocolError` on the same link).
- **Reference:** 5.0 §3.14.4 (`spec/mqtt-v5.0-os.txt:6074-6075`): after sending a DISCONNECT the
  sender "MUST NOT send any more MQTT Control Packets on that Network Connection [MQTT-3.14.4-1]".
- **Measured/inferred:** inferred. A probe with 16 concurrent short-deadline waiters on a stalled
  quota stayed green 3/3 — the mock stops reading at the first DISCONNECT, so it cannot observe
  the second one; not evidence of absence. Effect nil in practice (the broker closes on DISCONNECT).
- **Proposed fix:** a per-link `disconnectSent` flag set under `sendMu` when a DISCONNECT is encoded;
  `writeFrameCtx` returns `ErrConnectionLost` for any frame after it. Note only.
- **Break:** no. **Needs coordinator:** no.

### held: MQ-P4-sess-204 (note) — see `held/phase-4-run2-R-held.md`.

## 4. Read and found sound

- **Quota stall clock** (`session.go:304-559`): `progressAt` moves on grant (`:447`), release
  (`:393`, also when the permit passes to a queued replay entry, so paced replay is never stale),
  `seed` (`:498`) and `requeue` (`:515`); `unqueue` does not, which is right (it changes no
  waiter-visible count). The verdict reads `failed`/`avail`/age under `q.mu`. Several waiters: the
  first verdict's `protocolError` → `teardownLink` → `quota.fail`, after which every later verdict is
  `{}` (`failed`); a waiter parked across a reconnect returns `ErrConnectionLost` on the broadcast,
  and the reseed resets the clock. `readSince` across links: Connect reads the CONNACK through the
  link's own meter (`adapter_tcp.go:690-692`) *before* `applySession` seeds (`:757`), so a fresh link
  never inherits a stale "read since"; the meter is per link, the clock per client, both on the
  monotonic `monoNow`. `handlerSince` (wall clock) is only compared with zero. A busy healthy quota
  (permits cycling) cannot be judged: any release or grant resets the age.
- **`link.permitless`** (`adapter_tcp.go:374-380`, `:984-1005`; `pump.go:601-610`, `:663-672`): filled
  by `replaySession` before the loops start (`:778` precedes `go c.readLoop` `:818`), then read-loop
  only. The only remover of a `StoredPubrel` is `settleOutbound` (and `store.Reset` on a new link),
  so a permitless id is cleared exactly by its PUBCOMP (any code, `pump.go:520-537`); the identifier
  stays allocated until then, so no new exchange can reuse it and inherit the mark. A duplicate PUBREC
  for it only re-sends the PUBREL (`:676-680`); a PUBACK for it finds no `StoredPublish` (unknown id);
  a PUBREC error code for it hits the duplicate branch. `replayQueue` now holds only PUBLISHes, the
  `unqueueReplay(id, StoredPubrel)` arm is inert but harmless. 3.1.1: same accounting against
  `MaxInflight`. Teardown mid-replay: the link is discarded with its map.
- **`underLink`** (`pump.go:620-634`): `settleMu` → store / `quota.mu` (via `unqueue`) only; no write,
  no `sendMu`, no `waitersMu`; `teardownLink` takes `settleMu` only around `close(stop)` and is never
  called under it. The read loop exits (`return false`) when the guard refuses. No deadlock path.
- **`waiter.onSuccess`** (`adapter_tcp.go:1502-1532`): runs on the read loop with no lock held,
  after the class check and the abandoned check, only for success codes; `confirmSubscription` takes
  `subsMu` as a leaf; `dispatch` holds `subsMu.RLock` only while copying handlers. A Publish-class
  signal under `settleMu` never reaches a SUBACK waiter's hook (class mismatch returns first). The
  abandoned path skips the hook; the caller has already rolled back.
- **Topic Alias sentinel:** only `readPropUint16` for 0x23 wraps `ErrTopicAliasInvalid`
  (`protocol/properties.go:542`); `handlePublish` checks it after the content-error branch, which an
  alias-0 error cannot take (`pump.go:258-272`); alias above the maximum / unknown keep 0x94 / 0x82.
- **`AckPacket.Encode` rename:** no production caller of `EncodeAck` remains; `EncodeAck` delegates;
  no consumer references it.
- **BrokerURL refusal** (`adapter_tcp.go:633-645`), checked with `net/url`: `tcp://[::1]`,
  `tcp://[::1]:1883`, `tcp://[fe80::1%25eth0]:1883` accepted with the right host; `mqtts://host`
  dials 8883; `broker.local:1883` (scheme "broker.local"), `localhost`, `tcp://:1883`, `tcp:///path`,
  `tcp:host:1883` → "no host"; `tcp://@host` and `tcp://user@` → userinfo refused; `tcp://::1` parses
  as host ":" port "1" and fails at the dial (an error, not a wrong target); percent-encoded hosts
  (`%5B`, `%2E`) fail in `url.Parse`. Neither new error carries the URL; the parse-error path still
  redacts on "@" (`:1992-1997`).
- **`PublishSize`** builds the packet exactly as `Publish` does (same `publishArgs`, same
  `buildPublishProps`); DUP and retain do not change the size, so `dropUncarriable`'s check agrees.
- **`readMeter`** replaces the nil-able counter: every link gets one from `newLink`
  (`adapter_tcp.go:495`), Connect swaps in the CONNACK meter; `closeSocket`'s dead nil branch is gone.
- `tls_config.go`: unchanged in substance; no observation.

## 5. Carried rows

| Row | Disposition |
| --- | --- |
| MQ-P4-sess-101 (low) | **Fixed, verified.** `replaySession` writes every stored PUBREL and marks it permitless; `inflightPermits` counts PUBLISHes only. `TestReplayedPubrelsAreNotPacedByReceiveMaximum` green. |
| MQ-P4-sess-102 (note) | **Fixed, verified.** `handlePubrec` unqueues and marks permitless under `underLink`. `TestPubrecForQueuedEntryDoesNotOvercommit` green. |
| MQ-P4-sess-103 (note), MQ-P2-sess-167 (note) | **Fixed, verified** (`underLink` at the three inbound sites and the PUBREC rewrite). `TestStalePubrecRewriteDoesNotReachTheNewSession`, `TestUnderLinkSkipsAStoppedLink` green. One residual for a hostile broker: held sess-204. |
| MQ-P4-wire-104 (note) | Unchanged at HEAD (`DecodeAck` still accepts any reason byte); no new evidence; stays an accepted note. |
| MQ-P4-test-105 (note) | **Done:** `closeSocket` nil branch removed, `readProgress` reads the always-present `readMeter`. |
| MQ-P4-sess-141 (low, unit C) | Fix sound in shape; residual window → MQ-P4-sess-202 (note). |
| MQ-P4-bound-180 (held) | Fix present (`stallVerdict` on the quota clock); not re-described here. Its widening of who sees the verdict does not create bound-201, which is red at `0d6a5b9` too. |

---

## Appendix: held material (published with the phase-4 pull request)

### Phase 4, run 2 — unit R — held

## MQ-P4-sess-204 (note) — the PUBREC rewrite does not re-check the stored PUBLISH under the guard

- **Where:** `pump.go:642-686` (`handlePubrec`: `storeContains(id, StoredPublish)` at `:644` outside
  `l.settleMu`; inside `underLink` at `:663-672` the `Save(StoredPubrel)` / `Delete(StoredPublish)`
  run unconditionally); `publish.go:221-275` (`publishAcked`: on a write error that does not tear the
  link down — `*PacketTooLargeError`, `adapter_tcp.go:1309-1312` — the goroutine deletes the
  `StoredPublish`, frees the identifier and the permit, `publish.go:270-272`, without `settleMu`).
- **Claim:** A broker that sends a success PUBREC for an identifier the client stored but never
  sent (the oversized PUBLISH between `Save` at `publish.go:218` and the delete) can, when the
  publish goroutine's delete lands between the read loop's check and its guarded rewrite, leave a
  phantom `(id, StoredPubrel)` whose identifier and permit were already released. The client sends
  a PUBREL; a later Publish may take the same identifier (the store keys by `(id, kind)`, so both
  entries coexist); the broker's PUBCOMP then settles the phantom, resolves the *new* QoS 1/2
  Publish's waiter as delivered, frees its identifier while its `StoredPublish` remains, and credits
  a permit the phantom never held (one over the Receive Maximum).
- **Reach:** needs a hostile broker that guesses an identifier it never received, and a
  scheduling window of a few instructions; the outcomes (a false "delivered", one extra permit) are
  ones a hostile broker already has by acknowledging anything it likes (decision 6), and the
  over-commit only breaks the broker's own limit. Inferred, not measured. Note.
- **Proposed fix:** inside the `underLink` closure, `if !c.storeContains(id, StoredPublish) { return }`
  before the rewrite (and skip the PUBREL then), i.e. re-check under `settleMu`; and take the
  write-error cleanup in `publishAcked` under the same guard (`c.underLink(l, …)` with the
  generation check inside), which also narrows the accepted residual race described at
  `publish.go:258-270`.
- **Guard:** a gated store holding `Delete(StoredPublish)` of the PacketTooLarge path while an
  injected PUBREC for that id is read; want no `StoredPubrel` left behind.
- **Break:** no. **Needs coordinator:** no (session code).
