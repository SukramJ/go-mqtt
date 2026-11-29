# Phase 2 pre-merge read — go-mqtt

Published with the phase 2 pull request (held until then in `held/`). Reader: one Opus agent, 2026-11-29, read-only on the
worktree except this file. Diff `origin/main..review/p2`, HEAD `5954ffe`
(not pushed), 23 files, +2677/−148. Checked against
`held/phase-2-verify.md` §1 (peer-50 conditions 1–3) and §5 (groups A–E),
`decisions.md` rows 36–39, `phase-2-X{1,2,3}.md`.

Probes: `/tmp/claude-1000/-home-markus-Dokumente-GitHub/a8e291ff-37d8-4fd2-8648-04e0e927c631/scratchpad/p2/PM-probe/`
(a `git archive review/p2` copy) with `zz_probe_pm_test.go`,
`zz_probe_pm2_test.go`; baseline copy `…/p2/PM-probe-base/` (`origin/main`
+ the same probe and the `r7wRaw` helper); bite copy `…/p2/PM-bite/`
(review/p2 with the quota ceiling clamp removed). All runs
`GOMAXPROCS=1 go test -p 1 -count=1 -run '<name>' .`. Gates not run (the
coordinator runs them).

## Summary

| ID | Severity | One line |
| --- | --- | --- |
| MQ-P2-bound-160 | **medium** | The session replay now runs under DialTimeout: a resumed backlog that takes longer than DialTimeout to cross the link never completes a connect (measured red on the branch, green at `origin/main`) |
| MQ-P2-sess-161 | low | An acknowledgement for an entry still in the replay queue frees a permit nobody held: Receive Maximum + 1 unacknowledged (measured) |
| MQ-P2-sess-162 | low | `replaySession` re-reads the store; a snapshot that disagrees with `applySession`'s count leaves `queued` above the queue length and permits stuck (inferred) |
| MQ-P2-sess-163 | low | A Subscribe whose SUBACK arrived but whose `confirmSubscription` has not run yet is skipped by a reconnect that happens in between; on a clean start the broker then holds no subscription (inferred) |
| MQ-P2-test-164 | low | No test bites the quota ceiling clamp (measured: whole root package green with it removed) |
| MQ-P2-held-165 | low | Held wording: the `refusePublish` doc comment states the mechanism of the held row; the e2e comment names the forwarding broker |
| MQ-P2-test-166 | note | Two condition-1 guards missing (invalid alias on a refused PUBLISH stays 0x94; refused QoS 2 with an existing dedup record gets success PUBREC); the fuzz round-trip never checks the packet returned with a content error |
| MQ-P2-sess-167 | note | Success-PUBREC path (`StoredPublish`→`StoredPubrel`) is not under `settleMu`; a stale read loop can still rewrite a replayed entry (benign) |
| MQ-P2-peer-168 | note | Decision-38 consequence: a broker that withholds acks and sends nothing during the wait is never judged stalled (Server Keep Alive 0, or ping interval ≥ AckTimeout as with KeepAlive 60 s) |
| MQ-P2-conc-169 | note | `teardownLink` now waits on `settleMu`, which the read loop holds across `SessionStore` calls: a blocking custom store blocks Disconnect (under connMu, not ctx-bounded) |

Counts: high 0, medium 1, low 5, note 4. Blocks the PR: bound-160 (a
regression the wave introduces, one-line fix) and held-165 (wording, must
change before the branch is pushed). Everything else can follow in the PR
or in phase 3.

## Findings

### MQ-P2-bound-160 — replay under DialTimeout can never finish on a slow link (medium)

- **Where:** `adapter_tcp.go:707` (`c.replaySession(dialCtx, l)`, also
  `replaySubscriptions`), `:709-713` (abort on `dialCtx.Err()`), doc
  `adapter_tcp.go:109-111`; `writeFrameCtx` uses the ctx deadline as the
  write deadline.
- **Claim:** `dialCtx` carries DialTimeout (default 10 s) and has already
  spent the dial and the CONNACK round trip. A resumed session whose
  on-the-wire share of the backlog (up to Receive Maximum entries, each up
  to the broker's Maximum Packet Size) needs longer than the rest of it to
  cross the link is cut, the stored state is kept, and the next attempt
  replays exactly the same bytes from the start: no connect ever
  completes while the broker reads at that speed. Before the wave each
  frame had its own AckTimeout and the connect completed.
- **Measured:** `TestPMProbeSlowReplayEventuallyConnects`
  (`PM-probe/zz_probe_pm_test.go`): one 4 MiB stored PUBLISH, broker reads
  at ~2 MiB/s, DialTimeout 0.5 s, AckTimeout 5 s: **3/3 attempts fail**
  ("connect aborted during session replay" / i/o timeout), stored=1 after
  each. Same probe at `origin/main` (`PM-probe-base/`): first attempt
  connects (`err=<nil> connected=true`).
- **Reach:** `CleanStart=false` + resumed session + large or many stored
  messages + a link slower than backlog/DialTimeout. None of the eight
  consumers sets `CleanStart=false` (verifier grep) — narrow, but a
  permanent outage when it hits, introduced by this PR.
- **Proposed fix (smallest):** run the replay under the caller's `ctx`,
  not `dialCtx`: each frame keeps its AckTimeout write deadline (a broker
  that stops reading still ends it after AckTimeout per frame, the
  pre-wave bound) and the caller's ctx still cuts it (X1's 200 ms probe
  `TestConnectHonoursCtxDuringReplay` uses a ctx deadline, so it stays
  green). Fix the `DialTimeout` doc back and the `CHANGELOG.md` line
  "`Connect` replays a resumed session within its ctx and `DialTimeout`".
- **Guard:** the probe, lifted (rename without "probe").
- **Break:** no. **Coordinator:** yes (connect contract, CHANGELOG).

### MQ-P2-sess-161 — ack for a queued replay entry over-credits by one (low)

- **Where:** `pump.go:544-563` (`settleOutbound` deletes, then
  `quota.releaseAt` hands off), `adapter_tcp.go:951-963` (`replayNext`:
  an entry no longer stored releases again).
- **Claim:** an entry in `l.replayQueue` holds no permit. A terminal ack
  for it deletes it and calls `releaseAt` (queued−1, handoff); `replayNext`
  then pops that same entry, finds it gone and releases a second time,
  sending the next queued entry. Net: one more PUBLISH in flight than the
  Receive Maximum, per such ack ([MQTT-3.3.4-7]).
- **Measured:** `TestPMProbeAckForQueuedEntryKeepsReceiveMaximum`
  (`PM-probe/zz_probe_pm2_test.go`): RM 1, 3 stored, PUBACK injected for
  id 3 (never re-sent): "2 PUBLISHes unacknowledged on a link whose
  Receive Maximum is 1". Red.
- **Reach:** only a broker that acknowledges an identifier it was not
  sent on this connection; the harm is to that broker (0x93 at worst).
- **Fix:** in `settleOutbound`, when the settled entry is still in
  `l.replayQueue` (read-loop owned, so no lock), remove it there and only
  decrement `quota.queued` (a `quota.dequeue(gen)`), no handoff.
- **Guard:** the probe. **Break:** no. **Coordinator:** yes (quota contract).

### MQ-P2-sess-162 — two store snapshots for one replay (low, inferred)

- **Where:** `adapter_tcp.go:848-850` (`applySession`: `inflightPermits()`
  reads `store.All`, seeds `onWire`/`queued`), `:899-920`
  (`replaySession` reads `store.All` again, `now := len(outbound) − queued`).
- **Claim:** if the second snapshot is shorter (the residual race
  documented in `publishAcked`, `publish.go:190-203`, or a persistent
  store), fewer than `onWire` entries are written while `avail` was seeded
  as if `onWire` were in flight, and `queued` can exceed the queue (the
  extra handoffs then fall through to `avail`). If the first read succeeds
  and the second fails, nothing is written and `queued` stays > 0 with an
  empty queue: zero permits until the stall rule (now conditional, see
  peer-168) closes the link.
- **Fix:** take one snapshot: let `applySession` keep the outbound list it
  counted (on the link or returned) and `replaySession` use it.
- **Guard:** white-box test with a store whose second `All` drops one entry.
- **Break:** no. **Coordinator:** no.

### MQ-P2-sess-163 — SUBACK-then-drop window skips the subscription (low, inferred)

- **Where:** `publish.go:348` (`confirmSubscription` after `requestAck`
  returns), `adapter_tcp.go:1029-1036` (`replaySubscriptions` skips a
  pending registration without `prev`).
- **Claim:** the read loop resolves the waiter on SUBACK; the Subscribe
  goroutine flips `pending` later. A drop and a Lifecycle reconnect in
  between (FlapWindow passed → immediate reconnect) replay without this
  filter; on a clean start (all eight consumers) the broker holds no
  subscription while `Subscribe` returned success. The window is a
  goroutine wake-up against a dial+CONNACK, so rare; before the wave the
  registration was always replayed.
- **Fix:** confirm in the read loop when the SUBACK resolves the waiter
  (carry filter+token in the waiter), or after `confirmSubscription`
  check `c.link.Load() != l` and resubscribe on the current link.
- **Guard:** white-box test that holds the Subscribe goroutine between
  `waitAck` and confirm (hook) across a reconnect.
- **Break:** no. **Coordinator:** yes (subscription registry, sess-109).

### MQ-P2-test-164 — quota ceiling clamp has no biting test (low)

- **Where:** `session.go:355` (`if q.avail < q.ceiling`).
- **Measured:** `PM-bite/` with the clamp replaced by `q.avail++`: the
  whole root package is green (`ok … 26.7s`), incl.
  `TestReplayAcksDoNotCreditPastTheNewReceiveMaximum`. With the paced
  replay the sess-101 test no longer reaches the clamp (handoffs go to
  the queue); the verifier's note that "a clamp of avail alone is not
  enough" is answered by pacing + clamp together, but only the pacing is
  guarded.
- **Fix:** white-box `quota` test: `seed(1, 1, 0)`, two `releaseAt` for
  the generation → `avail == 1`.

### MQ-P2-held-165 — held wording in the diff (low; fix before push)

- `pump.go:307-310` (`refusePublish` doc): "here it would hand one
  publisher the connection every other message shares, and a retained
  message would repeat that on every reconnect" — this is the held row's
  mechanism in a public comment. Reword to behaviour, e.g. "Refusing the
  one message (§5.4.9.2) keeps the connection for every other message."
- `e2e/content_test.go:96`: "Measured against EMQX 5.8, which forwards
  such properties." names the carrier; drop the relative clause until the
  release (or for good).
- Commit subjects/bodies, CHANGELOG lines, test names: behaviour only,
  row IDs only — sound.

### MQ-P2-test-166 — guard gaps around the refusal path (note)

- Condition 1 says an invalid alias on a refused PUBLISH stays fatal
  (0x94); `refusePublish` does it (`pump.go:320-323`) but no test injects
  a content-error PUBLISH with alias 0 or > maximum.
- The `handleInboundQoS2` order (existing dedup record → success PUBREC,
  `pump.go:336-339`) has no test on the refusal path.
- `FuzzPublishDecodeRoundTrip` (`protocol/fuzz_test.go:396-400`) returns
  on any error, so the packet returned with a `*PublishContentError` is
  never checked; add: content error ⇒ `p != nil`, `p.QoS`/`PacketID`
  agree with the header, and the same body decoded non-leniently (V311
  path or a strict cursor) fails. The other oracles stay valid: every
  structural error is still non-lenient (unknown/misplaced/duplicate
  property checks precede `decodeOne`, `properties.go` decode loop;
  lengths and truncation never go through `contentFault`), and the client
  fuzz invariants (alias table non-empty, quota + in-flight = RM, teardown
  complete) hold on the refusal path.

### MQ-P2-sess-167 — success-PUBREC path outside the settle guard (note)

`pump.go:589-591` rewrites `StoredPublish`→`StoredPubrel` on a read loop
that passed its per-frame stop check but may be stale. The new link's
broker PUBREC then takes the "duplicate PUBREC → resend PUBREL" branch,
so the exchange completes; only noted so the sess-05 commit text ("never
after the link's teardown") is not read as covering every store write.

### MQ-P2-peer-168 — stall rule needs bytes during the wait (note)

`publish.go:110`: with decision 38 a wait with no bytes read is never a
stall. At KeepAlive 60 s (go-keba2mqtt, go-mtec2mqtt) pings come every
30 s against AckTimeout 20 s, so detection becomes probabilistic; with
Server Keep Alive 0 it never fires, and the stall rule was also the safety
net for a permit lost on the client side (sess-162). Per decision 38 —
document it on `TCPConfig.AckTimeout` / in the CHANGELOG line ("a broker
that sends nothing during the wait is not judged").

### MQ-P2-conc-169 — teardown waits on store calls (note)

`adapter_tcp.go:1329` takes `l.settleMu`, which `settleOutbound` holds
across `storeContains`/`Delete`. With a `SessionStore` that blocks,
Disconnect (under connMu), the keep-alive teardown and every failed write
wait for it, ctx-unbounded. Only `memStore` ships; say it in the
`SessionStore` doc (methods must not block for long).

## Walked and found sound

- **peer-50 (decision 37, conditions 1–3):** `readString`/`skipString`,
  Content Type, Response Topic, User Property key/value, PFI > 1, topic
  UTF-8/U+0000/wildcard go through `contentFault`; lenient only on V50
  (`publish.go` `c.lenient = v == V50`), propagated into the property
  sub-cursor; the first reason kept, decoding continues, a later
  structural error returns `nil, err`. Refusal: PUBACK/PUBREC 0x80, no
  dedup record, no inbound QoS 2 count, alias registered before refusal,
  alias-only reuse of a refused topic refused (`pump.go:268-278`); 3.1.1
  still closes. `PublishContentError` text carries only the rule. Tests
  cover all content sites incl. > 1024 User Properties and topic cases.
- **Lock order / deadlock:** no write under `settleMu`; `replayNext` runs
  after unlock, so a failed replay write's `teardownLink` takes
  `settleMu` free; nothing nested under `settleMu` takes `connMu`; the
  `signalWaiter` abandoned path releases `ids.mu` after `waitersMu` is
  dropped. `sendLock.lockCtx` never returns holding the lock with an error.
- **`writeFrameCtx` AfterFunc:** stop is always called; a fired callback is
  awaited (`<-poisoned`) before the deadline is reset; Background/
  `WithoutCancel` ctx registers nothing. No goroutine or timer leak.
- **Paced replay ordering:** on-wire and queued entries both in `Seq`
  order, PUBREL legs counted and paced with PUBLISHes ([MQTT-4.6.0-1],
  [-3]); `avail` is 0 while `queued > 0`, so no new Publish overtakes
  (`TestPacedReplayKeepsOrderAheadOfNewTraffic`); publishAcked's
  failure-path releases cannot meet `queued > 0` (a permit of the current
  generation implies the queue drained).
- **Progress counter:** `progressReader` below `bufio`, so only the read
  loop's reads count; a blocked handler or a mid-frame silence still trips
  the watchdog (`TestFrameThatStopsArrivingStillTripsTheWatchdog`).
- **conc-106, conc-102, conc-104, err-105, sess-107, sess-110, bound-50,
  data-51:** as claimed; `trackLoops` goroutine ends with the loops.
