# Phase 4, run 1 — unit R (peer side)

## 1. Header

- **Unit:** R = phase-1 units P + S with the delta since `416f9f0`.
- **HEAD:** `0d6a5b9` (branch `review/p4`).
- **Read whole:** `adapter_tcp.go` (1962 lines), `pump.go` (1088), `tls_config.go`,
  `protocol/wire.go`, `protocol/publish.go`, `protocol/errors.go`, `protocol/properties.go`
  (decode half and the allow/value tables), `protocol/topic.go`, the decoders of
  `protocol/connect.go` and `protocol/subscribe.go`. Read in part for the accounting:
  `session.go:290-513` (quota), `publish.go:100-265` (`publishAcked`). Registers 0–3,
  decisions 4, 6, 21–43, `CLAUDE.md` lock order and behaviour contracts.
- **Probed (measured):** three probe tests in
  `scratchpad/p4/R-probe/zz_probe_r_test.go`, run with
  `GOMAXPROCS=1 go test -p 1 -count=1 -run 'TestZZR' .` — all three red at HEAD
  (outputs quoted per finding).
- **Not done:** the API/ledger pass (unit C). No repo files touched besides this report.

## 2. Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P4-sess-101 | low | open | Paced replay (sess-100 fix) queues stored PUBRELs behind the Receive Maximum; [MQTT-3.3.4-8] forbids delaying any non-PUBLISH packet for the quota |
| MQ-P4-sess-102 | note | open | A success PUBREC for a still-queued replay entry turns it into a PUBREL whose PUBCOMP releases a permit it never held; the handoff puts RM+1 PUBLISHes on the wire |
| MQ-P4-sess-103 | note | open | Same class as MQ-P2-sess-167 on the inbound side: StoredInboundID save/delete after a non-atomic stop check can land in a reset session (inferred) |
| MQ-P4-wire-104 | note | open | `DecodeAck` / v5 `DecodeConnack` accept any reason byte while `DecodeSuback` / `DecodeUnsuback` validate theirs |
| MQ-P4-test-105 | note | open | Carried nil branches: `closeSocket`'s is dead; `readProgress`'s only serves test-built links |

No high, no medium. Nothing held.

## 3. Findings

### MQ-P4-sess-101 — stored PUBRELs are paced by the Receive Maximum

- **Where:** `adapter_tcp.go:913-925` (`inflightPermits` counts `StoredPubrel` as a permit),
  `:890-892` (`seed`), `:946-955` (`replaySession` puts PUBLISH *and* PUBREL entries into one
  `outbound` list and queues everything past the ceiling), `:994-1006` (`replayNext`).
- **Claim:** On a resumed MQTT 5.0 session with more stored outbound entries than the new
  Receive Maximum, stored PUBRELs past the ceiling are held in `link.replayQueue` and sent only
  as PUBACK/PUBCOMPs come back.
- **Reference:** 5.0 §3.3.4 [MQTT-3.3.4-8] (spec txt `:4042-4045`): "The Client MUST NOT delay
  the sending of any packets other than PUBLISH packets due to having sent Receive Maximum
  PUBLISH packets without receiving acknowledgements for them". §4.9 (`:6856-6859`): the quota is
  decremented by a PUBLISH at QoS>0 sent on *this* connection; a PUBREL re-sent for a PUBLISH of
  an earlier connection is not one. The phase-2 proposal (`phase-2-X3.md:80`) said "replay the
  stored PUBRELs and at most `quotaSize` stored PUBLISHes"; the fix `4804a80` queued both.
- **Failure path:** RM N, QoS 2 exchanges in PUBREL state (PUBCOMP lost) → reconnect, broker
  resumes with Receive Maximum M < their number → only M go out; each further PUBREL waits for
  an earlier exchange's terminal ack, and new QoS>0 Publishes wait behind them too. No loss, no
  hang while the broker answers; completion delayed, and a broker that withholds the first
  PUBCOMP keeps the rest unsent until the stall rule or a reconnect.
- **Measured:** `TestZZRReplayedPubrelsAreNotPacedByReceiveMaximum` — 2 stored PUBRELs, new RM 1:
  "resumed session re-sent 1 of 2 stored PUBRELs; [MQTT-3.3.4-8] forbids delaying a PUBREL for
  the send quota". Red.
- **3.1.1:** the ceiling there is the client's own `MaxInflight`; no spec statement is broken,
  but the same fix should apply for one behaviour.
- **Proposed fix (smallest):** in `replaySession`, write every `StoredPubrel` at once and queue
  only `StoredPublish` entries past the ceiling; a replayed PUBREL holds no permit on the new
  connection, so seed `inflight` from the StoredPublish entries replayed now and mark replayed
  PUBREL identifiers on the link (e.g. `link.permitless map[uint16]struct{}`, read loop only) so
  their PUBCOMP in `settleOutbound` (`pump.go:589-595`) frees no permit. Alternative with less
  code: keep counting PUBRELs as permits (conservative, allowed) but never queue them.
- **Guard:** the probe test.
- **Break:** no. **Needs coordinator:** no (session code; `CLAUDE.md` "QoS 2 + session
  resumption" sentence on the replay queue changes).

### MQ-P4-sess-102 — PUBREC for a queued replay entry over-commits the Receive Maximum

- **Where:** `pump.go:612-630` (`handlePubrec` success: rewrites `(id, StoredPublish)` to
  `(id, StoredPubrel)` and sends PUBREL with no queue check), `pump.go:589-595`
  (`settleOutbound`: `unqueueReplay(id, StoredPubrel)` misses the queue entry, which still has
  kind `StoredPublish`, so `releaseAt` hands a permit to the next queued entry),
  `pump.go:946-956`.
- **Claim:** A success PUBREC for an identifier still waiting in `link.replayQueue` (never
  re-sent on this link) makes its PUBCOMP release a permit the entry never held; `replayNext`
  then writes the next queued PUBLISH while the one replayed earlier is still unacknowledged.
  The stale `(id, StoredPublish)` queue entry is later skipped and passes on a further permit.
- **Reference:** [MQTT-3.3.4-7] (`:4033-4036`).
- **Failure path:** only a broker that sends PUBREC for a PUBLISH it was not sent on this
  connection (decision 6: untrusted, but the over-commit only breaks the broker's own limit;
  the consequence for the client is at worst a DISCONNECT 0x93 from that same broker).
- **Measured:** `TestZZRPubrecForQueuedEntryDoesNotOvercommit` — 3 stored QoS 2, RM 1, injected
  PUBREC for id 3: "2 QoS 2 PUBLISHes unacknowledged on a link whose Receive Maximum is 1". Red.
- **Proposed fix (smallest):** in `handlePubrec`'s success branch, when `l.unqueueReplay(id,
  StoredPublish)` succeeds, `c.quota.unqueue(l.quotaGen)` and mark the identifier permit-less
  (same mechanism as sess-101's fix), or answer it as a PUBREC for an exchange not in flight on
  this link (PUBREL 0x92 and leave the queued entry). Fold into sess-101's fix.
- **Guard:** the probe test. **Break:** no. **Needs coordinator:** no.

### MQ-P4-sess-103 — inbound dedup writes outside the stop guard (MQ-P2-sess-167's sibling)

- **Where:** `pump.go:410-421` (`handleInboundQoS2`: `isStopping` check, then `store.Save`
  of `StoredInboundID`), `pump.go:472` (`handleInboundPubrel`: `store.Delete` after only the
  read loop's top-of-frame check at `:62`), `pump.go:178-188` (`skipOversizedPublish`, 3.1.1:
  check, then `storeContains` — a store call — then `Save`).
- **Claim:** The check and the write are not atomic against `teardownLink`, unlike
  `settleOutbound` (`pump.go:575-596`). A teardown plus a clean (or not-present) reconnect in
  between lets the old read loop save a `StoredInboundID` into the new session's reset store,
  which then swallows a fresh inbound QoS 2 PUBLISH with that identifier as a duplicate (PUBREC
  Success, no handler); or delete the new session's dedup record (a redelivery).
- **Reach:** the shipped store is always `memStore` (no hook to plug another one in,
  `CLAUDE.md` non-goals), so the window is a few instructions with no blocking call except
  `skipOversizedPublish`'s `storeContains`; it needs a goroutine preemption at that point
  while the keep-alive loop tears down and a Connect completes a dial and CONNACK. Inferred,
  not measured; graded note for that reason only — the outcome, when hit, is a silent loss of
  one exactly-once message.
- **Proposed fix (smallest):** one helper `c.underLink(l, func())` that takes `l.settleMu`,
  returns false when `isStopping(l)`, else runs the store update; use it for the three inbound
  sites and for `handlePubrec`'s rewrite (sess-167). The writes (`sendAck`) stay outside.
- **Guard:** a gated-store test as `TestZZRStalePubrecRewriteDoesNotReachTheNewSession`, for
  `Save(StoredInboundID)` via `skipOversizedPublish` on 3.1.1.
- **Break:** no. **Needs coordinator:** no.

### MQ-P4-wire-104 — acknowledgement reason codes are not checked against their tables

- **Where:** `protocol/publish.go:313-318` (`DecodeAck` stores any byte), `protocol/connect.go:208`
  (v5 CONNACK reason any byte); contrast `protocol/subscribe.go:209-221`, `:324-331`.
- **Claim:** A PUBACK 0x04, a PUBCOMP 0x80 or a v5 CONNACK 0x01 decodes; every code below 0x80
  is then success (`IsError`). [MQTT-3.4.2-1] (`:4193`) binds the sender; the receiver is free,
  so this is consistency, not conformance. No effect a hostile broker lacks otherwise (it can
  send 0x00).
- **Proposed fix:** none required; if wanted, per-type tables as for SUBACK, as Malformed
  Packet. Wire/codec → coordinator. **Break:** no (stricter decode is behaviour).

### MQ-P4-test-105 — the carried nil branches

See section 5 (implementer note). Note only.

## 4. Read and found sound

- **Lock order** (`adapter_tcp.go:388-411`): `settleOutbound` holds `settleMu` across store,
  `waitersMu` (released before `ids`), `ids.mu`, `quota.mu` only — no write, no `sendMu`
  (`pump.go:575-603`); `replayNext` runs after the unlock (`:596-601`). `writeFrameCtx` releases
  `sendMu` before `teardownLink` (`adapter_tcp.go:1298-1301`). `teardownLink` holds `settleMu`
  only around `close(stop)` (`:1370-1372`). No path takes `connMu` under another lock; Connect
  and Disconnect take `settleMu` (via teardown) under `connMu`, the read loop never takes
  `connMu`. `sendLock.lockCtx` never returns holding the slot with an error
  (`:1330-1341`); the poison `AfterFunc` is waited for before unlock (`:1288-1292`).
- **Quota across reconnect:** `seed`/`requeue`/`unqueue`/`releaseAt` all generation-checked
  (`session.go:351-368`, `:447-482`); `fail` does not bump the generation, `seed` does; a stale
  `replayNext` after teardown releases against an old generation or a failed quota and is
  reset absolutely by the next `seed`. `publishAcked`'s write-failure release is gated on the
  acquire generation and the stored entry (`publish.go:211-238`). Avail never exceeds the
  ceiling. sess-161 (ack for a queued entry, `pump.go:589-592`) holds.
- **peer-50 refusal** (`pump.go:316-357`): only reachable on 5.0 (`protocol/publish.go:140`
  sets `lenient` only for V50); structural faults still return a nil packet
  (`protocol/publish.go:177-183` checks the empty-topic/no-alias case after the properties);
  alias kept, invalid alias still fatal with 0x94/0x82; the alias-only reuse of a refused
  topic is refused through `ValidateTopicName`, which covers every topic content rule the
  decoder marks (`protocol/topic.go:134-151`); refused QoS 2 leaves no dedup record and is not
  counted in `inboundQoS2`.
- **Stall rule** (decisions 31, 38; `publish.go:110-128`, `session.go:387-421`): a release
  that passes to a queued entry still counts as progress (`released++`), so paced replay is
  not judged stalled; a reconnect during the wait clears `stalled` via the generation.
- **Watchdog** (`pump.go:1036-1088`): progress is counted below `bufio` so a slow large frame
  resets it; a blocked handler still trips it and is logged as such.
- **sess-15** (`pump.go:508-530`): PUBCOMP error after PUBREC Success completes as delivered;
  3.1.1 PUBCOMP has no code; a queued PUBREL completed this way unqueues correctly.
- **Alias handling after peer-104** (`pump.go:366-385`, `protocol/properties.go:531-547`):
  alias 0 wraps both sentinels and maps to 0x94; maximum 0 rejects every alias.
- **3.1.1 vs 5.0 in the new branches:** `refuseConnack`, `protocolError` send no DISCONNECT on
  3.1.1; the 3.1.1-only-broker CONNACK check is V50-only and unambiguous
  (`adapter_tcp.go:672-681`); `sendAckReason` 0x92 degrades to the bare ack; oversized PUBLISH
  skip is 3.1.1-only and validates the topic length against the remaining length.
- **Teardown / liveLinks:** `trackLoops` runs after the last `wg.Add` (`:788-791`; the only
  other `Add` is in the replay, before it); `Disconnect` waits for every link's loops.
- `tls_config.go`, `protocol/wire.go` (frame size before allocation, minimal varints),
  `protocol/topic.go` matching and `$share` handling: no new observation.

## 5. Carried rows

| Row | Disposition |
| --- | --- |
| MQ-P2-sess-167 (note) | **Confirmed, still note; now measured.** `TestZZRStalePubrecRewriteDoesNotReachTheNewSession` (gated store holding the `StoredPubrel` save across Disconnect + clean Connect): "the old link's read loop wrote a StoredPubrel into the new, reset session". Effect beyond "benign": a phantom `StoredPubrel` whose identifier the reset allocator does not hold; on a later resumed connect it is counted as in flight and replayed as a PUBREL the broker answers 0x92 — bounded. On a resumed reconnect instead, a queued `(id, StoredPublish)` rewritten to Pubrel is never sent on that link (the queue entry no longer matches). Reach as sess-103 (memStore only, preemption window, no store hook). Fix together with MQ-P4-sess-103: the rewrite at `pump.go:627-628` under `l.settleMu` with the `isStopping` check, `sendAck` after the unlock. |
| Implementer note (phase-3 register): `readBytes` / `closeSocket` nil branches (→ MQ-P4-test-105) | **`closeSocket`'s `l.conn == nil` (`adapter_tcp.go:1406-1408`) is dead:** every link comes from `newLink` (`:469`), called by Connect with a dialed conn (`:723`), by `r8iLink` with a `net.Pipe` end (`review_round8_test.go:22-32`) and by `review_round3_test.go:346` with a conn — remove it. **`readProgress`'s `l.readBytes == nil` (`pump.go:961-963`) is needed today only by test-built links** (`r8iLink` never sets `readBytes`); production always sets it (`adapter_tcp.go:661, 726`). Smallest cleanup: `newLink` allocates the counter (or takes it as a parameter, Connect passing the one its `progressReader` uses) and the branch goes; a test link then reads 0 as before. Note; no behaviour change. |
