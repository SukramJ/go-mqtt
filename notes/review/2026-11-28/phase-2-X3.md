# Phase 2, unit X3: life cycle and flows

- **Unit:** X3 (IDs MQ-P2-<theme>-100..149). **HEAD:** `416f9f0` (branch `review/p2`).
- **Flows walked** (every `file:line` read at HEAD):
  - Connect → CONNACK → `applySession` → `replaySession` / `replaySubscriptions` → link
    published → loops: `adapter_tcp.go:512-680`, `:724-768` (quota seeding), `:777-805`
    (replay), `:815-846` (`dropUncarriable`), `:858-936` (resubscribe, `awaitResubscribe`,
    `reportResubscribeError`).
  - Publish → quota → id → waiter → store → write → ack → release → waiter:
    `publish.go:28-230`, `session.go:219-259` (`idAllocator`), `:316-437` (`quota`),
    `pump.go:421-527` (`handleAck`, `completeOutbound`, `handlePubrec`),
    `adapter_tcp.go:1080-1149` (waiters).
  - Subscribe/Unsubscribe under a reconnect: `publish.go:262-428`,
    `adapter_tcp.go:1155-1245` (provisional registration, rollback, token guard).
  - Teardown: `adapter_tcp.go:992-1074` (`writeFrame`, `teardownLink`), `pump.go:40-83`
    (read loop and its `isStopping` gate), `:603-616`, `:865-912` (watchdog);
    `Disconnect` `adapter_tcp.go:951-974`.
  - Lifecycle: `lifecycle.go:185-299` (`Start`/`start`/`Stop`), `:301-386` (`loop`),
    `:402-424`, `:498-555` (`ConnectWithRetry`, `startSince`).
  - Breaker: `breaker.go:185-474` (admit/record/epoch, transition queue, drain,
    classification) over a reconnecting `TCPClient`.
  - Consumers (decision 23, call sites only): `openccu-loom/cmd/openccu-loom/mqtt_supervisor.go:808-823`,
    `:1018-1030`; `go-unifi2mqtt/cmd/unifi2mqtt/main.go:383-391`.
- **Specifications:** pinned `mqtt-v5.0-os.txt` (line numbers below are lines of that file):
  §2.2.1 (`:1569-1588`), §3.3.4 (`:4033-4048`), §4.4 (`:6439-6447`), §4.6 (`:6489-6504`),
  §4.9 (`:6849-6880`).
- **Probes:** `scratchpad/p2/X3-probe/` (copy of HEAD plus `zz_probe_x3_test.go`,
  `zz_probe_x3_tls_test.go`, `zz_probe_x3_breaker_test.go`, `zz_probe_x3_ids_test.go`,
  `zz_probe_x3_leak_test.go`), run with
  `GOMAXPROCS=1 go test -p 1 -count=1 -run 'TestX3<name>' .`. Red = the defect measured; green =
  "walked and found sound". The timing-class run is in `scratchpad/p2/X3-flake-run.txt`.

## Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P2-sess-100 | medium | open | A resumed session replays every stored PUBLISH at once, more than the new CONNACK's Receive Maximum ([MQTT-3.3.4-7], [MQTT-4.9.0-2]) |
| MQ-P2-sess-101 | medium | open | The replayed PUBLISHes' acks credit the send quota past the new Receive Maximum for the rest of the connection (quota has no ceiling) |
| MQ-P2-conc-102 | low | open | `Disconnect` (and so `Lifecycle.Stop`) returns nil while a torn-down link's read loop still runs a handler (carried MQ-P1-conc-165) |
| MQ-P2-conc-103 | low | open | A handler that never returns leaves one read loop per reconnect, and the handler runs concurrently with itself on the next link (carried MQ-P0-conc-20 rest) |
| MQ-P2-conc-104 | low | open | TLS: teardown waits up to 5 s in close_notify before failing waiters, the quota and signalling the loss (carried MQ-P1-conc-57, measured 5.3 s vs AckTimeout 0.3 s) |
| MQ-P2-err-105 | low | open | A Publish racing a teardown returns the raw `*net.OpError` ("use of closed network connection"), not `ErrConnectionLost` |
| MQ-P2-conc-106 | low | open | `Lifecycle.loop` makes one more connect attempt (and fires `OnDisconnect`/`OnConnectError`) after its run context ended, when a lost token is pending (31/60 runs) |
| MQ-P2-sess-107 | note | open | `completeOutbound`/`handlePubrec` free the identifier before they signal its waiter (the opposite order of `requestAck`) |
| MQ-P2-sess-108 | note | open | Replay order is the store's `Save` order, not the wire order of the original PUBLISHes ([MQTT-4.6.0-1]) for concurrent publishers |
| MQ-P2-sess-109 | note | open | A Subscribe in flight across a reconnect: its provisional registration is replayed on the new link, then rolled back by the failed call while the broker keeps the subscription |
| MQ-P2-sess-110 | note | open | `requestAck` frees a SUBSCRIBE/UNSUBSCRIBE identifier on ctx end / AckTimeout before the SUBACK/UNSUBACK ([MQTT-2.2.1-3] and the reuse rule after it) |
| MQ-P2-conc-111 | note | open | A panicking `OnStateChange` leaves the transitions queued behind it undelivered until the next transition |
| MQ-P2-api-112 | note | open | One drop with ≥ FailureThreshold QoS>0 publishes in flight opens the circuit although the reconnect follows at once (decision 32 consequence, measured); docs only |
| MQ-P2-conc-113 | note | open | `OnResubscribeError` runs on one goroutine per report: reports of one reconnect, and of successive reconnects, arrive in no defined order |
| MQ-P2-test-114 | note | open | Timing-dependent tests as a class: inventory and a `-race -count=50` GOMAXPROCS=1 sample |

Counts: high 0, medium 2, low 5, note 8. Held: none (see "Held check").

## Findings

### MQ-P2-sess-100 — replay ignores the new Receive Maximum

- **Where:** `adapter_tcp.go:777-805` (`replaySession` writes every `StoredPublish` with DUP=1,
  no quota involved), seeded at `:734-735` (`size := max(quotaSize - inflightPermits, 0)`),
  `:815-846` (`dropUncarriable` covers Maximum Packet Size, Maximum QoS, Retain Available — not
  Receive Maximum).
- **Claim:** On a resumed session the client puts every stored unacknowledged QoS>0 PUBLISH on
  the wire before the read loop starts, however small the Receive Maximum of the new CONNACK.
- **Reference:** [MQTT-3.3.4-7] (`:4033-4036`) "The Client MUST NOT send more than Receive Maximum
  QoS 1 and QoS 2 PUBLISH packets for which it has not received PUBACK, PUBCOMP, or PUBREC with a
  Reason Code of 128 or greater"; [MQTT-4.9.0-2] (`:6856-6859`); §4.9 "The send quota and Receive
  Maximum value are not preserved across Network Connections" (`:6877-6880`). [MQTT-4.4.0-1]
  (`:6439-6444`) requires the resend but not all at once; the non-normative comment after
  [MQTT-3.3.4-8] (`:4043-4047`) allows sending fewer.
- **Failure path:** session with Receive Maximum ≥ N (or 65535 by default) → N QoS 1/2 publishes
  unacknowledged (ack timeout, drop) → reconnect, broker resumes the session but advertises
  Receive Maximum M < N (broker restart with a lower `receive-maximum`, another cluster node,
  a load balancer) → N DUP PUBLISHes before any ack. A broker that enforces §3.3.4 answers
  DISCONNECT 0x93; the client reconnects, resumes, replays the same N, and loops (inferred: the
  mock does not enforce Receive Maximum).
- **Measured:** `TestX3ReplayHonoursTheNewReceiveMaximum` (`zz_probe_x3_test.go`): 3 stored,
  new Receive Maximum 1 → "replay sent 3 unacknowledged QoS 1 PUBLISHes on a link whose Receive
  Maximum is 1". Red.
- **Proposed fix (smallest):** replay the stored PUBRELs and at most `quotaSize` stored
  PUBLISHes in `Seq` order; keep the rest stored and send them, still in `Seq` order and ahead of
  new traffic, as permits come back (a small replay queue drained by the read loop's
  `completeOutbound`, or `publishAcked`-style acquisition in a replay goroutine that new
  publishes queue behind). An alternative that keeps the code small: count only the PUBLISHes
  replayed against the new quota, refuse new QoS>0 publishes until the backlog is empty.
- **Guard:** the probe test. **Break:** no. **Needs coordinator:** no (session/flow code, not
  public API), but it changes the replay design note in `CLAUDE.md` ("Session replay runs BEFORE
  the link pointer is published").

### MQ-P2-sess-101 — the replay's acks over-credit the quota

- **Where:** `session.go:332-340` (`releaseAt` increments `avail` without a ceiling),
  `pump.go:474-476` (`completeOutbound` releases against `l.quotaGen` for every stored entry
  completed, replayed or not), seed `adapter_tcp.go:734-735`.
- **Claim:** When the store holds more in-flight entries than the new Receive Maximum, the
  quota is seeded at 0 (clamped) but every replayed entry's PUBACK/PUBCOMP adds one permit; after
  the replay drains, `avail` equals the number stored, above Receive Maximum, for the life of the
  connection. Every later burst of QoS>0 publishes can exceed the broker's Receive Maximum.
- **Reference:** [MQTT-3.3.4-7] as above; §4.9 "The send quota is not incremented if it is
  already equal to the initial send quota" (`:6871-6874`). `CLAUDE.md` "Flow control" claims the
  quota is "a resizable counting semaphore bounding concurrent outbound QoS>0 sends to the
  broker's negotiated Receive Maximum".
- **Failure path:** as sess-100 to the reconnect; the broker acks the replay; quota = N > M;
  N concurrent publishes all pass `acquireWithin` → N in flight against Receive Maximum M →
  DISCONNECT 0x93 from an enforcing broker (inferred), and the next reconnect repeats it if the
  store again holds more than M.
- **Measured:** `TestX3ReplayAcksDoNotCreditPastTheNewReceiveMaximum`: "send quota = 3 after
  the replay's PUBACKs, above the Receive Maximum 1". Red. The phase-1 guard
  `TestReplayDropDoesNotOverCreditTheQuota` (`review_round6_test.go:486`) checks the quota right
  after the connect, before any ack, so it does not see this.
- **Proposed fix:** let `quota` count what is in flight instead of what is free: `reset(ceiling,
  inflight)` seeds both, `acquire` succeeds while `inflight < ceiling`, `releaseAt` decrements
  `inflight` with a floor of 0. A plain clamp of `avail` at the ceiling is not enough: after the
  first of three replay acks `avail` would be 1 with two replayed messages still in flight.
  Independent of sess-100's fix; both are needed.
- **Guard:** the probe. **Break:** no. **Needs coordinator:** no.

### MQ-P2-conc-102 — Disconnect reports success while an old link's loops run (carried MQ-P1-conc-165)

- **Where:** `adapter_tcp.go:951-957`: `l := c.link.Load(); if l == nil { return nil }`. Only
  the current link's `wg` is ever waited for (`:964-971`); a link torn down by the read loop,
  the watchdog (`pump.go:887`), `protocolError` or a first concurrent `Disconnect` is no longer
  reachable from the client.
- **Claim:** a second `Disconnect`, or any `Disconnect` after a drop, returns nil at once while
  the previous link's read loop is still inside a handler. `Lifecycle.Stop` returns that nil
  (`lifecycle.go:295-297`).
- **Reference:** `Disconnect` doc `adapter_tcp.go:938-950` ("waits — bounded by ctx — for the
  read and keep-alive loops to exit"); `Lifecycle.Stop` doc `lifecycle.go:270-274` ("Stop
  returns the connector's Disconnect error, which for a TCPClient reports a ctx that ended
  before the connection's goroutines exited").
- **Failure path:** handler blocks (watchdog tears the link down, `handler_blocked`) or a
  handler-run Disconnect returned through its ctx → `Lifecycle.Stop(ctx)` → nil → caller closes
  what the handler uses. Consumer reach: openccu-loom tears down a generation with
  `lifecycle.Stop` and then closes the subscribers' worker pools
  (`mqtt_supervisor.go:821`, comment `:1018-1030` relies on Stop having ended deliveries); a
  handler still running on the old link then hands work to a closed pool (inferred).
- **Measured:** `TestX3SecondDisconnectWaitsForTheLoops`: "second Disconnect returned nil while
  1 read loop(s) still run". Red.
- **Proposed fix:** a client-level `sync.WaitGroup` (or a counter plus a channel) that every
  link's loops also join; `Disconnect` waits on it (bounded by ctx) whether or not a link is
  current, so it reports `ctx.Err()` while any loop of any earlier link runs. No signature
  change. Interacts with conc-103.
- **Guard:** the probe. **Break:** no (behaviour: a nil that was wrong becomes an error).
  **Needs coordinator:** no.

### MQ-P2-conc-103 — a never-returning handler multiplies across reconnects (carried MQ-P0-conc-20 rest)

- **Where:** `pump.go:376-380`, `:769-771` (handler inline on the read loop), watchdog
  `pump.go:878-888` tears the link down when two PINGRESPs are unread (the read loop cannot
  read them), `Connect` `adapter_tcp.go:512-680` starts a new read loop without regard to the
  previous link's loops.
- **Claim:** each reconnect behind a handler that does not return leaves one read loop parked
  in it (its keep-alive loop exits), and the next matching message runs the same handler on the
  new link's read loop concurrently with the parked one. The `MessageHandler` contract
  (`client.go:122-130`) says the handler is called "synchronously, inline in its read loop",
  which reads as serialised; it is not across a reconnect.
- **Failure path:** consumer handler blocks on a lock or I/O that never completes →
  `handler_blocked` teardown after 2 ping intervals → Lifecycle reconnects (with
  `FlapWindow` 10 s and `KeepAlive/2` pings of ≥ 15 s the drop is not a flap, so the reconnect is
  immediate) → resubscribe → next message → second parked goroutine. One goroutine per
  ~30 s at the defaults; unbounded over a long run. A handler that blocks for a while (not
  forever) runs twice at once.
- **Measured:** `TestX3BlockedHandlerDoesNotMultiplyAcrossReconnects` (pingInterval 40 ms):
  "handler ran 3 times concurrently across reconnects (read loops alive: 4)" and "4 read loops
  alive after 3 reconnects". Red.
- **Proposed fix (smallest):** do not change Connect's progress (the conc-53 fix deliberately
  lets a Connect proceed while a handler's Disconnect waits): document on `MessageHandler` that a
  handler still running on a dropped link can overlap the next link's deliveries, log
  `mqtt.tcp.previous_loops_running` with the count in `Connect` when an earlier link's loops are
  still alive (the conc-102 wait group gives the count), and let conc-102's wait make
  `Disconnect`/`Stop` report it. Serialising handlers across links (a client-level dispatch
  mutex) is the stronger fix but deadlocks a handler that calls Disconnect and waits for a
  reconnect; not recommended.
- **Guard:** the probe (its "at most one read loop" half becomes a "logged" assertion with the
  doc fix). **Break:** no. **Needs coordinator:** yes for the `MessageHandler` doc wording
  (public API contract).

### MQ-P2-conc-104 — TLS teardown waits for close_notify (carried MQ-P1-conc-57)

- **Where:** `adapter_tcp.go:1045-1066`: `l.conn.Close()` (`:1048`) runs before
  `failAllWaiters`, `quota.fail`, `link.Store(nil)` and the lost signal (`:1064-1071`). For a
  `*tls.Conn` with no write in flight, `Close` sends close_notify under its own 5 s write
  deadline (Go 1.27.4 `crypto/tls/conn.go`, `Close` → `closeNotify`).
- **Claim:** on `tls://` against a peer that stopped reading, every teardown (failed write,
  watchdog, protocol error, `Disconnect` — the last under `connMu`) takes up to 5 s more before
  in-flight waiters fail, parked quota waiters wake, `IsConnected` turns false and the
  Lifecycle hears of the loss.
- **Reference:** `CLAUDE.md` "Fail-fast … connection loss mid-flight fails every waiter
  immediately with ErrConnectionLost"; `writeFrame` doc `adapter_tcp.go:982-991`.
- **Measured:** `TestX3TLSTeardownFailsWaitersPromptly` (`zz_probe_x3_tls_test.go`, a local TLS
  listener that answers CONNACK and stops reading; AckTimeout 300 ms): "failed write returned
  after 5.305385412s (AckTimeout 300ms): teardown waited for close_notify". Red.
- **Proposed fix:** inside `closeOnce`, close `l.stop` and poison the shared state (current-link
  branch) before closing the socket, or close a TLS link's socket without close_notify unless the
  teardown is graceful (`tls.Conn.NetConn().Close()` when `!graceful`). The first keeps the
  ordering comment at `:1053-1063` intact if the pointer clear stays last.
- **Guard:** the probe. **Break:** no. **Needs coordinator:** no (teardown, not
  `tls_config.go`).

### MQ-P2-err-105 — raw socket error from a Publish racing a teardown

- **Where:** `publish.go:56-59` loads the link once; `publish.go:87` (QoS 0) and `:150-205`
  (QoS 1/2) write on it; `writeFrame` `adapter_tcp.go:992-1026` neither checks `isStopping(l)`
  nor wraps the socket error.
- **Claim:** a Publish (or Subscribe/Unsubscribe, `publish.go:404-407`) that loaded the link just
  before a teardown returns `*net.OpError` "use of closed network connection" instead of
  `ErrConnectionLost`/`ErrNotConnected`. Consumers that branch on the sentinels (retry on
  `ErrConnectionLost`, ignore `ErrNotConnected`) see an unknown error; the Breaker counts it
  (unknown → countable, `breaker.go:470-473`), while the same outage seconds later is
  `ErrNotConnected` (neutral). The cleanup itself is correct (no entry, id or permit left).
- **Reference:** `Publish` doc `publish.go:18-21` ("a connection lost mid-flight fails with
  ErrConnectionLost"); `errors.go:25-28`.
- **Measured:** `TestX3PublishOnATornDownLinkReportsConnectionLost` (`zz_probe_x3_ids_test.go`):
  QoS 0 and QoS 1 both return `write tcp …: use of closed network connection (*net.OpError)`;
  quota intact. Red.
- **Proposed fix:** in `writeFrame`, return `ErrConnectionLost` when `isStopping(l)` before the
  write, and wrap a write/flush failure as `fmt.Errorf("%w: %w", ErrConnectionLost, err)` (the
  link is torn down on that path anyway). Pre-wire errors stay as they are.
- **Guard:** the probe. **Break:** no (additive wrapping; `CHANGELOG.md` line). **Needs
  coordinator:** yes (error values are public API).

### MQ-P2-conc-106 — a connect attempt after the run context ended

- **Where:** `lifecycle.go:320-361`: after a failed attempt `continue` returns to a `select`
  in which `<-ctx.Done()` and `<-lost` can both be ready; Go picks at random, and the `lost`
  branch runs `fireDisconnect` and `connectOnce(ctx)` with a cancelled ctx; the error goes to
  `mqtt.reconnect` and `OnConnectError` (`:373-376`). The timer branch has the same race.
- **Claim:** after `Stop` (or a cancel of `Start`'s ctx) the loop can still call `Connect`, fire
  `OnDisconnect`, and report a `context.Canceled` connect error to `OnConnectError` — callbacks
  the caller no longer expects once it stopped the lifecycle.
- **Reference:** `Start` doc `lifecycle.go:179-184` (cancelling ctx "permanently stops
  reconnection"); `OnDisconnect` doc `:163-168` ("It is not fired by Lifecycle.Stop").
- **Measured:** `TestX3NoReconnectAttemptAfterTheRunContextEnds` (stub connector whose
  `OnConnectError` arms both arms before the loop selects again): "31/60 runs made a connect
  attempt after the run context was cancelled" (25/60 on a second run). Red.
- **Proposed fix:** `if ctx.Err() != nil { return }` at the top of each iteration after the
  `select` (before `fireDisconnect` and before `connectOnce`).
- **Guard:** the probe. **Break:** no. **Needs coordinator:** no.

### MQ-P2-sess-107 — identifier freed before its waiter is signalled

- **Where:** `pump.go:474-477` (`Delete`, `ids.ReleaseAt`, `quota.releaseAt`, then
  `signalWaiter`), `pump.go:496-499` (same order on a PUBREC failure). `requestAck`
  (`publish.go:411-417`) and `publishAcked` (`publish.go:143-146`) state the opposite rule:
  "Remove the waiter before freeing the identifier".
- **Claim:** between `ReleaseAt` and `signalWaiter` another Publish can acquire the same
  identifier and register its waiter (`registerWaiter` overwrites, `adapter_tcp.go:1080-1086`);
  `signalWaiter` then resolves the new Publish with the old acknowledgement — a success
  reported before its own PUBACK, and the old caller waits out its AckTimeout. The allocator is
  round-robin (`session.go:219-234`), so the same identifier comes back only after the other
  65 534 were handed out — under heavy load near identifier exhaustion. Inferred (no hook to
  stop the read loop between the two calls).
- **Proposed fix:** signal (and remove) the waiter first, then free the identifier and the
  permit — the order `requestAck` uses.
- **Guard:** a white-box unit test that calls `completeOutbound` with an `idAllocator` whose
  only free slot is the released id and a goroutine parked on `quota` (or the ordering asserted
  by reading the code in review). **Break:** no. **Needs coordinator:** no.

### MQ-P2-sess-108 — replay order is the Save order

- **Where:** `publish.go:141-150` (`store.Save` assigns `Seq` before `writeFrame` takes
  `sendMu`), `session.go:135-147`, `:175-186` (`All` sorts by `Seq`), `adapter_tcp.go:777-805`.
- **Claim:** two concurrent publishers can be saved A, B and written B, A; the replay resends
  A, B. [MQTT-4.6.0-1] (`:6492-6495`) requires the order "in which the original PUBLISH packets
  were sent". For a single publishing goroutine the orders agree; PUBREL order
  ([MQTT-4.6.0-4]) holds (the StoredPubrel is saved in the read loop at PUBREC time,
  `pump.go:507`). Inferred.
- **Proposed fix:** none needed beyond a doc line, or stamp `Seq` under `sendMu` at write time
  (store `Save` after the write would reopen MQ-P0-peer-03, so a separate sequence stamp is the
  way). **Break:** no.

### MQ-P2-sess-109 — provisional subscription replayed, then rolled back

- **Where:** `publish.go:317-336` (registration before the wire, rollback on any error),
  `adapter_tcp.go:858-862` (replay copies the registrations, provisional ones included).
- **Claim:** a Subscribe that loaded the old link stalls across a teardown and a reconnect; the
  replay sends its filter on the new link; the stalled Subscribe's write fails, it returns an
  error and removes the registration; the broker keeps the subscription, its messages find no
  handler (dropped silently) and the next reconnect does not resubscribe. Same for a refused
  SUBSCRIBE (e.g. MQ-P1-wire-05's `$share` + No Local): the replay reports it through
  `OnResubscribeError` for a filter the caller is just being told failed. Inferred; the window
  is the reconnect time.
- **Proposed fix:** mark provisional registrations (`pending bool` set by `addSubscription`,
  cleared on SUBACK) and skip them in `replaySubscriptions`; the in-flight Subscribe decides.
  **Break:** no.

### MQ-P2-sess-110 — SUBSCRIBE/UNSUBSCRIBE identifier reused before its ack

- **Where:** `publish.go:409-418`: on ctx end or AckTimeout the identifier is released while the
  SUBSCRIBE/UNSUBSCRIBE may still be answered.
- **Reference:** [MQTT-2.2.1-3] (`:1569-1571`) "currently unused"; `:1575-1579` "The Packet
  Identifier becomes available for reuse after the sender has processed the corresponding
  acknowledgement packet … For SUBSCRIBE or UNSUBSCRIBE it is the corresponding SUBACK or
  UNSUBACK."
- **Claim:** a late SUBACK for the released identifier resolves whichever new SUBSCRIBE holds it
  (class matches), with the old filter's reason code. The round-robin allocator makes this
  need a full wrap (65 535 allocations) within the late ack's delay. Inferred, note. The QoS>0
  Publish path keeps its identifier until the ack (`publish.go:207-216`), which is right.
- **Proposed fix:** keep the identifier (no waiter) until the ack arrives or the link ends:
  release it in `handleSuback`/`handleUnsuback` for an unwaited known id, or on teardown with
  the link's generation. **Break:** no.

### MQ-P2-conc-111 — a panicking OnStateChange strands queued transitions

- **Where:** `breaker.go:386-425`: the deferred cleanup clears `draining` on a panic but leaves
  `pending` as it is; the panic unwinds into the caller's `Publish`/`Reset`.
- **Measured:** `TestX3BreakerPanickingCallbackLeavesQueue` (green as written; its log shows
  "after the panic the callback saw [open]; queued transition not delivered (pending=1)"): the
  queued closed transition is delivered only with the next transition, so a gauge shows "open"
  while the breaker is closed until something else changes. Chain order is kept. Note; the
  callback's panic is the caller's defect. Fix if wanted: document it on `OnStateChange`.

### MQ-P2-api-112 — one drop opens the circuit (decision 32, measured)

- **Where:** `breaker.go:441-445` (`ErrConnectionLost` countable), `adapter_tcp.go:1064-1065`
  (every waiter and parked quota waiter fails with it at once).
- **Measured:** `TestX3BreakerOneDropOpensTheCircuit` (green, logs the outcome):
  FailureThreshold 3, three QoS 1 publishes in flight, one TCP reset, immediate reconnect →
  "state open, publish err mqtt: circuit open" for the whole RecoveryTimeout.
- **Disposition:** decision 32 keeps `ErrConnectionLost` counted; not re-opened. The docs
  (`breaker.go:87-114`, README) should say that a drop under load opens the circuit and that
  `Breaker.Reset` from `Lifecycle.OnConnect` is the remedy. Phase 3 (docs).

### MQ-P2-conc-113 — OnResubscribeError reports in no order

- **Where:** `adapter_tcp.go:932-936` (`go cb(filter, err)` per report).
- **Claim:** the reports of one reconnect, and of successive reconnects, reach the callback in
  no defined order and concurrently; a callback that keeps "the filter's last error" can be left
  with a stale one after a later success, and a callback that blocks keeps one goroutine per
  report. Note; the doc (`adapter_tcp.go:135-145`) says only "on a goroutine of its own".
  Fix: say so in the doc, or deliver through one per-client queue goroutine.

### MQ-P2-test-114 — the timing-dependent tests as a class

See the section "Timing-dependent tests" below. Note: no new flake measured in the sample;
the fixed-window negatives are already MQ-P0-test-04's carried rest (phase 3).

## Timing-dependent tests

Inventory at HEAD (`grep 'time\.Sleep('` in the root tests, outside `synctest` bubbles):

- **Fixed window, then a negative assertion** (a stalled runner makes them pass more easily; a
  real regression can hide in the window): `adapter_integration_test.go:253`,
  `lifecycle_test.go:224`, `review_round4_test.go:167` (upper bound on connects in 300 ms),
  `:453`, `:774`, `:948`, `:1195`, `qos_test.go:284`, `review_round3_test.go:546`,
  `mockbroker_raw_test.go:260`, `internal_whitebox_test.go:134`. These are MQ-P0-test-04's
  carried rest ("negatives after a fixed window, which need a production frame-processed hook").
- **Fixed window, then a positive "still healthy" assertion** — the one class that can turn red
  on a slow runner: `lifecycle_test.go:126` (`TestLifecyclePingWatchdogToleratesSingleDroppedPing`:
  a read loop starved for two ping intervals trips the watchdog and fails "ConnCount = 2").
- **Assumed parking:** `helpers_test.go:215` (`TestConnectWithRetryCancelDuringBackoff`
  assumes the goroutine is in its backoff after 20 ms; if not, the cancel lands earlier and
  the asserted `context.Canceled` still holds — harmless).
- **Sleeps used as polling or inside synctest bubbles:** `breaker_test.go:73-77`,
  `review_round4_test.go:81-222`, `:1412`, `lifecycle_unit_test.go:29`, `review_round6_test.go:73`,
  `fuzz_client_test.go:273`, `adapter_integration_test.go:358`, `:407`, `review_round3_test.go:192`
  — not timing-dependent in outcome.

Sample run (measured): 25 tests (the lifecycle, watchdog, flap, stale-token, quota-wait,
handler-blocked, breaker-outage and the sleep-window tests above), `GOMAXPROCS=1 CGO_ENABLED=1
go test -race -p 1 -count=50`, result in `scratchpad/p2/X3-flake-run.txt`:
all 25 × 50 = 1 250 runs green (`ok sukramj.dev/go-mqtt 293.996s`, wall 5 m 01 s), including
`TestLifecyclePingWatchdogToleratesSingleDroppedPing` and the phase-0 flake
`TestOnStateChangeChainUnderConcurrency`. So no flake was measured on one core; the risk of
the positive-window test above stays inferred (it needs the read loop starved for two ping
intervals, i.e. a loaded CI runner, not merely one core). Recommendation for phase 3: convert
`lifecycle_test.go:126` to a `synctest` bubble or a frame-processed hook together with the
MQ-P0-test-04 rest; no fix needed in this phase.

## Walked and found sound

- **Goroutine and timer life cycle under churn:** 20 `Lifecycle` Start/Stop cycles with a
  replayed subscription, a rejected resubscribe (`OnResubscribeError`), a dropped PUBACK, a QoS 2
  publish and a TCP reset per cycle return to the baseline goroutine count
  (`TestX3NoGoroutineLeakAcrossLifecycleCycles`, green). `waitAck`/`acquireWithin` stop their
  timers (`publish.go:435-436`, `session.go:352-353`); `Lifecycle.loop`'s `time.After` timers
  are collectable since Go 1.23.
- **Identifier exhaustion:** with all 65 535 identifiers in use, `Publish` QoS 1 and `Subscribe`
  fail with `ErrPacketIDExhausted`, the permit returns (`publish.go:126-129`), no waiter or
  registration is left, the Breaker stays closed (`TestX3IdentifierExhaustionIsNeutralAndLeakFree`,
  green).
- **Generation checks across a reconnect:** every failure-path release in `publishAcked`
  (`publish.go:128`, `:145-146`, `:176-197`), `requestAck` (`:406`, `:417`, `:420`),
  `awaitResubscribe` (`adapter_tcp.go:914`, `:917`) and the read loop (`pump.go:475-476`,
  `:497-498`) is generation-checked; `removeWaiter` checks the channel
  (`adapter_tcp.go:1094-1100`); a stale teardown cannot fail the new link's quota
  (`:1050-1066`). The `isStopping` gate before `handleFrame` (`pump.go:59-73`) is
  check-then-act, but the window is one frame against a whole dial + CONNACK; not reachable in
  practice with `memStore`.
- **Receive Maximum 1, unchanged across reconnects:** the bound-105 path (permit wait bounded,
  stalled wait closes the link, resumed replay re-credits) is pinned by
  `TestSendPermitWaitIsBoundedAndRecovers`, `TestStalledSendQuotaIsReported`,
  `TestBusySendQuotaDoesNotCloseTheConnection`; walked, holds. Only a *smaller* Receive Maximum
  breaks it (sess-100/101).
- **PUBREL / PUBACK / PUBREC ordering:** [MQTT-4.6.0-2..4] hold — acks are written inline on the
  read loop in receive order (`pump.go:284`, `:354`, `:509`), replayed PUBRELs keep PUBREC order
  by `Seq`.
- **Breaker state machine:** a callback that calls `State`, `Reset` and `Publish` on the same
  Breaker neither deadlocks nor breaks the chain (`TestX3BreakerCallbackReentersResetAndPublish`,
  synctest, green); `Reset` during half-open retires the in-flight probe and its late failure
  does not re-open (`TestX3BreakerResetDuringHalfOpenRetiresTheProbe`, green). Classification
  per decisions 32/33 holds as a flow (`ErrNotConnected` neutral during the outage, see
  `TestBreakerRidesOutAnOutage`), except the raw socket error of err-105.
- **Phase-1 timing fixes as flows:** conc-53 (Disconnect waits without `connMu`, a Connect
  proceeds meanwhile, `TestDisconnectFromHandlerReleasesConnect`), conc-107/163
  (`ConnectWithRetry` stop check under `l.mu` in `start`, `lifecycle.go:197-206`; a Stop during
  the first connect of a retry ends it with `ErrLifecycleStopped`, `:247-259`), api-100
  (classification) — walked, hold; their residues are conc-102, conc-103 and err-105 above.
- **Stop during Start's first connect:** `start` sees `!started` and disconnects the fresh
  session (`lifecycle.go:248-259`); `Stop`'s own `Disconnect` serialises on `connMu` behind the
  in-flight Connect. Holds.
- **Clean-start bookkeeping across Lifecycle reconnects (decision 34):** `established` and
  `assignedID` only change under `connMu` after the link is certain (`adapter_tcp.go:662-667`);
  a replay that fails leaves both untouched. Holds.

## Carried rows

| Row | Disposition |
| --- | --- |
| MQ-P1-conc-165 (note) | confirmed → MQ-P2-conc-102 (low: reaches `Lifecycle.Stop` and a consumer that closes resources after it). The second half (both select arms ready reporting "loops still running" after they exited) is cosmetic; covered by the same fix |
| MQ-P1-conc-57 (note) | confirmed → MQ-P2-conc-104 (low; measured 5.3 s with AckTimeout 0.3 s) |
| MQ-P0-conc-20 rest (via scope-60) | confirmed → MQ-P2-conc-103 (low; measured one parked read loop per reconnect and concurrent handler runs) |
| MQ-P1-conc-53 (fixed) | fix holds as a flow (`TestDisconnectFromHandlerReleasesConnect`); its residue — a Connect while the old handler runs, so handlers overlap — is part of conc-103 |
| MQ-P1-conc-107 / conc-163 (fixed) | fix holds (stop check under the start lock); the related loop-side race after cancellation is new: MQ-P2-conc-106 |
| MQ-P1-api-100 (fixed) | fix holds for `ErrNotConnected`; the raw socket error of a Publish racing the teardown is counted (MQ-P2-err-105); a drop under load opens the circuit by decision 32 (MQ-P2-api-112, docs) |
| MQ-P1-wire-05 reconnect race | struck as a separate defect: the `$share` + No Local refusal is version-based (`protocol/subscribe.go:98`) and a client's version never changes, so a registration that passed `Subscribe` can never be refused on replay; a broker that drops shared subscriptions across a reconnect is handled by `subscribeUnsupported` (`options.go:229-239`, `adapter_tcp.go:865-869`). The only window — a refused SUBSCRIBE's provisional registration copied by a concurrent replay — is part of MQ-P2-sess-109 |

## Held check

None held. sess-100/101 need a broker that lowers its Receive Maximum while resuming the
session; the consequence (the broker disconnects the client) gives a hostile broker nothing it
does not already have. conc-104's delay is bounded at 5 s. conc-103 needs a consumer handler
that blocks; a publisher cannot cause it without a consumer defect. err-105 and the notes are
caller-side.
