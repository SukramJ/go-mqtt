# Phase 2 — X1, the hostile broker

- **Unit:** X1 (IDs `MQ-P2-<theme>-01..49`). Reviewer: Opus.
- **HEAD:** `416f9f0` (worktree `go-mqtt-review`, branch `review/p2`). Every
  `file:line` below is read at that commit.
- **Probe dir:**
  `/tmp/claude-1000/-home-markus-Dokumente-GitHub/a8e291ff-37d8-4fd2-8648-04e0e927c631/scratchpad/p2/X1-probe/`
  (a `git archive HEAD` copy), probes in `zz_probe_x1_test.go`, run with
  `GOMAXPROCS=1 go test -p 1 -count=1 -run 'TestX1Probe' .` — 6 red (the
  findings below), 4 green (sound).

## Flows walked

| Flow | Files and lines crossed |
| --- | --- |
| Connect → CONNACK → limits → session → replay → loops | `adapter_tcp.go:512-680` (`Connect`), `:1338-1358` (`validateConnackLimits`), `:1360-1426` (`buildConnectResult`), `:1428-1442` (`effectivePingInterval`), `:724-736` (`applySession`), `:777-846` (replay, `dropUncarriable`), `:858-900` (resubscribe) |
| Read loop → dispatch → ack handlers | `pump.go:40-83` (`readLoop`), `:105-188` (oversized frame, 3.1.1 skip), `:192-241` (`handleFrame`), `:247-371` (inbound PUBLISH, aliases, QoS 2, inbound Receive Maximum), `:395-569` (PUBREL, PUBACK/PUBREC/PUBCOMP, SUBACK/UNSUBACK), `:573-616` (server DISCONNECT, `protocolError`) |
| Publish → quota → id → waiter → store → write → ack | `publish.go:28-230`, `session.go:306-446` (`quota`, `acquireWithin`), `session.go:219-280` (`idAllocator`), `adapter_tcp.go:1080-1150` (waiters) |
| Write path when the broker stops reading | `adapter_tcp.go:992-1020` (`writeFrame`, AckTimeout write deadline under `sendMu`), `:951-974` (`Disconnect`), `pump.go:865-912` (`keepAliveLoop`) |
| Keep-alive watchdog against frame reads | `pump.go:43`, `:172`, `:208-209`, `:878-889` |
| Wire decode of CONNACK / ack / PUBLISH properties | `protocol/properties.go:513-544` (value ranges), `protocol/publish.go:140-170` (empty topic only with alias) |

Probed: slow frame vs. watchdog (carried read-60), Receive Maximum change
across a resume, the send-quota stall detector on a blocked read loop and on
a never-acking broker (carried bound-105), ctx bounds of `Disconnect`,
QoS 0 `Publish` and `Connect` against a broker that stops reading, packets
in place of the CONNACK, a silent broker, a second CONNACK.

## Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| held: MQ-P2-bound-01 | medium | held | — |
| MQ-P2-sess-02 | low | open | a resumed session whose new CONNACK lowers Receive Maximum below the in-flight count ends up with a send quota above the new Receive Maximum |
| MQ-P2-peer-03 | low | open | the send-quota stall detector reads the client's own blocked read loop (handler, ack write) as a stalled broker and closes a healthy connection with DISCONNECT 0x80 |
| MQ-P2-bound-04 | low | open | `Disconnect`, a QoS 0 `Publish` and `Connect`'s session replay are bounded by AckTimeout, not by their ctx, while the broker does not read |
| MQ-P2-sess-05 | note | open (to X3) | a read loop between its `isStopping` check and the store calls across a resumed reconnect frees an identifier the new session's DUP still uses (inferred) |
| MQ-P2-peer-06 | note | open | a broker that acknowledges just often enough is never judged stalled and keeps the withheld permits for the connection's lifetime (protocol-inherent; docs) |

Counts: high 0, medium 1 (held), low 3, note 2. Measured 4 (bound-01,
sess-02, peer-03, bound-04), inferred 2 (sess-05, peer-06).

## Findings

### held: MQ-P2-bound-01 — medium

Detail in `held/phase-2-X1-held.md`. Disposition of the carried row
MQ-P0-read-60 (below) points here.

### MQ-P2-sess-02 — Receive Maximum lowered on a resumed session over-credits the send quota

- **Where:** `adapter_tcp.go:734-735` (`size := max(quotaSize - inflightPermits, 0)`;
  `c.quota.reset(size)`); `session.go:332-339` (`releaseAt` increments `avail`
  without a ceiling); `session.go:412-418` (`reset` sets `avail`, keeps no
  ceiling).
- **Claim:** on a resumed session (`CleanStart=false`, Session Present 1)
  with `k` messages still in flight and a new CONNACK Receive Maximum
  `r < k`, the quota is seeded with 0 and each of the `k` replayed
  acknowledgements credits one permit, so `avail` ends at `k > r`. From then
  on the client keeps up to `k` QoS>0 PUBLISHes unacknowledged on a
  connection that allows `r`.
- **Reference:** MQTT 5.0 §3.3.4 [MQTT-3.3.4-7] ("The Client MUST NOT send
  more than Receive Maximum QoS 1 and QoS 2 PUBLISH packets for which it has
  not received PUBACK, PUBCOMP, or PUBREC with a Reason Code of 128 or
  greater"); §4.9 ("The send quota is not incremented if it is already equal
  to the initial send quota … might be caused by the re-transmission of a
  PUBREL packet after a new Network Connection is established"); §3.3.4
  "The value of Receive Maximum applies only to the current Network
  Connection".
- **Failure path:** RM 4, four QoS 1 publishes unacknowledged → drop →
  reconnect with Session Present 1 and RM 2 → the four DUPs are acked →
  four new publishes against a broker that withholds acks: four on the wire
  (a conforming broker answers DISCONNECT 0x93 and the session flaps).
- **Measured:** `TestX1ProbeReceiveMaximumShrinkOnResume` (red: "4
  unacknowledged QoS 1 PUBLISHes in flight, want at most the new Receive
  Maximum 2").
- **Reach:** only `CleanStart: false` with Session Expiry > 0; no consumer
  sets it (all eight use `CleanStart: true`, e.g.
  `go-mtec2mqtt/cmd/mtec2mqtt/main.go:224`). Low.
- **Proposed fix:** make the quota a ceiling plus an in-use count
  (`limit`, `inUse`): `acquire` succeeds while `inUse < limit`, `releaseAt`
  decrements `inUse` (never below 0), `reset(limit, inflight)` sets both.
  The available count then never exceeds the negotiated Receive Maximum;
  the stall detector keeps its `released` counter.
- **Guard:** the probe. **Break:** no. **Coordinator:** no.

### MQ-P2-peer-03 — the stall detector blames the broker for the client's own blocked read loop

- **Where:** `session.go:383-387` (stalled = no release, no reset, no fail
  during the wait); `publish.go:100-106` (stalled → `send_quota_stalled`,
  `protocolError(l, UnspecifiedError)`); releases happen only on the read
  loop (`pump.go:468-480`, `:487-503`), which also runs every handler
  (`pump.go:376-380`) and writes every ack under `sendMu`
  (`pump.go:628-634`, `adapter_tcp.go:996`).
- **Claim:** "no permit came back" is evidence against the broker only if
  the read loop was reading. While a handler runs — or while the read loop
  waits for `sendMu` behind a long outbound write — PUBACKs the broker has
  already sent sit unread, and a QoS>0 `Publish` that waits out AckTimeout
  on a full quota closes a healthy connection with DISCONNECT 0x80 and logs
  `mqtt.tcp.send_quota_stalled`. The documented consequence of a blocking
  handler is the watchdog's `handler_blocked` after two to three ping
  intervals (`client.go:122-130`, `pump.go:878-886`); the detector fires
  earlier (default AckTimeout 20 s against 30–45 s) and names the wrong
  cause.
- **Failure path:** RM 1; a handler blocks; Publish A gets its PUBACK from
  the broker but times out (read loop in the handler); Publish B waits
  AckTimeout for the permit → DISCONNECT 0x80 to a broker that acknowledged
  everything.
- **Measured:** `TestX1ProbeBlockedHandlerIsNotAStalledQuota` (red: "client
  sent DISCONNECT 0x80 to a broker that acknowledged everything"). The
  slow-ack-write variant is inferred from the same lines.
- **Proposed fix:** judge a wait stalled only when the read loop completed
  at least one frame during it and no handler is running at expiry (a link
  progress counter, which the fix of the held row needs too); otherwise
  return `ErrAckTimeout` without closing and leave the case to the
  watchdog. A broker that withholds acks still answers PINGREQs, so it is
  still caught.
- **Guard:** the probe; `TestSendPermitWaitIsBoundedAndRecovers` must stay
  green. **Break:** no. **Coordinator:** no.

### MQ-P2-bound-04 — writes against a broker that stops reading ignore the caller's ctx

- **Where:** `adapter_tcp.go:996` (`sendMu.Lock`, not ctx-aware),
  `:1009` (write deadline = AckTimeout only); `:960` (`Disconnect` writes
  its DISCONNECT under `connMu` before the ctx-bounded wait at `:964-971`);
  `publish.go:86-87` (QoS 0 → `writeFrame`, no ctx); `adapter_tcp.go:607`
  (`stop()` of the ctx `AfterFunc` runs before the replay at `:645-646`).
- **Claim:** with a broker that has stopped reading (or a writer holding
  `sendMu` in a full socket), each of these blocks for up to AckTimeout
  (default 20 s) regardless of a shorter ctx: `Disconnect(ctx)` (and so
  `Lifecycle.Stop(ctx)`), a QoS 0 `Publish(ctx)`, and `Connect(ctx)` while
  it replays a resumed session — the last one also past `DialTimeout`,
  whose doc says one budget covers the whole connect. Bounded, not a hang.
- **Reference:** `Disconnect` doc "waits — bounded by ctx" (`adapter_tcp.go:938-950`);
  `TCPConfig.DialTimeout` doc (one budget for dial, TLS and CONNECT/CONNACK,
  `adapter_tcp.go:538-539` comment).
- **Measured:** `TestX1ProbeDisconnectHonoursCtxWhenBrokerStopsReading`
  (200 ms ctx → 1.97 s, AckTimeout 2 s), `TestX1ProbePublishHonoursCtxWhenBrokerStopsReading`
  (→ 1.88 s), `TestX1ProbeConnectHonoursCtxDuringReplay` (→ 2.37 s, DialTimeout 2 s).
- **Proposed fix:** plumb the caller's ctx into `writeFrame` (internal):
  `sendMu` becomes a one-slot channel semaphore taken in a `select` with
  `ctx.Done()`, the write deadline is the earlier of AckTimeout and the ctx
  deadline, a `context.AfterFunc` poisons the deadline on cancel (a cut
  write tears the link down, as today). `Disconnect` may simply poison the
  socket when its ctx ends (it is closing anyway). `Connect` keeps the
  dial `AfterFunc` armed until the replay is done.
- **Guard:** the three probes. **Break:** no. **Coordinator:** no.

### MQ-P2-sess-05 — a read loop straddling a resumed reconnect frees a live identifier (note, to X3)

- **Where:** `pump.go:59-73` (the `isStopping` check before dispatch),
  `pump.go:469-476` (`storeContains` → `Delete` → `ids.ReleaseAt(id, l.idGen)`);
  `adapter_tcp.go:724-736` (a resumed session keeps the id generation:
  `ids.Reset` only on a discarded session).
- **Claim (inferred):** a read loop that passed the `isStopping` check with
  a PUBACK for id `n`, then is descheduled while its link is torn down and a
  reconnect resumes the session and replays `n` as DUP, deletes the stored
  entry and frees `n` under the unchanged id generation. The DUP's PUBACK
  on the new link then finds no entry (its permit, booked in the new quota
  generation, is never released), and a new `Publish` may reuse `n` while
  that PUBACK is still on its way. The comment at `pump.go:68-70` claims the
  id release survives the race "on its own"; on a resumed session it does
  not. Window: nanoseconds with `memStore`, longer only with a slow store
  (not pluggable today, MQ-P1-api-110).
- **Proposed fix:** release against the quota generation too (a resumed
  session bumps it), or re-check `isStopping` after the store lookup.
- **Guard:** a whitebox test with a gated store (`saveGatedStore` pattern,
  `review_round6_test.go:98-115`). Handed to X3 (generation checks across a
  reconnect). **Break:** no. **Coordinator:** no.

### MQ-P2-peer-06 — a broker that acknowledges just enough is never judged stalled (note)

- **Where:** `session.go:385` (any release during the wait clears "stalled").
- **Claim (inferred):** a broker that withholds the acknowledgement of some
  exchanges and acknowledges others keeps the withheld permits for the
  connection's lifetime; with RM `r` and `r-1` withheld, the client runs on
  one permit and every `Publish` still returns within AckTimeout. The
  client cannot do better on the same connection (§4.4 [MQTT-4.4.0-1]
  allows re-sending only on a new connection), and a slow broker looks the
  same. Accept; document on `TCPConfig.AckTimeout` or the README flow-control
  section that the close happens only when no permit at all comes back.
- **Break:** no. **Coordinator:** no.

## Walked and found sound

| Attack | Holds because | Evidence |
| --- | --- | --- |
| Packets where the CONNACK belongs (DISCONNECT, AUTH, PUBLISH, PINGRESP) | `adapter_tcp.go:574-577` refuses any non-CONNACK first frame with `ErrProtocolViolation`, no link | `TestX1ProbePreConnackPacketsFailConnect` (green) |
| CONNACK never comes | one `DialTimeout` deadline on the socket, `adapter_tcp.go:538-555` | `TestX1ProbeSilentBrokerBoundedByDialTimeout` (green); `TestConnectCancelledContextAbortsConnackWait` |
| A second CONNACK | `pump.go:226-238` → DISCONNECT 0x82, teardown | `TestX1ProbeSecondConnackTearsDown` (green) |
| CONNACK limit values out of range (Receive Maximum 0, Maximum QoS ≥ 2, Retain/Wildcard/SubID/Shared ≥ 2, Maximum Packet Size 0 or < 6) | decoder range checks `protocol/properties.go:513-544`; `validateConnackLimits` `adapter_tcp.go:1338-1358` | `TestValidateConnackLimits`, `TestConnectRejectsZeroReceiveMaximum`, `TestTinyBrokerPacketSizeIsRefused` |
| CONNACK lies about Maximum QoS, Retain, Wildcard/SubID/Shared availability | refused locally in `Publish`/`Subscribe` (`publish.go:68-75`, `:281-285`); replay drops/skips (`adapter_tcp.go:815-846`, `:858-868`) | `TestReplayDropsWhatTheNewSessionCannotCarry`, `TestReplaySkipsSubscriptionTheBrokerCannotCarry` |
| Session Present 1 against a clean start | refused, DISCONNECT 0x82 on 5.0 (`adapter_tcp.go:593-606`, `:690-698`) | `TestConnectRefusesSessionPresentAfterCleanStart` |
| Session Present toggling between reconnects | `applySession` resets store, ids and quota on SP 0 (`adapter_tcp.go:724-736`); waiters were failed at teardown | `TestSessionReplayResumedSessionResendsPublishAndPubrel`; reading |
| Server Keep Alive 0 / tiny / huge | used as the spec requires ([MQTT-3.2.2-21]); 0 turns pings off (`adapter_tcp.go:1428-1442`) | `TestServerKeepAliveZeroDisablesPings`, `TestLifecycleServerKeepAliveOverridesPingCadenceAndWatchdogStillTrips` |
| Topic alias 0, above the maximum, unknown; empty topic without alias | `pump.go:297-316` → 0x94; decoder `protocol/publish.go:162-168` | `TestInboundUnknownTopicAliasDisconnects0x94`, `TestDispatchTopicAliasExceedsMaximumDropsConnection` (the memory bound per alias table is MQ-P0-bound-19's phase-3 doc row) |
| Acks for ids never sent, sent twice, of the wrong kind | unknown → no state change, rate-limited warning (`pump.go:469-473`); PUBACK for QoS 2 / PUBREC for QoS 1 → 0x82 (`pump.go:430-439`); class-typed waiters (`adapter_tcp.go:1113-1134`); rotating id allocator (`session.go:219-237`) | `TestUnknownAckWarningsAreRateLimited`, `TestAckOfTheWrongQoSIsAProtocolError`, `TestForgedSubackDoesNotCompletePublish` |
| PUBREL / PUBREC storms for unknown ids | answered 1:1 with 0x92 (`pump.go:402-405`, `:525-526`), no state | `TestUnknownPubrelIsAnsweredWithNotFound`, `TestUnknownPubrecIsAnsweredWithPubrel` |
| Frames from a dead link after a reconnect | `isStopping` drop (`pump.go:59-73`); generation-checked releases (residual window: sess-05) | `TestBlockedHandlerDoesNotPoisonNextSession` |
| DISCONNECT / AUTH mid-session, during replay | replay runs before the read loop; the queued frame is read afterwards → teardown (`pump.go:210-225`) | `TestInboundAuthTriggersProtocolErrorAndDrop`, `TestMockBrokerInjectDisconnectAuthRawFrame` |
| Broker stops reading: what bounds the send path | AckTimeout write deadline under `sendMu`, teardown on failure (`adapter_tcp.go:1009-1018`); keep-alive PINGREQ shares it | `TestWriteFrameDeadlineTearsDownWedgedSocket`; ctx gap is bound-04 |
| Inbound QoS 2 beyond our Receive Maximum | 0x93, per-link count | `TestInboundQoS2BeyondReceiveMaximum` |

## Carried rows

| Row | Disposition |
| --- | --- |
| MQ-P0-read-60 rest | **confirmed → held: MQ-P2-bound-01.** Measured on a trickling link: the watchdog tears the connection down while the frame is still arriving, for the 3.1.1 skip path and for a frame within the limit alike (`TestX1ProbeSlowFrameKeepsTheLinkAlive`, red, 121 ms at a 40 ms ping interval) |
| MQ-P1-bound-105 (fixed `b3c557a`) | **fix holds for its claim:** the permit wait is bounded (`TestSendPermitWaitIsBoundedAndRecovers`); a broker that never acknowledges gets one close per AckTimeout, never a tight loop, also on a resumed session whose replay refills the quota (`TestX1ProbeNeverAckingBrokerLoopIsPacedByAckTimeout`, green: 8 closes/s at AckTimeout 100 ms, each cycle one AckTimeout). Attacks on it: false positive on a healthy link when the client's own read loop is blocked → MQ-P2-peer-03; dodge by partial acknowledgement → MQ-P2-peer-06 (note). Its regression tests join X1's guard set unchanged |

## Appendix: held rows, published with the phase 2 pull request

From `held/phase-2-X1-held.md`; the fixes merge with this pull request (`phase-2-register.md`).


Held until the fix merges (brief, "Held"). Public report:
`notes/review/2026-11-28/phase-2-X1.md` lists this row by ID and severity only.
HEAD `416f9f0`.

### MQ-P2-bound-01 — a frame that is still arriving trips the PINGRESP watchdog; on 3.1.1 a large retained message keeps the client reconnecting

- **Severity:** medium (a broker, or a publisher on a subscribed topic where
  the broker accepts large messages, keeps an MQTT 3.1.1 subscriber in a
  reconnect loop in which it never gets past the message; the 3.1.1
  oversized-skip of MQ-P0-bound-20 was meant to end exactly that loop).
- **Where:** `pump.go:43` (`ReadFrame` reads a whole body, no progress
  stamp); `pump.go:154`, `:167` (`skipOversizedPublish` copies up to the
  3.1.1 maximum of 256 MB in one `io.CopyN`); `pump.go:172` (the
  outstanding-ping count is reset only after the whole frame);
  `pump.go:208-209` (otherwise only a PINGRESP resets it);
  `pump.go:878-889` (teardown at `pingTimeoutThreshold` = 2 outstanding,
  i.e. two to three ping intervals after the last reset);
  `adapter_tcp.go:1428-1442` (interval = KeepAlive/2, floor 30 s → 15 s).
- **Claim:** the watchdog counts frames, not bytes. While one frame is on
  the wire the broker's PINGRESPs queue behind it (a broker cannot
  interleave inside a frame), so any frame whose transfer takes longer than
  about two ping intervals ends a connection over which data is flowing.
  With the default keep-alive that is 30–45 s: a 256 MB PUBLISH skipped as
  oversized on 3.1.1 needs about 6–9 MB/s (≈ 50–70 Mbit/s) to finish in
  time; a 1 MiB frame within the default limit needs about 35 KB/s.
- **Failure path (3.1.1):** a retained PUBLISH of, say, 200 MB on a
  subscribed topic → each connect re-subscribes (`replaySubscriptions`), the
  broker replays the retained message → the watchdog fires before the copy
  ends → `ping_timeout`, `ConnectionLost` → the connection lived longer than
  `FlapWindow` (10 s), so `Lifecycle` reconnects at once with the backoff
  reset → the replay starts again. No other message on that client is
  delivered after the big one, and each cycle pulls up to 45 s of data. On
  5.0 the oversized case ends with 0x95 and a conforming broker discards
  the message for this client (MQTT 5.0 §3.1.2.11.4 [MQTT-3.1.2-24], [MQTT-3.1.2-25]), so 5.0 is
  reached only through a slow link and a frame within the configured
  limit.
- **Reach:** go-zendure2mqtt's cloud link is pinned to 3.1.1 and subscribes
  QoS 0 with `CleanStart: true`
  (`consumers/go-zendure2mqtt/internal/zendure/cloud/source.go:195-206`,
  `:284`); its TLS verification is off by default (`:190`), so an on-path
  party can also inject the frame. openccu-loom's operator option
  `north.mqtt.protocol_version: "3.1.1"` (`cmd/openccu-loom/daemon_north.go:508-539`).
- **Reference:** MQTT 3.1.1 §3.1.2.10 and MQTT 5.0 §3.1.2.10: "If a Client
  does not receive a PINGRESP Packet within a reasonable amount of time
  after it has sent a PINGREQ, it SHOULD close the Network Connection" — a
  SHOULD with a "reasonable" time, which a frame still arriving does not
  make unreasonable; owner decision 24 (the 3.1.1 skip reads the limit as
  a permanent policy, so a skipped message must not cost the connection).
- **Measured:** `TestX1ProbeSlowFrameKeepsTheLinkAlive` in
  `/tmp/claude-1000/-home-markus-Dokumente-GitHub/a8e291ff-37d8-4fd2-8648-04e0e927c631/scratchpad/p2/X1-probe/zz_probe_x1_test.go`
  — red for both subtests ("oversized skipped on 3.1.1", "within the
  limit"): "connection torn down after 121ms while the frame was still
  arriving (ping interval 40ms)"; the trickle delivers 60 KiB in ~600 ms and
  queues the PINGRESPs behind the frame.
- **Proposed fix (smallest):** count bytes read as liveness. Put a counting
  reader between the socket and `link.r` (`l.bytesIn atomic.Uint64`); in
  `keepAliveLoop`, when `bytesIn` advanced since the previous tick, reset the
  outstanding count before judging it. A sender that trickles is no worse
  than one that answers PINGREQs, so no new exposure. The same counter
  serves MQ-P2-peer-03's fix (the send-quota stall detector must not fire
  while the read loop is busy with a long frame either, or the 3.1.1 skip
  loops through `send_quota_stalled` instead of `ping_timeout`).
  Alternatively, for the 3.1.1 skip only: copy in chunks and reset
  `outstandingPings` after each chunk (`pump.go:167`), which leaves the
  within-limit case open.
- **Guard:** the probe, plus a variant that trickles nothing after the
  header (the watchdog must still fire — a stalled sender stays caught).
- **Break:** no. **Coordinator:** no (no public API, wire or credential
  path). Commit wording: "a frame still being received counts as
  liveness".
