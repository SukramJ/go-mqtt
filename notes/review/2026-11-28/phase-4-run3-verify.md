# Phase 4, run 3 (narrow) — verifier

- **Input:** `notes/review/2026-11-28/phase-4-run3-D.md`, `held/phase-4-run3-D-held.md` (HEAD `7735c67`).
  Probes `scratchpad/p4/run3-D-probe/`, `run3-D-probe-pre/`, `run3-D-mut/`. Verifier IDs `MQ-P4-<theme>-380…399`.
- **HEAD moved while I verified:** the coordinator committed `826405d` (api-303, test-305 lift, docs-306)
  on `review/p4`. Rows are judged at `7735c67`; the `826405d` fixes are checked separately (below).
- **Own copies** (all under `/tmp/claude-1000/-home-markus-Dokumente-GitHub/636e2453-d215-45e0-8bda-6f5a3edfb1c4/scratchpad/p4/`):
  `run3-V-probe/` (archive `7735c67` + D's three probe files + `zz_probe_v3_test.go`, `zz_probe_v3c_test.go`),
  `run3-V-probe-pre/` (archive `5cd21c2` + the same V probes), `run3-V-mut/` (option C watchdog),
  `run3-V-fix/` (`7735c67` + `git diff 7735c67 826405d` + `zz_probe_v3api_test.go`), `run3-V-fix-M1/`, `run3-V-fix-M3/`
  (idleSince clause mutations on `826405d`), `run3-V-mut302A/`, `run3-V-mut302B/` (sess-302 shapes).
  All `GOMAXPROCS=1 go test -p 1 -count=1 -run '<name>' .`; the sess-302 runs under `-race`.

## Re-run of D's probes at `7735c67` (own copy)

| Probe | D says | Verifier |
| --- | --- | --- |
| `TestZZD3DribblingWithholderEvadesStall` | red | red (3.07 s, no DISCONNECT) — confirmed |
| `TestZZD3CrossLinkCleanupIsNotSerialised` | red | red (returns at once, `ErrConnectionLost`) — confirmed |
| `TestZZD3SchemeErrorCarriesUsername` | red | red (`unsupported scheme "admin"`; `admin@…` and `s3cret@…` redacted) — confirmed |
| `TestZZD3RestartFailingBehindBowedOutStartLeaksSession` | red | red (1 Disconnect, started false, no loop) — confirmed |
| `TestZZD3IdleGapThenSlowFrameIsNotAStall` | green | green — confirmed |
| `TestZZD3SilentWithholderIsNotJudged` | green | green — confirmed |

## Verdict per row

| ID | D | Verifier | Status |
| --- | --- | --- | --- |
| MQ-P4-bound-301 | note, held | **note confirmed**; accept and document is right (bound-380) | held |
| MQ-P4-bound-380 | — | note: the hybrids do not close the class; measured | held (with 301) |
| MQ-P4-sess-302 | note, held | **note confirmed**; proposed shape works (measured), residual small; fuller shape measured too | held |
| MQ-P4-api-303 | low | **low confirmed**; fixed in `826405d`, fix checked, right | fixed |
| MQ-P4-conc-304 | note | **note confirmed**; unreachable with `TCPClient` (`adapter_tcp.go:637`, `:1241` connMu; B would get `ErrAlreadyConnected`) | open |
| MQ-P4-test-305 | low | **low confirmed**; lifted in `826405d` (`review_round9c_idle_test.go`), guards bite (M1, M3 red) | fixed |
| MQ-P4-docs-306 | note | **note confirmed**; fixed in `826405d` (`adapter_tcp.go:387-392`) | fixed |

No new high, no new medium. No severity changed.

## MQ-P4-bound-301 — calibration

**What the client loses (measured and inferred).** Against a dribbling withholder the connection becomes a
zombie: `IsConnected()` stays true, every QoS>0 Publish waits out `AckTimeout` (or its ctx) and returns
`ErrAckTimeout`, inbound delivery stops behind the frame that never completes, and `Lifecycle` never reconnects.
Nothing hangs past `AckTimeout`, nothing is lost or corrupted, and no credential is read. A reconnect would reach
the same broker. An on-path attacker on tcp:// can do the same, but it can also just drop the traffic.

**Did the pre-wave rule really catch it? Only partly (measured).**
- Publishing client, one frame dribbled: caught at `5cd21c2`, missed at `7735c67` (D's probe). Confirmed.
- **Publish-free client (subscriber only)**: `TestZZV3DribblerWithoutPublishStaysUp` (`zz_probe_v3_test.go`) is
  green at **both** `7735c67` and `5cd21c2`: no permit wait means no stall verdict, and the bytes satisfy the
  watchdog (`pump.go:1123-1126`, by design since bound-105). So the zombie state existed before the wave for
  every client that does not publish. The wave narrowed the pre-wave cover only for publishing clients.
- **Chained small-frame dribbler** (bound-380, `TestZZV3SmallFrameDribblerEvadesFrameWatchdog`,
  `zz_probe_v3c_test.go`): 6-byte QoS 0 PUBLISHes, one byte per 30 ms, with each frame's last byte written
  together with the next frame's first byte, so `Buffered() > 0` at every boundary (`pump.go:46`). The probe
  is green (connection survives) at `7735c67`, red (closed in 0.3 s) at `5cd21c2`. An unchained stream of the
  same frames *is* caught at `7735c67` (the loop is idle at some verdict), so chaining is what keeps the read
  loop busy.

**Does a non-hostile peer dribble? No (inferred).** `readMeter` counts plaintext MQTT bytes
(`progressReader` wraps the post-TLS conn, `adapter_tcp.go:710-711`), so TLS records add no noise. No
WebSocket transport is supported (`supportedScheme`). A proxy or middlebox forwards bytes; TCP keepalives carry
no payload. A slow or congested link looks like a dribbler but finishes its frame, and that is exactly
bound-201's case, where cutting is wrong (acks queued behind the frame, so reconnect, resend, cut again).

**Options, smallest safe shape each:**
1. **Accept and document (recommended).** One sentence in the `AckTimeout` doc (`adapter_tcp.go:130-133`) and the
   `CHANGELOG.md:135-146` line: "… nor a broker that keeps a packet arriving: the read loop is then busy, and the
   keep-alive watchdog counts its bytes as liveness". Guard: none. D's probe and the two V probes, inverted, can
   document the boundary if wanted.
2. **Frame age (judge a frame still arriving after k×AckTimeout).** The smallest shape needs a first-byte stamp:
   `readMeter.start` set by `progressReader.Read` on the first byte after the boundary (or at the boundary when
   `Buffered() > 0`), cleared after `ReadFrame`, plus a second clause in `publishAcked` (`publish.go:180`):
   `stall.stalled && (l.idleSince(since) || frameAge > k*AckTimeout)`. That is about 15 lines. **It does not
   close the class (inferred, same reasoning as measured for C):** the chained dribbler finishes a frame every
   150 ms, so every frame stays young. **Cost:** bound-201's livelock comes back for any healthy frame slower
   than k×AckTimeout (k=3 with the 20 s default: 1 MiB below ~17 kB/s).
3. **Watchdog counts frames after N ticks.** Prototyped in `run3-V-mut/` (`pump.go` keepAliveLoop:
   `frameless` ticks since `frameAt` moved; bytes reset `outstandingPings` only while `frameless < 8`; about 8
   lines). Measured: closes D's single-frame dribbler and the publish-free one; the bound-201 set
   (`TestSlowInboundFrameIsNotAStall`, `…DoesNotLoopReconnects`, `TestSmallFrameThenSlowFrame…`,
   `TestStallRuleHolds…`, idle-gap, silent) stays green. **It does not close the class:** the chained
   small-frame dribbler survives it (measured). **Cost:** bound-105 comes back for any healthy frame longer than
   (N+2)×pingInterval (KeepAlive 60 s, N=8: about 5 min; 1 MiB below ~3.5 kB/s). The tests do not reach this,
   because their frames last under one ping interval.

**Conclusion.** A rule keyed on read-loop state (bytes, frame boundaries, frame age) can always be evaded at tens
of bytes per second, because a hostile broker can keep the read loop "inside a young frame". Only a rule that
ignores read state closes the class, and that is the pre-wave rule, which brings back bound-201. Option 3 is a cheap
partial liveness gain (it closes the single-frame zombie, including publish-free links) and carries a real slow-link
risk. Recommendation: **accept and document**, severity note, held until the PR publishes.

## MQ-P4-api-303 — fix check (`826405d`)

The fix (`adapter_tcp.go:651-656`): when the scheme is unsupported and the raw `BrokerURL` contains `@`,
the error is `unsupported scheme (userinfo redacted)`; otherwise the scheme is still quoted. This is the
smallest shape that keeps api-249's intent and matches `brokerURLError`'s rule (`:2023`). Measured in
`run3-V-fix/` with `TestZZV3SchemeErrorEdgeCases`: no part of userinfo in the error for `tok3n:s3cret@broker:1883`,
`tok3n:s3cret@broker`, `Tok3n:pw:x@h:1` (url lower-cases the scheme; still redacted), `tok3n%40x:s3cret@h:1`,
`tok3n:s3cret@`, `1tok3n:s3cret@h:1` (parse error → `brokerURLError`), `tcp://…@h`, `mqtt://tok3n@h`, and
`…@h:1/p?q#f`. All return `ErrBadBrokerURL`. `broker:1883` still names `"broker"`. D's probe,
`TestUnsupportedSchemeErrorNamesNoUserinfo`, `TestSchemelessBrokerURLIsBad` and `TestBrokerURL*` are green. A
fixed text for every unsupported scheme would also be safe, but it loses api-249's hint for `ws://` and similar
schemes; not needed.

## MQ-P4-test-305 — lift check (`826405d`)

On `826405d`, mutation M1 (drop `readProgress()+1 == idle`, `pump.go:1037`) turns
`TestIdleGapThenSlowFrameIsNotAStall` red. M3 (drop `frameAt > since`) turns `TestSilentWithholderIsNotJudged`
red. Each guard bites alone. Closed.

## MQ-P4-sess-302 — shape check

- **Proposed shape A** (`g := l; if cur := c.link.Load(); cur != nil && cur.quotaGen == quotaGen { g = cur }`,
  then `g.settleMu`), prototyped in `run3-V-mut302A/` (`publish.go:281-287`, +4 lines): D's probe turns green
  (the cleanup waits 300 ms for the held guard). `TestPubrecDuringFailedWriteCleanupLeavesNoPhantomPubrel` and
  `TestPublishOnATornDownLinkReportsConnectionLost` (MQ-P2-err-105) stay green, and `-race` is clean.
  `cur.quotaGen` is written before `c.link.Store` (`adapter_tcp.go:778`, `:821`), so reading it after `Load`
  is ordered. **Residual:** from `applySession`'s generation bump (`:771`) to `c.link.Store` (`:821`) the
  pointer still points nowhere useful, and that span includes `replaySession` and `replaySubscriptions`, so it
  is not only a few instructions. A cleanup in that span falls back to the old guard. The new read loop starts
  only after the store (`:832`), so an overlap needs a cleanup that is still inside its critical section of a
  few instructions when the loop starts and when a PUBREC for that identifier arrives. That window is strictly
  smaller than today's and of the same order as the residual the comment at `publish.go:262-271` already accepts.
- **Full-close shape B** (prototyped in `run3-V-mut302B/`, about 20 lines, internal only): the quota binds the
  guard to its generation. `quota.seedOwned(…, guard *sync.Mutex)` stores it under `q.mu` with the gen bump
  (`session.go:491-500`), and `guardAt(gen)` returns it only while `gen` is current. `applySessionFor(result,
  &l.settleMu)` is called from Connect (the link already exists, `adapter_tcp.go:765`), and the existing
  `applySession(result)` delegates with nil, so the tests keep their call shape. The cleanup locks
  `guardAt(quotaGen)` and falls back to `&l.settleMu`. Measured: the same three tests and the replay set are
  green under `-race`. No residual: the guard and the generation change in one step.
- **Verdict:** note confirmed. Shape A is the smallest and measured; its residual is negligible. Shape B is the
  clean one at about 5× the lines in session code, the riskiest area of the fix waves. Recommendation: **A**.
  Either way the guard is D's probe, inverted. Needs coordinator: yes (session code).

## Convergence verdict

Run 3 confirms **0 new high, 0 new medium** (2 low: api-303, test-305, both already fixed in `826405d`; notes
bound-301/-380, sess-302 held; conc-304, docs-306). By decision 51's rule **phase 4 is done**. What remains are
note-level decisions and one docs and one small code change. No run 4 is needed unless the owner picks option 2
or 3 for bound-301, because either would change flow-control code again and should then get a narrow run.

## Fix groups

- **Coordinator (done):** api-303, test-305, docs-306 — `826405d`, checked above.
- **Coordinator:** bound-301 documentation sentence (`adapter_tcp.go:130-133`, `CHANGELOG.md`); sess-302 shape A
  (`publish.go:281-287`) plus the inverted D probe as a test. Both held until the PR publishes.
- **Implementer:** conc-304 — either the `orphaned` flag (`lifecycle.go:263-270` → B's failed-first-connect branch
  `:252-258` disconnects), plus D's probe as a test, or the CHANGELOG wording only ("while no newer Start is
  connecting or connected", `CHANGELOG.md:366-374`).

## Owner questions (wizard; recommendation first)

1. **bound-301 (dribbling withholder):** (a) *Accept and document* — recommended: no rule keyed on read state
   closes the class (measured), and the publish-free case was never covered; (b) watchdog counts frames after N
   ticks: closes single-frame zombies, brings bound-105 back for frames > ~5 min, needs a narrow run 4; (c) frame
   age k×AckTimeout: does not close the class, brings bound-201 back for slow links; not advised.
2. **sess-302 shape:** (a) *Shape A, lock the current link's guard when it owns `quotaGen`* — recommended: 4
   lines, measured, residual negligible; (b) shape B, quota-owned guard: no residual, about 20 lines of session
   code; (c) accept as a note, documented beside the existing residual comment.
3. **Scope for the rest:** (a) *conc-304: CHANGELOG wording only; everything else as fixed; close phase 4 and go
   to the lift wave* — recommended; (b) also implement conc-304's `orphaned` flag (implementer); (c) leave conc-304
   open as a note in the register.
