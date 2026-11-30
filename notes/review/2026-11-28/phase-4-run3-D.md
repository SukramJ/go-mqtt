# Phase 4, run 3 (narrow) — unit D: the run-2 fix delta

- **Unit:** D, the run-2 fix delta, peer and caller side (`git diff 5cd21c2 7735c67`, 15 files). IDs
  `MQ-P4-<theme>-301…339`.
- **HEAD:** `7735c67` (branch `review/p4`).
- **Read:** the delta in full (`adapter_tcp.go`, `breaker.go`, `lifecycle.go`, `protocol/errors.go`,
  `publish.go`, `pump.go`, `CHANGELOG.md`, `CLAUDE.md`, the four new or changed test files), and the code
  it touches: `pump.go:36-175` (readLoop, readFrameError, skipOversizedPublish), `:630-690`
  (underLink, handlePubrec), `:880-905` (dispatch), `:990-1040` (readMeter, idleSince), `:1090-1140`
  (keepAliveLoop); `publish.go:160-300`, `:415-430`, `:500-525`; `adapter_tcp.go:121-136`, `:385-440`,
  `:630-660`, `:771-832`, `:1110-1125`, `:1236-1262`, `:1309-1368`, `:1420-1720`, `:1937-1950`,
  `:2019-2034`; `lifecycle.go:180-330`, `:446-458`, `:540-590`; `session.go:320-520`. Inputs:
  `phase-4-run2-{R,C}.md`, `held/phase-4-run2-verify.md`, `held/phase-4-run2-R-held.md` (by reference),
  decisions 38, 49–52; consumers' `BrokerURL` call sites.
- **Probed:** `scratchpad/p4/run3-D-probe/` (HEAD archive + `zz_probe_d3_test.go`,
  `zz_probe_d3gap_test.go`, `zz_probe_d3silent_test.go`); pre-wave comparison `scratchpad/p4/run3-D-probe-pre/`
  (archive of `5cd21c2`); mutations in `scratchpad/p4/run3-D-mut/`. All
  `GOMAXPROCS=1 go test -p 1 -count=1 -run '<name>' .`; the stall, session, lifecycle and URL regression
  set (`TestStallRuleHoldsForShortCallerDeadlines|TestSlowInboundFrame|TestSmallFrameThenSlowFrame|TestPubrecDuringFailedWriteCleanup|TestPublishOnATornDownLinkReportsConnectionLost|TestSubscribeWiresTheConfirmHook|TestSuperseded|TestStartOnAConnected|TestSchemeless|TestBlockedHandler|TestStalledSendQuota|TestQuotaStall`)
  green under `-race` at HEAD.

## Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| held: MQ-P4-bound-301 | note | held | — |
| held: MQ-P4-sess-302 | note | held | — |
| MQ-P4-api-303 | low | open | The scheme-first check quotes the scheme, so `BrokerURL: "user:password@host:1883"` now puts the username in the error text; before, the same URL gave "no host", and every other URL error with `@` is redacted |
| MQ-P4-conc-304 | note | open | The open point of conc-240 holds for a generic `Connector`: A bows out while restart B is still connecting, B then fails, and A's session stays connected with no loop; unreachable with `TCPClient` (Stop's Disconnect serialises on `connMu`) |
| MQ-P4-test-305 | low | open | Two of the three clauses of `idleSince` (byte count, `frameAt`) have no guard: removing either keeps every repository test green; the byte clause guards bound-201's slow-frame case after an idle gap, `frameAt` the documented "sends nothing → not judged" |
| MQ-P4-docs-306 | note | open | The `link.idleRead` comment says it is zero "while it is inside a frame"; it stays set while a frame that began after the wait arrives, only the byte count says so |

No new high, no new medium.

## MQ-P4-api-303 — the scheme error carries the username (low)

- **Where:** `adapter_tcp.go:651-652` (`unsupported scheme %q`, `u.Scheme`), before the userinfo
  (`:654`) and host (`:657`) checks; the redaction policy `brokerURLError` `adapter_tcp.go:2019-2024`
  (any URL with `@` → "(userinfo redacted)"); comment `:648-650` ("Neither error carries the URL").
- **Claim:** `url.Parse("admin:s3cret@broker:1883")` yields scheme `admin` and an opaque rest, `u.User`
  nil. Since api-249 the scheme check runs first and quotes the scheme, so the error is
  `mqtt/tcp: mqtt: bad broker url: unsupported scheme "admin"`. The password never reaches the scheme
  (it stops at the first colon), but the username does — and a token used as username (letters and
  digits, as cloud brokers issue) in full. At `5cd21c2` the same URL failed with "no host" and carried
  nothing. This is the one URL error path left out of the "@ → redacted" policy.
- **Reach:** the URL is operator configuration in the consumers (`openccu-loom/cmd/openccu-loom/daemon_north.go:525`
  `cfg.North.MQTT.BrokerURL`, `go-homeconnect2mqtt/cmd/homeconnect2mqtt/main.go:456` `cfg.MQTTServer`,
  `cfg.MQTTBrokerURL()` in five more); a scheme-less `user:pass@host` is a plausible slip, and a Connect
  error is logged. Trusted caller, misconfiguration only, username only: low.
- **Measured:** `TestZZD3SchemeErrorCarriesUsername` (`run3-D-probe/zz_probe_d3_test.go`): red at HEAD
  for `admin:s3cret@broker:1883` and `admin:s3cret@broker`; the same probe at `5cd21c2` green
  ("no host").
- **Proposed fix (smallest):** do not quote the scheme when the raw URL contains `@` (or never quote it:
  "unsupported scheme"), e.g. reuse `brokerURLError`'s rule for this message. The dial-side message
  (`:1945`) is reached only after the userinfo/host checks and can stay.
- **Guard:** the probe (green after the fix); `TestSchemelessBrokerURLIsBad` stays green (it checks only
  `ErrBadBrokerURL`, so it would not notice either order).
- **Break:** no. **Needs coordinator:** yes (credentials).

## MQ-P4-conc-304 — a restart that fails behind a bowed-out Start leaves A's session (note)

- **Where:** `lifecycle.go:263-270` (A: `started && runs != mine` → return `ErrLifecycleStopped`, no
  Disconnect), `lifecycle.go:252-258` (B's failed first connect clears `started` only), `:271-280`
  (the Disconnect branch A no longer reaches); `CHANGELOG.md:366-374` ("With no newer `Start` live, the
  earlier `Start` still disconnects the session it connected").
- **Claim (the implementer's open point — proven for a generic Connector, struck for TCPClient):**
  Stop runs while A connects; restart B enters its first connect; A's connect succeeds and A checks
  *before* B's connect ends → A bows out. B then fails → `started = false`, no loop. A's session stays
  connected with nothing reconnecting it, behind a Stop that returned and a B that reported an error.
  The `TestSupersededStartSucceedsBehindTheRestart/restart failed` case covers only the other order
  (B fails before A checks, A then disconnects). The CHANGELOG line is literally true ("no newer Start
  live" is false while B is connecting) but promises the cleanup the code skips in this order.
- **TCPClient (inferred, by reading):** unreachable. `Disconnect` takes `connMu` (`adapter_tcp.go:1241`),
  which Connect holds across dial, CONNACK and replay (`:637`). Stop's Disconnect therefore either runs
  after A's Connect and tears A's session down before Stop returns, or runs before it, and then A's
  Connect runs on the runCtx Stop already cancelled and fails at the dial. Either way no A session
  survives Stop, so B never runs beside a connected A. (With A held in an `OnConnect` callback — the
  shape of `TestSupersededStartLeavesTheRestartConnected` — Stop has already disconnected A's session.)
- **Measured:** `TestZZD3RestartFailingBehindBowedOutStartLeaksSession` (gated connector of
  `review_round9i2_test.go:73-107`): red — 1 Disconnect (Stop's), `started` false, no loop.
- **Severity:** note — restart-only (no consumer restarts a `Lifecycle`), only for a Connector whose
  Disconnect does not serialise with Connect (none in the consumers; all use `TCPClient`), and B's
  `Start` returns an error, so the caller knows.
- **Proposed fix (smallest):** A marks the orphan when it bows out (`l.orphaned = true` under `l.mu`);
  B's failed-first-connect branch, still under `runs == mine`, takes the flag and Disconnects. Or
  accept and reword the CHANGELOG line ("… while no newer Start is connecting or connected").
- **Guard:** the probe. **Break:** no. **Needs coordinator:** no (lifecycle-internal).

## MQ-P4-test-305 — two clauses of the new stall rule are unguarded (low)

- **Where:** `pump.go:1037` (`idle != 0 && l.readProgress()+1 == idle && l.frameAt.Load() > since`),
  `pump.go:46-53`; tests `review_round9c_stall_test.go:28-112`, `:113-207`, `:215-295`,
  `review_round9c_test.go:26-52`.
- **Claim:** mutations at HEAD, each run against the stall set (`TestSlowInboundFrame|TestSmallFrameThenSlowFrame|TestStallRule|TestQuota|TestStalled|TestBlockedHandler|TestBusySendQuota|TestPublishHoldsQuota|TestReplayDrop`):
  - M1 drop `readProgress()+1 == idle`: **green**. The bound-201 tests never reach it: in
    `TestSlowInboundFrameIsNotAStall` no frame completes after `since` (the `frameAt` clause decides);
    in `TestSmallFrameThenSlowFrameIsNotAStall` the small frame and the first chunk arrive in one read,
    so `Buffered() > 0` decides. A small frame, an **idle gap**, then the slow frame is the case only
    the byte clause holds.
  - M2 store `idleRead` whatever `Buffered()` says: green (the byte clause subsumes it; a defence only).
  - M3 drop `frameAt > since`: **green**. The documented "a broker that sends nothing in that time …
    is not judged" (`adapter_tcp.go:130`) then flips — every silent withholder is closed — and no test
    notices.
- **Measured:** `TestZZD3IdleGapThenSlowFrameIsNotAStall` (`run3-D-probe/zz_probe_d3gap_test.go`):
  green at HEAD, red under M1. `TestZZD3SilentWithholderIsNotJudged` (`zz_probe_d3silent_test.go`):
  green at HEAD, red under M3. Both in `run3-D-mut/`.
- **Severity:** low — missing guards on the flow-control fix of the class that produced bound-105,
  -180 and -201; behaviour at HEAD is right.
- **Proposed fix:** lift the two probes into `review_round9c_stall_test.go`.
- **Break:** no. **Needs coordinator:** no.

## MQ-P4-docs-306 — `idleRead` comment (note)

- **Where:** `adapter_tcp.go:388-392`. "zero while it is inside a frame or acting on one": `idleRead`
  is cleared only after `ReadFrame` returns (`pump.go:50`), so during a frame that began arriving after
  the wait started it is still set; what says "inside a frame" there is the byte count
  (`pump.go:1037`). Fix: "zero while it reads a frame that was already buffered or acts on one; a frame
  that starts arriving while it waits moves the byte count away from it". Break: no.

## held

- held: MQ-P4-bound-301 (note)
- held: MQ-P4-sess-302 (note)

## Read and found sound

- **bound-201, mechanics.** Only the read loop reads `l.r` (Connect's CONNACK read precedes
  `go c.readLoop`, `adapter_tcp.go:832`), so `Buffered()` and `readProgress()` at `pump.go:46-47` are
  a consistent pair; no bufio read-ahead can land between them. `idleRead` is stored before
  `ReadFrame`, cleared after it, so a verdict sees either the pre-frame stamp with an unchanged byte
  count (truly idle) or a changed count/zero. A handler, an ack write (`sendAck`), `replayNext` and
  the 3.1.1 oversized-PUBLISH skip all run with `idleRead == 0`. `frameAt` per link starts at 0 and the
  quota reseeds `progressAt` on (re)connect, so a fresh link is never judged on an old frame.
  Overflow: `readProgress()+1` wraps only at 2^64 bytes. 3.1.1: same path (MaxInflight quota, PINGRESP
  frames). Withholder that answers PINGREQ: judged exactly as before — `TestStallRuleHoldsForShortCallerDeadlines`
  green under `-race`; its frames (PINGRESPs) arrive after `since`, the loop is idle in between. A silent
  withholder: not judged, as before (`readSince` needed bytes too) and as documented; the watchdog
  closes it after two unanswered PINGREQs. Mid-frame stop without bytes: watchdog, unchanged.
- **sess-202.** `onSuccess` = `confirmSubscription` (`publish.go:424`, `adapter_tcp.go:1636-1646`),
  `subsMu.Lock` under `waitersMu`. Every `subsMu` section (`adapter_tcp.go:1121-1124`, `:1607-1715`,
  `pump.go:888-…`) is a leaf that takes no other lock, and no path takes `waitersMu` under `subsMu`
  (`replaySubscriptions` releases it before `registerWaiter`): no cycle. Order with teardown
  `settleMu → waitersMu → subsMu` is consistent (`teardownLink` holds `settleMu` only around
  `close(stop)`, `failAllWaiters` runs no hook). Abandoned waiters: the hook is skipped (`!w.abandoned`,
  `:1521`), as before the move (the abandoned branch returned first). Lock-order comment `:432-436`
  matches. The window itself stays inferred: reverting the move keeps every Subscribe/Replay test green,
  as run 2 expected (no hook can stop the read loop between the two statements).
- **sess-204.** The cleanup (`publish.go:281-287`) takes `settleMu` after `writeFrameCtx` returned, which
  has released `sendMu` (`adapter_tcp.go:1356`) and already run its own `teardownLink` (`closeOnce`,
  `settleMu` held only around `close(stop)`), so the Publish goroutine holds no lock teardown needs, and
  teardown never waits for a Publish goroutine. `settleMu → store/ids/quota` is the documented order.
  Mutations: dropping the `handlePubrec` re-check (`pump.go:676-678`) or the cleanup's `settleMu` turns
  `TestPubrecDuringFailedWriteCleanupLeavesNoPhantomPubrel` red; re-adding a stop check under
  `settleMu` turns `TestPublishOnATornDownLinkReportsConnectionLost` red — MQ-P2-err-105 holds and is
  guarded. Residual on the cross-link path: held sess-302.
- **conc-240 split** (`lifecycle.go:263-281`): sound for `TCPClient` (see conc-304); the three guard
  cases bite as run 2's M5 required.
- **api-249 / deprecation:** `supportedScheme` matches `dial`'s switch (`adapter_tcp.go:1940-1946`);
  `broker:1883` now reports the scheme (`TestSchemelessBrokerURLIsBad`). `ErrConnectionRefused`
  `Deprecated:` paragraph in decision 46's style; its only producer is in-package.
- **Docs of the delta:** `CHANGELOG.md:135-146`, `adapter_tcp.go:121-136` and `CLAUDE.md:163-170`
  state the rule the code implements (whole packet since, nothing unread, not inside a packet, handler
  or ack write); `breaker.go:63-71` matches the measurement span (verifier); `publish.go:112-123`
  (PublishSize) now names the unchecked broker limits; the lock-order addition is right. Gaps: the
  `idleRead` comment (docs-306) and the CHANGELOG lifecycle line's "live" (conc-304).

## Carried rows assigned to this unit

| Row | Disposition |
| --- | --- |
| MQ-P4-bound-201 (+ test-280) | fixed as decision 50; verified (sound section); guard gaps → test-305; trade-off boundary → held bound-301 |
| MQ-P4-sess-202 (= sess-246) | fixed, sound; no guard possible without a hook (inferred window), accepted as in run 2 |
| MQ-P4-sess-204 (held in run 2) | fixed on the same-link path, guarded; cross-link residual → held sess-302 |
| MQ-P4-conc-240 | fixed for `TCPClient`; open point proven for generic connectors → conc-304 (note) |
| MQ-P4-conc-241 | comment reworded (`lifecycle.go:228-230`), matches `TestStartOnAConnectedClientIsNotAdopted` |
| MQ-P4-api-249 | fixed (scheme first, deprecation); side effect → api-303 |
| MQ-P4-api-242, MQ-P4-api-243 | doc fixes present and correct |
| MQ-P2-err-105 | holds (mutation M7 red) |

---

## Appendix: held material (published with the phase-4 pull request)

### Phase 4, run 3, unit D — held findings

HEAD `7735c67`. Probe dir:
`/tmp/claude-1000/-home-markus-Dokumente-GitHub/636e2453-d215-45e0-8bda-6f5a3edfb1c4/scratchpad/p4/run3-D-probe/`
(`zz_probe_d3_test.go`); the pre-wave comparison is in `.../p4/run3-D-probe-pre/` (archive of `5cd21c2` + the same probe).

## MQ-P4-bound-301 (note, held) — a withholding broker that keeps a packet half-sent is never judged

- **Where:** `pump.go:46-53` (`idleRead` set only at a frame boundary on an empty buffer, cleared after
  `ReadFrame` returns), `pump.go:1035-1037` (`idleSince`: `readProgress()+1 == idle` is false as soon as
  a byte of a new frame arrives), `publish.go:180`; watchdog `pump.go:1123-1126` (any byte read since the
  last tick resets `outstandingPings`); doc `adapter_tcp.go:121-136`, `CHANGELOG.md:135-146`.
- **Claim:** The bound-201 rule judges a stall only while the read loop sits idle between frames. A broker
  that withholds the acknowledgements and keeps one inbound frame permanently half-sent — one byte per
  ping interval is enough, and a frame may be up to `MaximumPacketSize` (1 MiB default) long — is never
  judged: the loop stays inside `ReadFrame`, the byte clause is false at every verdict. The PINGRESP
  watchdog does not catch it either: it counts any byte as liveness (pre-existing, by design since
  bound-105). Before the wave (`readSince` at `5cd21c2`) the same broker was closed by the stall rule,
  because bytes were read since the last progress. A peer that stops mid-frame (no bytes) is still caught
  by the watchdog; this is only the dribbling case.
- **Variant (inferred, safe direction):** on MQTT 3.1.1 an oversized PUBLISH skipped by
  `skipOversizedPublish` (`pump.go:127`) is a complete packet but does not stamp `frameAt`
  (`pump.go:51-53` stamps only on `err == nil`), so a withholding 3.1.1 broker that sends only oversized
  PUBLISHes and no PINGRESP is not judged either.
- **Measured:** `TestZZD3DribblingWithholderEvadesStall` (RM 1, AckTimeout 300 ms, ping interval 100 ms,
  PUBACK withheld, an 8 kB PUBLISH dribbled at 1 byte / 30 ms, short-deadline publishes for 3 s):
  **red at `7735c67`** ("never closed … the stall rule and the watchdog both stay quiet"); **green at
  `5cd21c2`** (`WARN mqtt.tcp.send_quota_stalled` after ~0.3 s, link closed).
- **Severity: note.** Only a hostile broker dribbles; it gains nothing it lacks anyway (it can keep any
  connection useless or close it; Publish still returns `ErrAckTimeout`/the ctx error, nothing hangs,
  nothing is lost; a reconnect would reach the same broker). A buggy broker that loses acknowledgements
  still answers PINGREQ with whole frames and is judged. The trade-off is the one decision 50 chose
  (frames, not bytes, so a slow healthy link is not cut — bound-201's livelock).
- **Proposed fix (smallest):** accept, and say it: the `AckTimeout` doc (`adapter_tcp.go:130-136`) and
  the `CHANGELOG.md` line gain "or that keeps a packet half-sent". A behavioural fix (judge a frame that has
  been arriving for longer than k×AckTimeout) would reopen bound-201 for slow links; not recommended.
- **Guard:** none for accept; the probe documents the boundary. **Break:** no. **Needs coordinator:** yes
  (flow-control wording, decision 50).

## MQ-P4-sess-302 (note, held) — the sess-204 cleanup takes the stale link's guard, not the session's

- **Where:** `publish.go:267-287` (cleanup under `l.settleMu`, `l` the link this Publish loaded),
  `pump.go:671-686` (`handlePubrec`'s rewrite under `underLink` of the link whose read loop runs),
  `pump.go:634-642`.
- **Claim:** The comment at `publish.go:273-279` says the cleanup "runs on a stopping link too: … a
  Publish that acquired after a reconnect's reseed holds the new session's permit" — the MQ-P2-err-105
  case (`review_round7_errors_test.go:22-46`). In exactly that case the store entry, identifier and permit
  belong to the new session, whose read loop serialises on the **new** link's `settleMu`. The cleanup
  locks the **old** link's, so the sess-204 interleaving (check entry → read loop rewrites to PUBREL and
  deletes → cleanup frees identifier and permit with a `StoredPubrel` left behind) stays open on this
  path. Same trigger as sess-204: a broker that acknowledges (PUBREC) an identifier it never received
  inside a few-instruction window, on a Publish whose write hit a link torn down after its permit was
  granted by the new session's reseed.
- **Measured:** `TestZZD3CrossLinkCleanupIsNotSerialised`: teardown, reconnect, hold the new link's
  `settleMu` (the read loop inside `underLink`), call `publishAcked` on the old link → it returns at once
  (`ErrConnectionLost`, cleanup done) while the new session's guard is held: red. The interleaving itself
  is inferred (no hook between the two `storeContains` reads).
- **Severity: note** (as sess-204: needs a hostile broker and a scheduling window; effects — a false
  "delivered", one permit over the broker's own limit — are ones a hostile broker has anyway).
- **Proposed fix (smallest):** lock the guard of the link that owns `quotaGen`:
  `g := l; if cur := c.link.Load(); cur != nil && cur.quotaGen == quotaGen { g = cur }`, then
  `g.settleMu`; the in-lock re-check stays. Residual: between `applySession` (gen bump,
  `adapter_tcp.go:771`) and `c.link.Store(l)` (`:821`) the pointer is nil and the cleanup falls back to
  the old guard; the new read loop starts only after the store (`:832`), so it can overlap only a cleanup
  already under way — a strictly smaller window. A client-level settle mutex for the store rewrite closes
  it fully at more cost.
- **Guard:** the probe, inverted (cleanup must wait for the held guard), with
  `TestPublishOnATornDownLinkReportsConnectionLost` and `TestPubrecDuringFailedWriteCleanupLeavesNoPhantomPubrel`
  green. **Break:** no. **Needs coordinator:** yes (session code).
