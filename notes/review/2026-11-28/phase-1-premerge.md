# Phase 1 pre-merge read — go-mqtt

Held in `held/` until the fix merged; published with the phase-1 pull request. Reader: one Opus agent, 2026-11-29, read-only on the
worktree. Range `7d8d646..d28da70` (12 commits on `review/p1`). Inputs:
`held/phase-1-verify.md` §4–5, `decisions.md` rows 31–35, `phase-1-{P,S,G}.md`,
the untracked `phase-1-register.md`. No gate run (coordinator runs them).

Probe: `…/scratchpad/p1/PM-probe/` (`git archive HEAD`), `pmprobe_test.go`,
`GOMAXPROCS=1 go test -p 1 -count=1 -run TestPMProbe .`.

| Probe | Result at HEAD |
| --- | --- |
| `TestPMProbe160EmptyClientIDReconnectLoop`: 3.1.1, `ClientID ""`, `CleanStart false`, `Lifecycle`, TCP reset after Start | first connect ok; 13 reconnect attempts in 0.6 s, every one `ErrInvalidConfig`, `IsConnected` false (**measured**) |

## 1. Decision rows

| Row | Verdict | Evidence |
| --- | --- | --- |
| 31 bound-105 | **fixed as decided** | `publish.go:102-110` (`acquireWithin(ctx, AckTimeout)`, stalled → `protocolError(l, 0x80)`); `session.go:342-392` (stalled = no release, no reset, no fail, avail 0 across the wait). Guard `TestSendPermitWaitIsBoundedAndRecovers` (`review_round6_test.go:28`) hangs to the test timeout without the bound and fails on `ConnectionLost` without the teardown; unit pair `:66`, `:93`. Reasoning holds: while avail stays 0 and nothing is released no permit is handed out, so every holder predates the wait by ≥ AckTimeout. A stale `l` cannot be torn down by mistake (gen changes on reconnect → not stalled). |
| 32 api-100 | **fixed as decided** | `breaker.go:442-449` (`ErrNotConnected` neutral, `ErrConnectionLost`/`ErrAckTimeout` counted); neutral path releases the half-open probe slot (`breaker.go:265-276`). `Reset` `breaker.go:185-199`: transition bumps the epoch, closed→closed bumps it by hand, failures/probes cleared, callback queued. Guards `TestBreakerRidesOutAnOutage`, `TestBreakerReset` (incl. retired straggler), `review_round4_test.go:280` flipped. |
| 33 api-101 | **fixed as decided** | `countableReason` `breaker.go:427-435` (0x80/0x83/0x97); table rows for 0x87/0x90/0x91/0x99 false, 0x80/0x83/0x97 and a wrapped 0x97 true. |
| 34 sess-50 | **fixed as decided, doc half partial** | `adapter_tcp.go:391-394` (`cleanStart()`: cfg, `!established`, 5.0 expiry 0), used for the CONNECT bit, the SP=1 refusal (`:588`) and `applySession` (`:720`); `established` set only after a fully successful connect (`:658`). Guard `TestFirstConnectStartsClean` checks the wire bit both ways. "A process restart does not resume" is in `CHANGELOG.md` only — the public `TCPConfig.CleanStart` doc (`adapter_tcp.go:76-79`) and `README.md:28` are unchanged (MQ-P1-doc-162). |
| 35 scope | **met, one row partial** | Groups A–G all present (map in `phase-1-register.md`). Partial: MQ-P1-wire-13 — verify §3 asked for the encoder half too; `protocol/connect.go` still encodes a 3.1.1 empty ClientID with Clean Session 0 (only the root check exists), and that check has a defect (MQ-P1-sess-160). |

Other A–G rows spot-read and fine: err-103, peer-03 (`publish.go:135-150`, release gated on `storeContains`, `:178`), api-150, api-151, sess-102 (`publish.go:357-385`; `ReasonError` keeps), sess-108, err-07, peer-54, sess-51, peer-52, bound-58, peer-55, err-106, conc-107, conc-53, api-109, err-113, api-114, wire-04/05/07, err-08, err-61, api-10, wire-06/12 (docs), api-111.

## 2. New findings

| ID | Sev | Status | One line |
| --- | --- | --- | --- |
| MQ-P1-sess-160 | low | open | 3.1.1 empty ClientID + `CleanStart=false`: first connect succeeds, every reconnect then fails locally with `ErrInvalidConfig` forever (measured) |
| MQ-P1-doc-161 | low | open | `README.md:248-249` still says `ErrNotConnected` and every error reason code count for the breaker — contradicts rows 32/33 |
| MQ-P1-doc-162 | low | open | Row 34's "a restart does not resume" is not on `TCPConfig.CleanStart` / README; `CLAUDE.md` lines stale (quota, connMu end-to-end, resume condition) |
| MQ-P1-conc-163 | low | open | `ConnectWithRetry` stop check is check-then-act: a `Stop` between the check and `Start` still restarts the lifecycle |
| MQ-P1-flow-164 | note | open | replay drop releases a permit even when `inflight > Receive Maximum` clamped the quota to 0 (pre-existing over-credit of the clamp, one more path) |
| MQ-P1-conc-165 | note | open | `Disconnect`: a second concurrent call returns nil while the first's loops still run; with ctx already done the select may report "loops still running" after they exited |
| MQ-P1-api-166 | note | open | `CHANGELOG.md` Unsubscribe line lists four errors; code drops the registration on every non-`*ReasonError` (incl. `ErrPacketIDExhausted`, `ErrPacketTooLarge`, a write error) |

### MQ-P1-sess-160 — deferred config failure on 3.1.1 with an empty ClientID
- `adapter_tcp.go:514-518` tests `!c.cleanStart()`, which is true only once `established` (`:392`). The first connect therefore passes (Clean Session 1, empty id), and every later connect of the same client is refused locally.
- Reference: `ErrInvalidConfig` doc `errors.go:55-59` ("a TCPConfig it can never connect with"); [MQTT-3.1.3-7] (3.1.1). The test `TestEmptyClientIDNeedsCleanStartOn311` (`review_round6_test.go:465`) pins this behaviour as intended.
- Failure path: connect ok → any drop → `Lifecycle.loop` retries `ErrInvalidConfig` with backoff forever (`ConnectWithRetry` is not involved after Start), `IsConnected` false. At `7d8d646` the same config failed on the first attempt (broker return code 2), visible at startup; now it fails after the first drop. **Measured** (probe above).
- Fix (smallest): on 3.1.1 an empty ClientID always starts clean (`cleanStart()` true when `version==V311 && cfg.ClientID==""`), or check `cfg.CleanStart` (not the effective bit) so the first connect fails. Plus the encoder half of wire-13. Guard: the probe as a test. Break: no (zero consumers run 3.1.1 + empty id). Coordinator.

### MQ-P1-doc-161 — README breaker classification
- `README.md:248-253` vs `breaker.go:95-114`, `:442-470`. Decision 32/33 lines exist in `CHANGELOG.md` but the README states the old rule. Fix: replace the paragraph with the `breaker.go` list and mention `Breaker.Reset`. Implementer (doc). Fix before merge.

### MQ-P1-doc-162 — docs that now lag the code
- `adapter_tcp.go:76-79` (`CleanStart` field: no first-connect rule, no restart note); `README.md:28` (feature table "Session resumption").
- `CLAUDE.md`: "`acquire` is ctx-cancellable" (flow-control bullet; now bounded by AckTimeout with a stall teardown); "`connMu` is outermost and serialises Connect/Disconnect end-to-end" (Disconnect now waits outside it); resume condition "not CleanStart" (now "not the first connect"); mock knob list lacks `DropNextUnsuback`; "currently rounds 1-4" (6 exist); fuzz list lacks `FuzzPublishDecodeRoundTrip` (phase-3 row already). Implementer, before merge for the first three.

### MQ-P1-conc-163 — ConnectWithRetry Stop race window
- `lifecycle.go:498-505` reads `stopCount` then calls `s.Start` (`:505`); `Start` (`lifecycle.go:185-194`) does not know the count. A `Stop` that completes in between (stops++, started=false) is followed by a fresh Start → reconnect loop behind a returned Stop. Narrow; **inferred**. Fix: an unexported `startIfNotStopped(ctx, stops)` that checks under `l.mu`. Guard: hook between check and Start. Break: no.

### MQ-P1-flow-164 — over-credit on replay drop
- `adapter_tcp.go:725` `size := max(RM - inflight, 0)`; `dropReplayed` `:826-827` releases unconditionally. With inflight > new RM, each drop (like each ack, pre-existing) adds a permit the clamp never took. **Inferred**. Phase 2 (flow accounting), not a merge blocker.

### MQ-P1-conc-165 — Disconnect after the connMu split
- `adapter_tcp.go:933-955`. A second Disconnect sees `link == nil` and returns nil immediately (before: blocked on connMu until the first's wait ended). `select` on `done` and `ctx.Done()` both ready picks at random. Note; consumers pass bounded fresh ctxs (unifi `main.go:384-390`, zendure/daikin `main.go` 3 s), none checks the error beyond logging.

### MQ-P1-api-166 — CHANGELOG narrower than the Unsubscribe code
- `CHANGELOG.md` Unsubscribe line vs `publish.go:349-356`, `:380-383`. On `ErrPacketIDExhausted` / `ErrPacketTooLarge` the UNSUBSCRIBE never left, the broker keeps the subscription on a live link, and deliveries then find no handler until a clean reconnect. Doc comment is accurate ("any reason other than a broker rejection"); align the CHANGELOG line. Note.

## 3. Concurrency read (sound)
- `quota.acquireUntil`: counters read under `q.mu`; `released` only bumped on a matching gen; several stalled waiters → `teardownLink` `closeOnce`. One `time.NewTimer` per QoS>0 publish even when a permit is free (cost only).
- `connMu` released before Disconnect's wait: teardown still under connMu, so teardown-vs-Connect ordering (`adapter_tcp.go:1033-1047`) holds; old read loop releases against its own generations.
- `Breaker.Reset` epoch: sound (above).
- Lifecycle `stops`: under `l.mu`; see conc-163.
- `OnResubscribeError`: `go cb(...)` per failure (`adapter_tcp.go:913-917`); unordered, untracked by any wait group, may run after Disconnect returned — documented "own goroutine"; fine.
- `replaySession` drop: `l.quotaGen`/`l.idGen` captured after `applySession` (`:631-632`), before replay (`:640`) — correct generation; see flow-164.
- peer-52 `storedPublishQoS` on the read loop: `memStore.Get` O(1) under `store.mu` (leaf); a PUBREC-converted entry is `StoredPubrel` so a duplicate ack falls to the old unknown-id path. Sound.
- `established`/`assignedID` read and written only under `connMu` (all callers inside Connect). Sound.

## 4. e2e under "first connect starts clean"
All resumption scenarios reuse one `TCPClient` across the drop: `e2e/session_test.go:25-75` (proxy sever, `SessionPresent` false first then true), `:100-160` (QoS 2 across sever), `e2e/v5features_test.go:20-70` (graceful Disconnect then Connect on the same client). The first connect was already expected to report SP=0 with unique ClientIDs; the second connect resumes (`established` true). `TestV5ReceiveMaximumBurst` (`:140`) stays green: AckTimeout 8 s, permits are released continuously. **They still hold** (inferred; e2e not run).

## 5. Held wording (MQ-P1-bound-105)
Commit messages, `decisions.md` rows 31–35 and the `CHANGELOG.md` lines describe the remedy only — clean. Hits (trigger described):
1. `review_round6_test.go:24-27` — "with every send permit held by an exchange the broker never acknowledges, a QoS 1 Publish returns [ErrAckTimeout] within AckTimeout **instead of waiting for ctx**" — names trigger and pre-fix symptom. Reword to "the send-permit wait is bounded by AckTimeout and a stalled quota closes the connection".
2. `publish.go:96-101` — "every permit is held by an exchange the broker has left unacknowledged … instead of every later QoS>0 Publish failing the same way on a link that still reports IsConnected" — borderline (condition + symptom).
3. `session.go:342-350` — "held by an exchange whose terminal acknowledgement has been outstanding" — mild, acceptable.
4. Test body `review_round6_test.go:30-41` (Receive Maximum 1 + `DropNextPuback`) is the recipe by construction; unavoidable for a regression test.
Note: `phase-1-register.md:25` says bound-105 is published with this PR, which makes 1–2 moot at merge; they matter only while the branch is public and unmerged.

## 6. Break ledger (decision 21)
Ledger (semantic change of an exported contract, accepted as v1 fixes):
- `Breaker`: `ErrNotConnected` neutral (row 32); reason codes other than 0x80/0x83/0x97 neutral (row 33).
- `TCPConfig.CleanStart=false`: first connect sends Clean Start 1; 5.0 expiry 0 always clean (row 34).
- `TCPClient.Disconnect` / `Lifecycle.Stop` return a ctx error (was always nil).
- `ConnectWithRetry` stops on permanent errors and after `Stop`.
- `Unsubscribe` drops the registration on non-reject failures.
- `protocol` encoders return `ErrProtocolViolation` for topic-rule/No-Local violations; `protocol.MatchTopic` fails closed on mid-filter `#`; `protocol.ReadFrame` returns `io.ErrUnexpectedEOF` mid-frame.
- Will-topic error text now carries `ErrInvalidConfig` (text change).
- 3.1.1 empty ClientID resumable connect refused locally (see sess-160).
v1 behaviour fixes, not ledger: bounded permit wait + stall teardown (matches the existing "bounded by ctx and AckTimeout" doc), done-ctx pre-check, negative timeouts → default, KeepAlive clamp, CONNACK feature flags + local Subscribe refusal, replay drop, PUBACK/PUBREC QoS mismatch, Maximum Packet Size < 6, 3.1.1 AUTH log key, CA error wrap, Subscription-ID restore. Additive: `ErrAckTimeout`, `ErrInvalidConfig`, `Breaker.Reset`, `OnResubscribeError`, `OnDisconnect`, `OnConnectError`, `ConnectResult.*Available`.
