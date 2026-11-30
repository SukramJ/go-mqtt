# Phase 4, run 2 — unit C (caller side)

## 1. Header

- **Unit:** C (caller side): `client.go`, `options.go`, `errors.go`, `publish.go`,
  `breaker.go`, `lifecycle.go`, their run-1 regression tests and the e2e harness.
- **HEAD:** `5cd21c2` (branch `review/p4`). IDs `MQ-P4-<theme>-240…279`.
- **Read first:** the run-1 fix wave `git diff 0d6a5b9 5cd21c2` (code, tests, `CHANGELOG.md`,
  `CLAUDE.md`), `phase-4-run1-C.md`, `decisions.md` rows 44–48.
- **Read whole:** `client.go` (239), `options.go` (293), `errors.go` (140), `publish.go` (566),
  `breaker.go` (508), `lifecycle.go` (583), `review_round9c_test.go` (284),
  `review_round9c_session_test.go` (177, timing only), `review_round9i_test.go` (191),
  `protocol/review_round9c_test.go` (41); `e2e/harness_test.go` and `e2e/e2e_test.go` for the
  URL forms (the wave does not touch `e2e/`). Read in part: `adapter_tcp.go` (`Connect` URL
  checks `:625-645`, `dial` `:1907-1925`, `writeFrameCtx` `:1295-1355`, waiters
  `:1460-1535`, `confirmSubscription` `:1618-1628`, `buildConnectResult` `:1810-1831`,
  `buildConnectPacket` `:1700-1725`, `cleanStart` `:513-517`), `session.go` quota
  (`:418-501`) and the `Deprecated:` blocks, `pump.go:693-713`, `protocol/errors.go`,
  `protocol/publish.go:229-250`, `protocol/reason.go:140-160`.
- **Consumers (decision 23, evidence only):** grep of the eight archives for every identifier the
  wave adds, changes or deprecates and for `BrokerURL` construction (section 4).
- **Probed / measured** (probe dir
  `/tmp/claude-1000/-home-markus-Dokumente-GitHub/636e2453-d215-45e0-8bda-6f5a3edfb1c4/scratchpad/p4/run2-C-probe/`,
  `GOMAXPROCS=1 go test -p 1 -count=1`): `zz_probe_C_run2_test.go` (four probes),
  `zz_probe_C_run2b_test.go` (guard proposal for test-244), `zz_probe_C_run2c_test.go`
  (AckTimeout at the deadline); 19 mutations with
  `scratchpad/p4/run2-C-tools/mut.py` (section 5).

## 2. Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P4-conc-240 | low | open | MQ-P4-conc-144's fix incomplete: a superseded Start whose connect *succeeded* now Disconnects the shared connector and tears down the restart's live session; the new `\|\| l.runs != mine` is unguarded (reverting it keeps every test green); the `CHANGELOG.md` Fixed line says the restart is no longer disconnected |
| MQ-P4-test-244 | low | open | MQ-P4-sess-141's fix is unguarded at its call site: reverting `Subscribe` to confirm after the wake keeps the suite green (`TestSubackConfirmsBeforeTheWaiterWakes` builds its own waiter); a guard that bites 5/5 is given |
| MQ-P4-conc-241 | note | open | `Start` on a caller-connected `TCPClient` fails with `ErrAlreadyConnected` (loop not running), while the drain comment `lifecycle.go:220-224` calls this case "adopting" (pre-existing) |
| MQ-P4-api-242 | note | open | `PublishSize` does not apply the broker's Maximum QoS (Publish does): a size where Publish refuses; "the error Publish would return" and "exactly when" overstate by that much |
| MQ-P4-api-243 | note | open | `SlowPublish` doc: the measured time includes the send-permit and write-lock waits (a healthy broker under a burst opens the circuit, measured), a value at or above the caller's deadline disables it, and it is measured after the admission's `OnStateChange`, not "from admission" |
| MQ-P4-sess-246 | note | open | residual window of sess-141, inferred: `onSuccess` runs after the waiter left the map and outside `waitersMu`; a teardown by another goroutine plus a full reconnect in between still skips the filter; the `CHANGELOG.md` line is absolute |
| MQ-P4-test-247 | note | open | wave tests miss two branches: `SessionExpirySeconds` zero on 3.1.1 and "no warning on 5.0" (both mutations green) |
| MQ-P4-test-248 | note | open | `TestQuotaStallVerdictOnContextEnd` third step has a 15 ms margin (5 ms ctx against a 20 ms limit) on loaded macOS/Windows runners (inferred) |
| MQ-P4-api-249 | note | open | `protocol.ErrConnectionRefused` is produced only by the now-deprecated `V3ConnackError` and is not deprecated with it; `BrokerURL: "broker:1883"` (no scheme) now reports "no host" instead of the old "unsupported scheme" |

No high, no medium. Nothing held: no row is reachable by a broker or a publisher.

## 3. Findings

### MQ-P4-conc-240 — the conc-144 fix disconnects the restart's session on the success path (low)

- **Where:** `lifecycle.go:259-273` (`if !l.started || l.runs != mine { … _ = l.connector.Disconnect(ctx); return ErrLifecycleStopped }`);
  `:288-311` (`Stop` waits for no loop of a Start still in its first connect, `loopDone` is nil);
  `CHANGELOG.md:364-367` ("A `Lifecycle.Start` after `Stop` that overlaps an earlier `Start` still
  in its first connect no longer returns `ErrLifecycleStopped` and disconnects").
- **Claim:** the fix makes the failed-connect path of the superseded Start A leave `started`
  alone (correct, guarded) and adds `|| l.runs != mine` to A's success path. On that path A
  cannot tell whose session the shared connector holds: when A's connect succeeded, Stop's
  `Disconnect` (which waits for `connMu`, then tears A's session down) ran, and the restart B
  connected a fresh session and started its loop, A's `Disconnect` tears down B's session. B's
  Start returned nil and no Stop followed it. The window is A's `connectOnce` after `Connect`
  returns — the `OnConnect` callbacks (`lifecycle.go:437-449`), which consumers use for
  announce/resubscribe.
- **Measured:** `TestProbeC2SupersededStartDisconnectsTheRestart` (`zz_probe_C_run2_test.go`,
  real `TCPClient` + mock broker; A's first `OnConnect` blocks; Stop; Start B; release A):
  A returns `stopped during start`, B's session is down right after A unwinds, B's loop
  reconnects only on its timer (300 ms = `InitialBackoff`; a graceful Disconnect sends no
  `ConnectionLost`), `OnConnect` fired 3 times and `OnDisconnect` 0 times.
  Mutation M5 (`|| l.runs != mine` removed): every lifecycle test and
  `TestRestartBehindAnUnwindingStart` green; under it the probe is green too but A then
  installs its own `loopDone` over B's and returns nil after a Stop (the pre-fix behaviour,
  also wrong: a later Stop waits for A's dead loop, not B's).
- **Reach:** none of the eight consumers restarts a `Lifecycle` (run-1 conc-144 reach);
  `ConnectWithRetry` ends on the Stop. Low, not note, because the fix's `CHANGELOG.md` line is
  false for this path and the added clause has no guard.
- **Proposed fix (smallest):** split the check. `runs != mine` → return `ErrLifecycleStopped`
  touching neither the connector nor `loopDone` (B owns both); `!started && runs == mine` →
  Disconnect as today. The one case that then leaks a live session — Stop's `Disconnect` got
  `connMu` before A's `Connect`, A connected, B's first connect got `ErrAlreadyConnected` and
  failed — closes if `start` treats `ErrAlreadyConnected` from its first connect as a
  connected session (see conc-241, same change). Coordinator decides whether the `OnConnect`
  callbacks run for an adopted session.
- **Guard:** the probe as a regression test (B connected after A unwinds), plus a gated-connector
  variant of `TestRestartBehindAnUnwindingStart` where A's connect succeeds (A returns
  `ErrLifecycleStopped`, B's `loopDone` survives: a Stop after it waits for B's loop).
- **Break:** no. **Needs coordinator:** no (lifecycle-internal), yes if conc-241's adoption is taken.

### MQ-P4-test-244 — the sess-141 fix is not guarded where it is wired (low)

- **Where:** `publish.go:404-410` (`confirm` passed to `requestAck`); the test
  `review_round9c_test.go:130-160` calls `registerWaiterOn`/`signalWaiter` itself.
- **Claim:** the test proves that `signalWaiter` runs a hook; nothing proves that `Subscribe`
  passes one. Reverting `Subscribe` to the pre-fix order (pass nil, call `confirm()` after
  `requestAck` returns) restores MQ-P4-sess-141 and keeps the suite green.
- **Measured:** mutation M6, run of `TestSubackConfirms|Subscri|Resubscri|Replay`: green.
  Guard `TestProbeC2SubscribeWiresTheConfirmHook` (`zz_probe_C_run2b_test.go`): a raw
  listener writes SUBACK and a PUBLISH on the same filter in one segment; the handler, on the
  read loop right after the SUBACK, reads `snapshotSubscription("cmd").pending`. Unmutated green
  3/3; under M6 red 5/5 ("the read loop dispatched after the SUBACK while the registration was
  still pending").
- **Fix:** add the guard. At `GOMAXPROCS>1` the mutation may escape it (the woken caller can
  run in parallel); it never goes red falsely, since the fix confirms before the handler runs.
- **Break:** no. **Needs coordinator:** no.

### MQ-P4-conc-241 — "adopting" a connected client fails (note, pre-existing)

- **Where:** `lifecycle.go:220-224` (drain comment: "a [TCPClient] this Lifecycle is adopting
  after a caller-managed connect … hands over an already-signalled channel"); `:248-258`
  (the first connect's error, `ErrAlreadyConnected` included, fails Start).
- **Measured:** `TestProbeC2StartAdoptsAConnectedClient`: `Start` on a connected client returns
  `mqtt/tcp: mqtt: already connected`; no loop runs.
- **Fix:** either adopt (treat `ErrAlreadyConnected` on the first connect as connected; also
  closes conc-240's leak case) or reword the comment to "a client whose earlier session
  ended". **Break:** no (adoption is behaviour, additive in effect). **Needs coordinator:** yes if adopting.

### MQ-P4-api-242 — PublishSize skips the Maximum QoS check (note)

- **Where:** `publish.go:112-141` (doc: "It returns the error Publish would return for invalid
  arguments. Publish fails with an error matching [ErrPacketTooLarge] … exactly when …");
  `publish.go:60-67` (Publish refuses QoS above `MaximumQoS` and retain without
  `RetainAvailable` before it encodes).
- **Measured:** `TestProbeC2PublishSizeVsMaximumQoS` (broker Maximum QoS 1): `PublishSize(…, QoS2)`
  = 9, nil; `Publish(…, QoS2)` = `protocol violation: QoS 2 exceeds the broker's Maximum QoS 1`.
- **Claim:** "needs no connection" explains it, but the two sentences above it read as a full
  preflight. Consumers' preflight (four bridges) only compares the size, so no wrong decision
  today.
- **Fix (doc):** "It applies the checks Publish makes on its arguments alone; the broker's
  Maximum QoS and Retain Available (ConnectResult) are checked by Publish only." and
  "exactly when" → "for the size, exactly when". **Break:** no. **Needs coordinator:** yes (public doc).

### MQ-P4-api-243 — SlowPublish measures more than the broker (note)

- **Where:** `breaker.go:63-74` (doc), `:243-248` (`start := time.Now()` after the
  admission's `transition()`, i.e. after a synchronous `OnStateChange` drain), `publish.go:168`
  (permit wait), `adapter_tcp.go:1300` (`sendMu` wait).
- **Claim / measured:** `TestProbeC2SlowPublishCountsPermitQueueing`: mock broker that
  acknowledges every PUBLISH, Receive Maximum 1, 2000 concurrent publishes with a 400 ms ctx,
  `SlowPublish` 150 ms, threshold 3: 146 ok, 1854 `DeadlineExceeded`, transition
  `closed->open`, link connected. The queued publishes waited for a permit, not for a broker
  answer. The same happens with `ErrAckTimeout` at `AckTimeout` scale (existing), so this is
  consistent behaviour; the doc's "Choose it well above the broker's normal acknowledgement
  time" names only the ack round trip. Also: a `SlowPublish` at or above the caller's
  deadline can never be reached (the doc does not say it must be below), and the clock starts
  after the admission's `OnStateChange`, not "from admission".
- **Fix (doc):** "measured from the call into the wrapped Publisher, so it includes the wait
  for a send permit (Receive Maximum) and for the connection's write; choose it below the
  callers' publish deadline and well above the time a publish takes under normal load".
  **Break:** no. **Needs coordinator:** yes (public doc).
- Checked and not a finding: `AckTimeout` equal to the deadline (`breaker.go:113-115`, "at or
  below") — `TestProbeC2AckTimeoutAtTheDeadlineKeepsTheBreakerClosed`: both timers ready,
  `waitAck`'s select picks either; deadlines are neutral and do not reset the streak, so the
  circuit opened in 3/3 runs.

### MQ-P4-sess-246 — sess-141 residual window on the read loop (note, inferred)

- **Where:** `adapter_tcp.go:1503-1528` (`signalWaiter`: the waiter is deleted under
  `waitersMu` at `:1505-1508`, the lock released, `onSuccess` called at `:1526-1528`);
  `CHANGELOG.md:357-359` ("no longer leaves that filter out of the new session").
- **Claim:** the fix comment (`publish.go:404-408`) relies on "the read loop handles the SUBACK
  before the drop of its own link". Teardowns started by other goroutines (keep-alive
  watchdog, a failed write in `writeFrameCtx`, the stall verdict) run concurrently with the
  read loop. If one runs, and a reconnect completes `replaySubscriptions`, between `:1508`
  and `:1527`, teardown finds no waiter to fail, the replay skips the still-pending filter,
  then `onSuccess` confirms it and `Subscribe` returns success: the sess-141 loss, with the
  read loop instead of the caller descheduled across a dial and a CONNACK. Not measured
  (needs a scheduler stall of a whole reconnect); same reachability class as sess-141 (low
  there), narrower window.
- **Fix:** run `onSuccess` under `waitersMu` before the delete (lock order `waitersMu → subsMu`;
  check that no path takes `waitersMu` under `subsMu` — `replaySubscriptions` drops `subsMu`
  at `adapter_tcp.go:1110` before `registerWaiter`), so a teardown either fails the waiter
  first (Subscribe returns `ErrConnectionLost` and rolls back) or sees the registration
  confirmed. Or soften the `CHANGELOG.md` line. **Break:** no. **Needs coordinator:** no.

### MQ-P4-test-247 — two untested branches of the wave (note)

- `adapter_tcp.go:1822-1824` (requested value only on 5.0): mutation M7 (`if true`) green —
  `TestConnectResultSessionExpiry` (`review_round9c_test.go:241-258`) has no 3.1.1 case;
  `options.go` promises zero there. Add a 3.1.1 connect with `SessionExpirySeconds: 300`
  expecting 0.
- `publish.go:362` (`c.version != protocol.V50`): mutation M9 green —
  `TestV5OnlySubscribeOptionsWarnOnceOn311` never subscribes on 5.0. Add a 5.0 client with
  `WithNoLocal` expecting no `mqtt.tcp.subscribe_options_ignored`.

### MQ-P4-test-248 — a 15 ms margin in a quota test (note, inferred)

- `review_round9c_test.go:72-78`: after `q.seed(1, 1, 0)` (`avail` 0) a waiter with a 5 ms ctx
  must leave before the 20 ms limit, or `stallVerdict` (`session.go:426-433`) reports stalled
  and the test fails "a freshly seeded quota was reported stalled". A timer firing 15 ms late
  is rare but seen on loaded macOS runners under `-race`. Fix: limit 200 ms in that step
  (the second step's `time.Sleep(30ms)` then becomes 300 ms), or seed with `avail` 1.
  Green here 1/1; not a flake observed.

### MQ-P4-api-249 — two loose ends of the wave's messages and deprecations (note)

- `protocol/errors.go:49-51`: `ErrConnectionRefused` is wrapped only by `V3ConnackError`,
  deprecated in this wave (`protocol/reason.go:150-153`); consumers 0. Deprecate it with the
  same paragraph.
- `adapter_tcp.go:643-645`: `BrokerURL: "broker:1883"` (scheme forgotten) parses as scheme
  `broker` with no host and now fails "no host"; before the wave `dial` said `unsupported
  scheme "broker"` (`:1918`), which pointed at the cause. Still `ErrBadBrokerURL`, still
  permanent. Fix: check the scheme before the host. **Needs coordinator:** no (error text).

## 4. Read and found sound

- **SlowPublish classification** (`breaker.go:494-499`): a deadline counts only with
  `slow`; `context.Canceled` stays neutral; a write cut by a deadline
  (`adapter_tcp.go:1346-1347`, wraps ctx error and socket error) is treated the same; the
  `slow` flag is booked against the admission epoch, so `Reset` and transitions discard
  stragglers as before; a half-open probe cut by a slow deadline re-opens (correct).
  Mutations M1–M3 red.
- **PacketTooLargeError** (`errors.go:75-93`): one return site (`adapter_tcp.go:1311`), the old
  sentinel is no longer returned bare anywhere; `errors.Is(err, ErrPacketTooLarge)` holds via
  `Is`, `errors.As(*PacketTooLargeError)` works, text unchanged; the breaker arm
  (`breaker.go:482`) still matches. Consumers match by `errors.Is` or in comments only; no
  `==` comparison found.
- **PublishSize vs Publish:** shared `publishArgs` (topic, QoS ≤ 2, options, 5.0 Response Topic),
  same `buildPublishProps`, packet identifier counted for QoS > 0, retain does not change the
  size; 3.1.1 carries no property block. M11b (3.1.1 props on 5.0) and M15 (no identifier) red.
  The 5.0 Response Topic check is also made by the encoder (`protocol/review_round6_test.go:28`),
  so removing the duplicate (M12) is green by design.
- **ProtocolVersion** (`publish.go:155-157`): `c.version`, fixed after `NewTCPClient`; M14 red.
- **ConnectResult.SessionExpirySeconds**: requested value on 5.0, CONNACK 0x11 wins, recomputed
  per connect; `ConnectResult` was already not comparable (`UserProperties` slice), so the field
  changes nothing there. M8 red.
- **Subscribe-options warning:** `atomic.Bool` CAS, once per client, race-free; precedes the
  3.1.1 refusal of `WithSubscriptionID`, so go-hamqtt's `SubscribeAttributed` on 3.1.1 logs the
  warning and then fails — cosmetic. M10 red.
- **BrokerURL refusal** (`adapter_tcp.go:637-645`): userinfo and an empty `Hostname()`
  (`tcp://:1883`, `tls://`) refused before any dial and without the URL;
  `ErrBadBrokerURL` permanent for `ConnectWithRetry` (`lifecycle.go:501-504`); `Lifecycle.Start`
  returns it from the first connect, so no reconnect loop retries it. M13, M18, M19 red.
  Consumers: every URL they build is `scheme://host:port`; openccu-loom's userinfo URL
  (`cmd/openccu-loom/mqtt_reload_assembly_test.go:188`) only feeds its own log redaction test,
  never `Connect`.
- **Lifecycle `runs`, failed-connect path** (`lifecycle.go:248-258`): guarded (M4 red); restart
  contract otherwise as documented. Success path: conc-240.
- **Run-1 test rows:** `TestBlockedHandlerWithProgressIsNotAStall` bites (M16 red),
  `TestNoOnDisconnectAfterTheRunContextEnds` bites (M17 red, 38/60).
- **Deprecations:** `Deprecated:` as its own last paragraph on `StoredKind`, the const group,
  `StoredMessage`, `SessionStore` (`session.go:21`, `:28`, `:68`, `:89`), `EncodeAck`
  (`protocol/publish.go:234`), `V3ConnackError` (`protocol/reason.go:150`). Inside the module
  only same-package uses remain (`protocol` tests, the root's own `SessionStore` field), which
  SA1019 does not report. Consumers: 0 references to any deprecated identifier.
- **Decision 46, consumer call sites:** every `BreakerConfig` literal in the consumers is keyed
  (e.g. `go-unifi2mqtt/cmd/unifi2mqtt/main.go:307`, `openccu-loom/cmd/openccu-loom/daemon_north.go:883`);
  no `ConnectResult{…}` literal, no type embedding `*TCPClient` with a `PublishSize` or
  `ProtocolVersion` method; nothing in the wave changes a signature a consumer calls.
  Behaviour reach: the 3.1.1 warning in openccu-loom (go-hamqtt `gomqtt.go:149`), the URL
  refusal for operator URLs (go-homeconnect2mqtt, openccu-loom; lift note per decision 47).
- **Timing of the wave's tests:** breaker tests use 30 ms deadlines against 10 ms / 1 h
  thresholds (robust); `TestStallRuleHoldsForShortCallerDeadlines` loops to a 5 s cap;
  `TestBlockedHandlerWithProgressIsNotAStall` places its inject 200 ms into a 600 ms wait;
  `TestRestartBehindAnUnwindingStart` is gate-driven. Exception: test-248.
- **`CHANGELOG.md`/`CLAUDE.md` lines of the wave:** match the code except `CHANGELOG.md:364-367`
  (conc-240) and `:357-359` (absolute, sess-246).

## 5. Mutations (each alone, file restored)

| # | Mutation | Tests run | Result |
| --- | --- | --- | --- |
| M1 | deadline counts without `slow` | `TestBreakerSlowPublishCountsDeadlines`, classification | red |
| M2 | `slow` alone counts (cancel too) | same | red |
| M3 | `slow` never set | same | red |
| M4 | failed-connect path clears `started` unconditionally | lifecycle tests | red |
| M5 | `\|\| l.runs != mine` removed | lifecycle tests, `TestRestartBehindAnUnwindingStart` | **green** — conc-240 |
| M6 | `Subscribe` confirms after the wake | Subscribe/resubscribe/replay tests | **green** — test-244 (guard red 5/5) |
| M7 | requested expiry also on 3.1.1 | `TestConnectResult*` | **green** — test-247 |
| M8 | CONNACK 0x11 ignored | `TestConnectResultSessionExpiry` | red |
| M9 | warning also on 5.0 | warning + Subscribe tests | **green** — test-247 |
| M10 | warning every time | `TestV5OnlySubscribeOptionsWarnOnceOn311` | red |
| M11b | `PublishSize` builds 3.1.1 properties | `TestPublishSizeAndPacketTooLargeError` | red |
| M12 | Response Topic check skipped in `publishArgs` | Publish tests | green (encoder refuses too; by design) |
| M13 | `u.Host` instead of `u.Hostname()` | `TestBrokerURLRefuses…` | red |
| M14 | `ProtocolVersion` constant 5.0 | accessor test | red |
| M15 | packet identifier 0 in `PublishSize` | size test | red |
| M16 | handler clause of the stall rule removed | `TestBlockedHandlerWithProgressIsNotAStall` | red |
| M17 | lost-arm stop check removed | `TestNoOnDisconnectAfterTheRunContextEnds` | red (38/60) |
| M18 | userinfo check removed | `TestBrokerURLRefuses…` | red |
| M19 | `ErrBadBrokerURL` not permanent | `TestConnectWithRetryGivesUpOnPermanentErrors` | red (hang, killed) |

## 6. Carried rows

| Row | Disposition |
| --- | --- |
| MQ-P4-api-140 | fixed by `SlowPublish` + doc (decision 44); classification bites (M1–M3); doc gaps → api-243 (note) |
| MQ-P4-sess-141 | fixed (read loop confirms); call site unguarded → test-244 (low); residual window → sess-246 (note) |
| MQ-P4-test-142 | fixed, test bites (M16) |
| MQ-P4-api-143, MQ-P0-api-20 | fixed (decision 47), tests bite (M13, M18, M19); message note → api-249 |
| MQ-P4-conc-144 | fixed on the failed-connect path (M4 red); success path regressed → conc-240 (low) |
| MQ-P4-test-145 | fixed, test bites (M17) |
| Decision 45 additive set (api-16, api-17 accessor, peer-19, peer-172, api-18) | present and sound (section 4); gaps → api-242, test-247 |
| Decision 46 deprecations | sound; `ErrConnectionRefused` → api-249 |
