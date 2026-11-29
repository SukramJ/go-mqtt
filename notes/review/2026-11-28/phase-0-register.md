# Phase 0 — the dispositions

Branch `review/p0` from `d1db59b`; the pull request is squashed, its single
commits stay retrievable through the pull request's reference. Sources:
`phase-0-evidence.md` (IDs 01–19, the two held rows appended as "Held rows,
published with the fix"), `threat-model.md` (IDs 20–49), `phase-0-verify.md`
(verdicts, IDs 50–59), `phase-0-premerge.md` (the pre-merge read, IDs 60+),
`phase-0-fix-impl.md` (the implementer's commits), `decisions.md` rows 24–30.
Severity is the verifier's where it re-graded, else the reporter's. Test
names are the regression tests that carry the row ID in their comment, or
the test the implementer log names; every one was shown red without its
fix.

Commits of the wave: `0b10f30` (client fuzz targets, `fuzz-run`),
`c8e0b0e`, `aee34c7`, `e6d8a50`, `a557e34`, `fa04e95`, `ed845dc` (tests,
fuzz, e2e harness), `dc31ddf` (read path, dispatch, errors, credentials),
`c30d9f8` (release workflow), `46ce01b`, `4a4a1b2`, `2c8798e`, `a2077a5`
(CI, CodeQL, CODEOWNERS, auto-merge), `58e0b2c` (CodeQL filter removed,
DISCONNECT reason logged as its code), `e8f06b4` (lint of the new tests),
`ee8330e` (the pre-merge fixes).

All seven rows that were held for their fixes are published with this pull
request (`threat-model.md`, `phase-0-verify.md`, `phase-0-premerge.md`,
`phase-0-evidence.md`). One row stays held: held: MQ-P0-peer-21.

| ID | Disposition | Test or guard |
| --- | --- | --- |
| MQ-P0-test-01 (medium) | fixed `c8e0b0e`: the breaker chain test runs in a `synctest` bubble in 20 rounds (toggle, 8 workers, `wg.Wait`, virtual `Sleep(RecoveryTimeout)`), assertion `len(seen) ≥ rounds` | `TestOnStateChangeChainUnderConcurrency` (`review_round4_test.go`); old body in a bubble red 5/5 |
| MQ-P0-test-02 (medium) | fixed `aee34c7`: `mockPublished.PacketID`; the drain acks what the broker received (`b.Published()`), budgets aligned | `TestFlowControlDrainsWithSlowSave` (standing guard, slow `Save`), `TestFlowControlCapsInFlightAndDrains` |
| MQ-P0-peer-03 (low) | carried to phase 1 (decision 30): S reads the register-before-`Save` ordering against the lock order and the double release on a failed write; flow-control accounting is a behaviour contract | — |
| MQ-P0-test-04 (low) | fixed `e6d8a50` for every helper that could turn red (store polls → `b.Published()`, sleeps → observed events, ping counter in `synctest`, `assertStillConnected` by a QoS 1 round trip). Carried to phase 3 (arch and tests): the negatives after a fixed window, which need a production "frame processed" hook; `killOnAllStore` and the four "keep" rows stay with the reason in `phase-0-fix-impl.md` | `TestPingCounterIsIncrementedBeforeTheWrite` (bite: `Add` after the write → red); the swept tests themselves |
| MQ-P0-test-05 (medium) | fixed `0b10f30`: `fuzz-run` walks every package, `set -e`, fails on an empty list; `ci.yml` step name `46ce01b`. The two `CLAUDE.md` lines that still say `./protocol` carried to phase 3 (docs) | `make fuzz-run GO=true` exits 2; `make fuzz-smoke` (CI `fuzz-smoke`) |
| MQ-P0-test-06 (low, regraded) | fixed `0b10f30` (four client fuzz targets, the hostile-bytes half) and `a557e34` (named regressions) | `TestInboundQoS1DispatchesThenAcks`, `TestInboundUnknownTopicAliasDisconnects0x94` (`inbound_qos1_test.go`); `FuzzClientReadLoop`, `FuzzClientFrameSequence` |
| MQ-P0-err-07 (low) | carried to phase 1 (decision 30): G decides how a rejected resubscribe reaches the caller (callback, error, reconnect) — an API question | — |
| MQ-P0-err-08 (note) | carried to phase 1 (G): not sampled by the verifier, so outside the confirmed rows of decision 30; the remedy (fatal for the link, or a `SessionStore` contract line) is public API | — |
| MQ-P0-err-09 (low) | fixed `dc31ddf`: a non-CONNACK first frame wraps `protocol.ErrProtocolViolation`; sentinels for the remaining inline errors (`ErrBadBrokerURL` and the lifecycle errors); texts in `CHANGELOG.md` (doc-60) | standing guard `TestEveryErrorfWrapsASentinel`, `TestPhase0Sentinels` (`review_round5_test.go`), `TestV3ConnackErrorWrapsSentinel` (`protocol/limits_test.go`) |
| MQ-P0-err-10 (note) | carried to phase 1 (S, via scope-60): a direct unit test of `validateConnackLimits` (preferred over removal, verifier) | — |
| MQ-P0-sup-11 (low; survivor of sup-21) | fixed `c30d9f8`: release on `v*` tags only, `permissions: {}` with `contents: write` on the job, the tagged commit must be on `main` | the step "Require the tagged commit on main" (`release-on-tag.yml`); ruleset `release tags` on `v*` |
| MQ-P0-sup-12 (low; absorbs the action half of sup-22) | fixed `c30d9f8`: `gh release create --verify-tag` instead of `softprops/action-gh-release`; the allow-list entry is an owner call (below) | allow-list without the pattern after the owner call |
| MQ-P0-sup-13 (low; survivor of sup-23) | fixed `46ce01b` (`ci.yml`), `4a4a1b2` (`codeql.yml`): cancel only for `pull_request`, `timeout-minutes` on every job | — (workflow files) |
| MQ-P0-sup-14 (low) | fixed `46ce01b`, `4a4a1b2`: `go-version-file: go.mod` | — |
| MQ-P0-sup-15 (low; absorbs the CODEOWNERS half of sup-24) | fixed `2c8798e`: `.github/CODEOWNERS` `* @SukramJ`, `reviewers` dropped from `dependabot.yml` | — |
| MQ-P0-sup-16 (note; survivor of sup-25) | fixed `4a4a1b2`: `cache: false` in the CodeQL job (the one job with a write scope) | — |
| MQ-P0-sup-17 (low) | fixed `46ce01b`: CI jobs `cover-check` and `vuln`; making them required is an owner call (below) | required checks `cover-check`, `vuln` after the owner call |
| MQ-P0-leak-18 (low; survivor of leak-20) | fixed `dc31ddf` (decision 27): a `BrokerURL` that does not parse yields `ErrBadBrokerURL` wrapping the inner cause, never the raw URL; "reject userinfo" goes to the break ledger (api-20) | `TestBrokerURLErrorRedactsUserinfo` |
| MQ-P0-bound-19 (note, regraded; survivor of bound-25, bound-26) | fixed `dc31ddf`, corrected `ee8330e` (flow-60): on 5.0 a QoS 2 PUBLISH beyond the advertised Receive Maximum → DISCONNECT 0x93, counted per connection. The alias memory bound on `TopicAliasMaximum` (doc) carried to phase 3 (docs) | `TestInboundQoS2BeyondReceiveMaximum`, `TestInboundReceiveMaximumIgnoresCarriedOverRecords` |
| MQ-P0-bound-20 (medium) | fixed `dc31ddf` (decision 24): 3.1.1 reads past an oversized PUBLISH and acknowledges it (QoS 2 through the dedup record), any other oversized 3.1.1 packet tears down; 5.0 sends DISCONNECT 0x95 (0x81 for a malformed length); additive `protocol.FrameTooLargeError`. Reading of [MQTT-4.8.0-2] cited in the comment and `CHANGELOG.md` (`ee8330e`, doc-61). The 3.1.1 pins of go-zendure2mqtt and openccu-loom: consumer rows below | `TestOversizedPublishV311SkippedAndAcknowledged`, `TestOversizedNonPublishV311TearsDown`, `TestOversizedAndMalformedLengthV5SendDisconnect`, `TestFrameTooLargeErrorPositionsReader` |
| MQ-P0-bound-21 (low) | fixed `dc31ddf` (decision 26): `protocol.MaxRepeatedProperties`, excess dropped and counted (`Properties.Dropped`), never 0x81 | `TestRepeatedPropertiesCapped`, `TestRepeatedPropertiesAllocationBounded` (`protocol/limits_test.go`) |
| MQ-P0-bound-22 (low) | fixed `dc31ddf`: `MatchTopic` walks both strings in place, no allocation | `TestMatchTopicDoesNotAllocate`, `TestMatchTopicWalkAgreesWithSplit`, `FuzzMatchTopicWalk` |
| MQ-P0-bound-23 (low) | fixed `dc31ddf`: warnings for unknown or mismatched acknowledgements rate-limited per link (`warnPeerNoise`); every ack still answered | `TestUnknownAckWarningsAreRateLimited` |
| MQ-P0-data-20 (low) | fixed `dc31ddf`: `ReasonError.Error()` quotes and bounds the peer's Reason String; `Reason` stays raw; `CHANGELOG.md` | `TestReasonErrorTextEscapesPeerReason` |
| MQ-P0-data-21 (note) | fixed `ee8330e` (doc-62) for the `Message`/`MessageHandler` docs (peer-set fields, sizes, control characters, how to log them); the README/`SECURITY.md` statement carried to phase 3 (docs) with doc-20 | — (phase 3 doc review) |
| MQ-P0-data-22 (low) | fixed `dc31ddf`: an identifier-stamped PUBLISH reaches a subscription only if its topic matches the filter, else dropped and logged; README and `CLAUDE.md` `ee8330e` | `TestStampedPublishMustMatchFilter` |
| MQ-P0-data-23 (low) | fixed `dc31ddf` (decision 25): recover per handler call, `mqtt.handler_panic` with the stack and without the topic or value, ack as usual; logging bounded `ee8330e` (log-60) | `TestHandlerPanicIsContained` |
| MQ-P0-leak-20 | duplicate of leak-18 (verifier) | — |
| MQ-P0-tls-20 (low) | fixed `dc31ddf`: one warning when a password goes over a plain scheme, without the value | `TestCredentialTransportWarnings` |
| held: MQ-P0-peer-21 | held; carried to phase 2 (X2) | — |
| MQ-P0-sup-20 (low) | fixed `58e0b2c`: the CodeQL query filter of `4a4a1b2` removed again; `mqtt.tcp.server_disconnect` logs `reason_code` as a number. Dismissing alert #2 is an owner call after the first CodeQL run on the new line (notes-60) | `go/clear-text-logging` stays on for the whole repository |
| MQ-P0-sup-21 | duplicate of sup-11 (verifier) | — |
| MQ-P0-test-20 (low) | fixed `ed845dc`: broker images by digest, ports on `127.0.0.1`, containers as the invoking user, key and passwd 0600 | `make e2e-up test-e2e` 17 PASS (implementer log); CI `e2e` |
| MQ-P0-peer-20 (note) | fixed `dc31ddf` with bound-20: 0x95 / 0x81 on 5.0 before the teardown; cites the §3.1.2.11.4 and §4.13.1 prose (cite-50) | `TestOversizedAndMalformedLengthV5SendDisconnect` |
| MQ-P0-bound-25 | duplicate of bound-19 (verifier) | — |
| MQ-P0-bound-26 | duplicate of bound-19 (verifier) | — |
| MQ-P0-conc-20 (note) | fixed `dc31ddf` for the diagnosis: the watchdog logs `mqtt.tcp.handler_blocked` while a handler runs; test made to bite `ee8330e` (test-60). The goroutine-per-reconnect leak of a never-returning handler carried to phase 2 (X3, goroutine leaks), via scope-60 | `TestWatchdogNamesBlockedHandler` |
| MQ-P0-leak-21 (note) | fixed `dc31ddf`: `TCPConfig.String`/`GoString`/`LogValue` redact `Password` and the BrokerURL userinfo; extended in `ee8330e` (leak-60, fmt-60) | `TestTCPConfigFormattingRedactsSecrets` |
| MQ-P0-api-20 (note) | accepted (decision 27, `decisions.md`): redaction now (leak-18); "reject userinfo in `BrokerURL`" is a break ledger row for phase 4 (below) | — |
| MQ-P0-tls-21 (note) | fixed `dc31ddf`: a TLS connect with verification off is logged | `TestCredentialTransportWarnings` |
| MQ-P0-sup-22 (note; survives for `persist-credentials`) | fixed `c30d9f8`: `persist-credentials: false`, the token reaches only `gh` through `env`; the action half is sup-12 | — |
| MQ-P0-sup-23 | duplicate of sup-13 (verifier) | — |
| MQ-P0-sup-24 (note; survives for the repository guard) | fixed `a2077a5`: `github.repository == 'SukramJ/go-mqtt'` in the auto-merge `if:`; the CODEOWNERS half is sup-15 | — |
| MQ-P0-sup-25 | duplicate of sup-16 (verifier) | — |
| MQ-P0-doc-20 (note) | carried to phase 3 (docs and supply): README "Security" section and `SECURITY.md` (trust model of decision 6, plaintext `tcp://`, what passes through to handlers, the frame cap by dialect, private vulnerability reporting) | — |
| MQ-P0-cite-50 (note) | fixed `dc31ddf`/`ee8330e`: the fix's comments and `CHANGELOG.md` cite the client-side prose of §3.1.2.11.4, §3.3.4 and §4.13.1, no server-binding statement ID (pre-merge read, "Specification statements checked"). The published threat model keeps its original wording; this row is its correction. Phase 3 (cite) re-checks | — |
| MQ-P0-test-50 (low) | fixed `fa04e95` (decision 29): `fuzz-smoke` excludes the two socket-backed targets through `FUZZ_EXCLUDE`; `make fuzz` runs all nine | `make fuzz-run FUZZ_FOR=1x` (7 run, 2 skipped; all excluded → exit 2) |
| MQ-P0-flow-60 (medium) | fixed `ee8330e`: the inbound Receive Maximum counts the QoS 2 exchanges that began on this link (per-link set), not the store's records (§3.1.2.11.3, §4.9); the `memStore` count of `dc31ddf` reverted | `TestInboundReceiveMaximumIgnoresCarriedOverRecords` |
| MQ-P0-leak-60 (low) | fixed `ee8330e`: `*TCPClient` `String`/`LogValue` render the redacted configuration | `TestTCPConfigFormattingRedactsSecrets` (`%v`/`%+v` of the client) |
| MQ-P0-read-60 (low) | fixed `ee8330e`: a skipped 3.1.1 frame resets the outstanding-ping count (a frame read is liveness). The body is still read in one copy, so a copy longer than two ping intervals can still trip the watchdog; phase 2 (X1) measures that on a slow link | `TestOversizedPublishV311SkippedAndAcknowledged` (outstanding pings 0 after the skip) |
| MQ-P0-doc-60 (low) | fixed `ee8330e`: `CHANGELOG.md` names both changed error texts | — |
| MQ-P0-doc-61 (low) | fixed `ee8330e`: the [MQTT-4.8.0-2] reading in the `pump.go` comment and one `CHANGELOG.md` clause; "require … having accepted ownership" | — |
| MQ-P0-held-60 (low) | fixed `ee8330e`: `CHANGELOG.md`, `pump.go`, `protocol/properties.go`, `protocol/topic.go` describe behaviour only (no trigger, ratio, rate or "hostile") | — (pre-merge read) |
| MQ-P0-doc-62 (low) | fixed `ee8330e`: `MessageHandler` documents panic recovery and `handler_blocked`, `Message` the peer-set fields; README "Subscription identifiers" and the `CLAUDE.md` dispatch paragraph name the filter check | — |
| MQ-P0-test-60 (low) | fixed `ee8330e`: the watchdog test drives a real handler through the read loop, so removing the dispatch marker turns it red | `TestWatchdogNamesBlockedHandler` |
| MQ-P0-read-61 (note) | fixed `ee8330e`: `isStopping` check before the skip path's dedup `Save` | — (nanosecond window; no deterministic test) |
| MQ-P0-log-60 (note) | fixed `ee8330e`: handler panics logged with the stack for the first `peerNoiseBurst`, then at the `warnPeerNoise` rate with a count; `oversized_publish_dropped` through `warnPeerNoise` | `TestHandlerPanicIsContained` (first panic with stack); `TestOversizedPublishV311SkippedAndAcknowledged` (log count). The later-panic rate has no test: phase 3 (arch and tests) |
| MQ-P0-doc-63 (note) | fixed `ee8330e`: `CHANGELOG.md` phrases corrected, new log keys listed, the `errors.Unwrap` change noted | — |
| MQ-P0-fmt-60 (note) | fixed `ee8330e`: `GoString` prints `mqtt.TCPConfig{…}`; CONNECT User Property values redacted, keys kept | `TestTCPConfigFormattingRedactsSecrets` (prefix and `prop-secret` cases) |
| MQ-P0-api-60 (note) | struck: no break, no `/v2` ledger row; the additive surface (`FrameTooLargeError`, `MaxRepeatedProperties`, `Properties.Dropped`, the sentinels, `String`/`GoString`/`LogValue`) and the behaviour changes are in `CHANGELOG.md` | — |
| MQ-P0-notes-60 (note) | fixed `ee8330e`: `phase-0-fix-impl.md` says the CodeQL filter was removed again (`58e0b2c`) and the owner watches the first CodeQL run before dismissing alert #2 | — |
| MQ-P0-scope-60 (note) | carried: err-10 to phase 1 (S); the goroutine leak half of conc-20 to phase 2 (X3) | — |
| MQ-P0-ops-60 (note) | accepted (owner): "Require review from Code Owners" stays off on `main`, as for go-modbus, so `CODEOWNERS` does not block the owner's own pull requests | — (setting unchanged) |
| Consumer row 1 (threat model) | consumer: issue in go-homeconnect2mqtt — each `online` on the Home Assistant birth topic starts a goroutine that parks on `republishMu`, so a flood queues goroutines (decision 23) | — |
| Consumer row 2 (threat model) | consumer: lift-wave item in go-zendure2mqtt — the cloud link is pinned to MQTT 3.1.1; the bound-20 fix reaches it with the lift | — |
| Consumer row 3 (threat model) | consumer: lift-wave item in openccu-loom — the operator docs for `north.mqtt.protocol_version: "3.1.1"` describe the oversized-message behaviour after the lift | — |
| Consumer row 4 (threat model) | consumer: issue in go-keba2mqtt — `MQTTBrokerURL` without `net.JoinHostPort`, an IPv6 literal yields an unparsable URL (functional) | — |
| Consumer row 5 (threat model) | consumer: issue in go-mtec2mqtt — the same `MQTTBrokerURL` pattern as go-keba2mqtt | — |

Counts (63 finding rows and 5 consumer rows): fixed 47, duplicate 6,
carried 6 (peer-03, err-07, err-08, err-10, doc-20, scope-60; parts of
test-04, test-05, bound-19, data-21, conc-20, read-60 and log-60 are
carried inside their fixed rows), accepted 2 (api-20, ops-60), struck 1
(api-60), held 1, consumer 5.

## Break ledger

Decision 21: phases 0–3 record API breaks; phase 4 decides whether they
justify `/v2` and cuts it once.

| ID | Break | Decision | Phase |
| --- | --- | --- | --- |
| MQ-P0-api-20 | reject userinfo in `BrokerURL` (today accepted and silently not used) | 27 | 4 |

## Owner calls

The coordinator writes the exact `gh api` calls; the owner runs them.

- Add `cover-check` and `vuln` to the required status checks of `main`
  (app 15368, strict, like the existing ones) once a run on `main` has
  reported both (sup-17).
- Dismiss CodeQL alert #2 (`go/clear-text-logging`) as a false positive
  with the reason of alert #1, after the first CodeQL run on `58e0b2c`
  shows whether the numeric reason code alone closes it (sup-20,
  notes-60).
- Remove `softprops/action-gh-release@*` from the actions allow-list,
  keeping `dependabot/fetch-metadata@*` (sup-12).
- No call for ops-60: "Require review from Code Owners" stays off.
