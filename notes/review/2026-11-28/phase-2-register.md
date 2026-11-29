# Phase 2 — the dispositions

Branch `review/p2` from `416f9f0` (the phase-1 merge); the pull request is
squashed, its single commits stay retrievable through the pull request's
reference. Sources: `phase-2-X1.md` (IDs 01–49), `phase-2-X2.md` (50–99),
`phase-2-X3.md` (100–149), `phase-2-verify.md` (verdicts, the fix groups,
ID 150), `phase-2-premerge.md` (the pre-merge read, IDs 160+),
`decisions.md` rows 36–39. Severity is the verifier's where it re-graded,
else the reporter's. Every test named here carries its row ID in its
comment and was shown red without its fix (the named production line
removed or inverted, the test red with its message, restored, green).

Commits of the wave: coordinator `fcd95ce` (inbound content refused),
`33336df` (two peer-event logs), `c973037` (liveness and the stall rule),
`4804a80` (paced replay, pending subscriptions), `0799dca` (write errors,
handler overlap doc), `5588501` (e2e), `5954ffe` (log behind a running
handler), `9c15d3a` (pre-merge read); implementer `b2b9e00`, `e1db9da`,
`c480160`, `0bf29cf`, `fb52211`, `7b840d6`, merged in `cacb1a7`.
Regression tests: `review_round7_test.go`, `review_round7_content_test.go`,
`review_round7_liveness_test.go`, `review_round7_session_test.go`,
`review_round7_errors_test.go`, `review_round7_premerge_test.go`,
`protocol/review_round7_test.go`, `e2e/content_test.go`.

The held rows of this phase, MQ-P2-peer-50 and MQ-P2-bound-01, and the
phase-0 row MQ-P0-peer-21 that peer-50 supersedes, are published with this
pull request (`phase-2-X1.md` and `phase-2-X2.md` appendices,
`phase-2-verify.md`, `phase-2-premerge.md`, `threat-model.md`). No row is
held after this pull request.

| ID | Disposition | Test or guard |
| --- | --- | --- |
| MQ-P2-peer-50 (high; supersedes MQ-P0-peer-21) | fixed `fcd95ce` (decisions 36, 37): on MQTT 5.0 a PUBLISH whose content breaks a rule the publisher controls (topic or string property not well-formed UTF-8 or with U+0000, wildcard topic, Payload Format Indicator > 1) is refused alone — PUBACK/PUBREC 0x80, no handler, no QoS 2 dedup record — and the connection and its topic aliases stay; additive `protocol.PublishContentError`; 3.1.1 keeps the close | `TestPublishContentRefusedAtQoS1KeepsTheLink`, `…AtQoS2EndsTheExchange`, `…PastTheUserPropertyLimit`, `TestRefusedPublishKeepsTheTopicAliasTable`, `TestPublishContentOn311StillClosesTheConnection`, `TestPublishRefusalLogCarriesNoPeerBytes`, `TestDecodePublishContentErrors`, `TestE2EPublishContentRefusedKeepsTheSubscriber` (EMQX) |
| MQ-P2-bound-01 (medium; rest of MQ-P0-read-60) | fixed `c973037`: bytes read since the last tick reset the PINGRESP watchdog (`progressReader`); a peer that stops sending still trips it | `TestSlowFrameKeepsTheLinkAlive`, `TestFrameThatStopsArrivingStillTripsTheWatchdog` |
| MQ-P2-sess-100 (medium) | fixed `4804a80`: a resumed session puts at most the new Receive Maximum on the wire; the rest waits in `link.replayQueue` and the read loop sends each as a permit comes back, in order, before new traffic | `TestReplayHonoursTheNewReceiveMaximum`, `TestPacedReplayKeepsOrderAheadOfNewTraffic` |
| MQ-P2-sess-101 (medium; absorbs MQ-P2-sess-02) | fixed `4804a80`: the quota has a ceiling | `TestReplayAcksDoNotCreditPastTheNewReceiveMaximum`, `TestQuotaNeverExceedsItsCeiling` |
| MQ-P2-peer-03 (low) | fixed `c973037` (decision 38): the stall rule closes only when data was read during the wait and no handler runs | `TestBlockedHandlerIsNotAStalledQuota`; `TestSendPermitWaitIsBoundedAndRecovers` now with a ping interval below AckTimeout |
| MQ-P2-bound-04 (low) | fixed `c480160`: a ctx deadline bounds the write, a cancel cuts it; `Disconnect` with an ended ctx still sends DISCONNECT | `TestDisconnectHonoursCtxWhenBrokerStopsReading`, `TestPublishHonoursCtxWhenBrokerStopsReading`, `TestPublishCtxDeadlineBoundsTheWrite`, `TestConnectHonoursCtxDuringReplay`, `TestDisconnectWithAnEndedCtxStillSendsDisconnect` |
| MQ-P2-conc-102 (low; carried MQ-P1-conc-165) | fixed `0bf29cf`: `Disconnect` waits for the loops of every earlier link | `TestSecondDisconnectWaitsForTheLoops` |
| MQ-P2-conc-103 (low; carried MQ-P0-conc-20 rest) | fixed `0799dca` (doc on `MessageHandler`), `5954ffe` (`mqtt.tcp.previous_loops_running`); serialising handlers across links is not done (it deadlocks a handler that calls Disconnect) | `TestReconnectBehindABlockedHandlerIsLogged` |
| MQ-P2-conc-104 (low; carried MQ-P1-conc-57) | fixed `e1db9da`: waiters fail before the socket closes; no close_notify after a failed write or on a non-graceful teardown | `TestTLSTeardownFailsWaitersPromptly` |
| MQ-P2-err-105 (low) | fixed `0799dca`: a failed write wraps `ErrConnectionLost` | `TestPublishOnATornDownLinkReportsConnectionLost` |
| MQ-P2-conc-106 (low) | fixed `b2b9e00` | `TestNoReconnectAttemptAfterTheRunContextEnds` |
| MQ-P2-data-51 (low) | fixed `33336df`: `mqtt.tcp.unknown_subscription_id_dropped` | `TestUnknownSubscriptionIDDropIsLogged` |
| MQ-P2-bound-50 (note) | fixed `33336df`: `properties_dropped` rate-limited | `TestPropertiesDroppedWarningIsRateLimited` |
| MQ-P2-sess-05, MQ-P2-sess-107 (notes) | fixed `fb52211`: settle waiter-first under `link.settleMu`, never after the link's teardown | `TestTerminalAckSignalsTheWaiterBeforeFreeingTheIdentifier`, `TestStaleAckAcrossAResumedReconnectKeepsTheReplayedExchange` |
| MQ-P2-sess-109 (note) | fixed `4804a80`: a registration whose SUBACK is pending is not replayed; the acknowledged one it replaced is | `TestReconnectDoesNotReplayAnUnacknowledgedSubscription` |
| MQ-P2-sess-110 (note) | fixed `7b840d6`: an abandoned SUBSCRIBE/UNSUBSCRIBE keeps its identifier until the ack or the link's end | `TestUnansweredUnsubscribeKeepsItsIdentifierUntilTheAck`; `TestRequestAckTimeoutReleasesIDAndWaiter` (round 2) asserts the new contract |
| MQ-P2-bound-160 (medium, pre-merge) | fixed `9c15d3a`: the replay runs under Connect's ctx and AckTimeout per frame, not DialTimeout (a regression of `c480160`) | `TestSlowReplayEventuallyConnects` |
| MQ-P2-sess-161 (low, pre-merge) | fixed `9c15d3a`: an ack for an entry still queued frees no permit | `TestAckForQueuedEntryKeepsReceiveMaximum` |
| MQ-P2-sess-162 (low, pre-merge) | fixed `9c15d3a`: the queue is set from the snapshot the replay uses (`quota.requeue`) | covered by the session tests above |
| MQ-P2-test-164 (low, pre-merge) | fixed `9c15d3a` | `TestQuotaNeverExceedsItsCeiling` |
| MQ-P2-held-165 (low, pre-merge) | fixed `9c15d3a`: doc wording | — |
| MQ-P2-test-166 (note, pre-merge) | fixed `9c15d3a` for the two alias/dedup guards; the fuzz round-trip check of the packet returned with a content error → phase 3 (tests) | `TestRefusedPublishWithAnInvalidAliasStillCloses`, `TestRefusedQoS2RetransmissionOfADeliveredMessageGetsSuccess` |
| MQ-P2-test-170 (low, coordinator gates) | fixed `9c15d3a`: `TestSessionReplayResumedSessionResendsPublishAndPubrel` raced the mock's PUBCOMP drop against the TCP reset (7/150 on `origin/main`, 3/150 on the branch at GOMAXPROCS=1) | 200/200 green after the fix |
| MQ-P2-sess-02 | struck: duplicate of sess-101 | — |
| MQ-P1-wire-05 reconnect race (carried) | struck by X3: the refusal depends only on the protocol version, which never changes for a client | — |
| MQ-P1-bound-105 (carried attack) | holds for what it claims (X1); its gaps are peer-03 and peer-06 | — |
| MQ-P1-conc-53, -conc-107/163, -api-100 (carried as flows) | hold (X3) | — |
| MQ-P2-sess-163 (low, pre-merge) | carried to phase 4: a Subscribe whose SUBACK arrived but whose confirmation has not run yet is skipped by a reconnect in that window (inferred; introduced by sess-109's pending mark) | — |
| MQ-P2-sess-167 (note, pre-merge) | carried to phase 4: the success-PUBREC rewrite is not under `settleMu` (benign) | — |
| MQ-P2-peer-168 (note, pre-merge) | carried to phase 3 (docs): with decision 38 a broker that withholds acks and sends nothing during the wait is never judged stalled (Server Keep Alive 0, or a ping interval ≥ AckTimeout) | — |
| MQ-P2-conc-169 (note, pre-merge) | carried to phase 3 (docs): a blocking custom `SessionStore` now blocks teardown and `Disconnect` | — |
| MQ-P2-data-50, -data-52, -data-150, -peer-06, -sess-108, -conc-111, -conc-113, -api-112, -test-114 | carried to phase 3 (docs and tests) as `phase-2-verify.md` section 5 lists them; data-50's `MessageHandler` wording is the coordinator's | — |
| Consumer rows | none new | — |

## Break ledger

Decision 21: phase 4 decides whether these justify `/v2`. No new break;
every change of this phase is additive or a behaviour fix in v1.

| ID | Change | Kind | Phase |
| --- | --- | --- | --- |
| MQ-P2-peer-50 | PUBACK/PUBREC 0x80 instead of DISCONNECT 0x81 for a v5 PUBLISH with ill-formed content; additive `protocol.PublishContentError` | behaviour fix in v1, `CHANGELOG.md` line | — |
| MQ-P2-err-105 | a failed write wraps `ErrConnectionLost` | behaviour fix in v1 (no consumer branches on the raw error) | — |
| MQ-P2-sess-110 | an abandoned SUBSCRIBE/UNSUBSCRIBE keeps its identifier until the ack | behaviour fix in v1 | — |
| MQ-P2-bound-50 | `properties_dropped` attribute `count` renamed `dropped` (log only) | behaviour fix in v1 | — |

## Owner calls

None for repository settings in this phase.
