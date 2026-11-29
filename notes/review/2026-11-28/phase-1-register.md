# Phase 1 — the dispositions

Branch `review/p1` from `7d8d646` (the phase-0 merge `eb12775` plus a
Dependabot bump of `codeql.yml`); the pull request is squashed, its single
commits stay retrievable through the pull request's reference. Sources:
`phase-1-P.md` (IDs 01–49), `phase-1-S.md` (50–99), `phase-1-G.md`
(100–149), `phase-1-verify.md` (verdicts, the owner questions, IDs 150+),
`phase-1-premerge.md` (the pre-merge read, IDs 160+), `decisions.md` rows
31–35. Severity is the verifier's where it re-graded, else the reporter's.
Every test named here carries its row ID in its comment and was shown red
without its fix (the coordinator's bite proofs: the named production line
removed or inverted, the test red with its message, restored, green).

Commits of the wave: `b3c557a` (send-quota wait, `ErrAckTimeout`, waiter
before `Save`, done ctx, `Unsubscribe` registration, timeouts), `de95c5d`
(breaker), `b4975dd` (`OnResubscribeError`, CONNACK subscription
features, identifier rollback), `690886e`, `c7fda3d`, `c74f72e`,
`79b614d`, `60ff02f` (the implementer: mock broker moved into a `_test.go`
file, `DropNextUnsuback`, the CONNACK limit test, the protocol spec guards,
two doc comments), `52ae07c` (session and connect contract), `8b1aeca`
(lifecycle), `9c618ca` (codec), `d28da70` (a test), `897013f` (the
pre-merge read and the fuzz-smoke oracles). Regression tests:
`review_round6_test.go` (root and `protocol/`), `connack_limits_test.go`,
`library_imports_test.go`, `protocol/spec_guards_test.go`.

The held row of this phase, MQ-P1-bound-105, is published with this pull
request (`phase-1-G.md` appendix, `phase-1-verify.md`). One row of phase 0
stays held: held: MQ-P0-peer-21 (phase 2, X2).

| ID | Disposition | Test or guard |
| --- | --- | --- |
| MQ-P1-bound-105 (high) | fixed `b3c557a` (decision 31): the wait of a QoS 1/2 `Publish` for a send permit is bounded by `AckTimeout` (`ErrAckTimeout`); when no permit came back, no reset and no fail during the whole wait, the connection is closed (5.0 DISCONNECT 0x80, `mqtt.tcp.send_quota_stalled`) so the reconnect re-seeds the quota | `TestSendPermitWaitIsBoundedAndRecovers`, `TestStalledSendQuotaIsReported`, `TestBusySendQuotaDoesNotCloseTheConnection` |
| MQ-P1-api-100 (medium) | fixed `de95c5d` (decision 32): `ErrNotConnected` neutral, `ErrConnectionLost` counted, `Breaker.Reset` | `TestBreakerRidesOutAnOutage`, `TestBreakerReset`, `TestCountableFailureClassification` |
| MQ-P1-sess-102 (medium) | fixed `b3c557a`, `d28da70`: `Unsubscribe` drops the registration on every failure except a broker rejection and still returns the error; a ctx already done changes nothing | `TestUnsubscribeWhileDisconnectedIsNotReplayed`, `TestUnsubscribeTimeoutDropsTheRegistration`, `TestDoneContextWritesNothing` |
| MQ-P1-api-101 (low) | fixed `de95c5d` (decision 33): only 0x80, 0x83, 0x97 count | `TestCountableFailureClassification` |
| MQ-P1-err-103 (low) | fixed `b3c557a`: `ErrAckTimeout` exported (same text) | `TestSendPermitWaitIsBoundedAndRecovers`; the renamed uses in rounds 1, 2, 4 and `breaker_test.go` |
| MQ-P0-peer-03 (low, carried) | fixed `b3c557a`: waiter registered before `Save`; a failed write releases only while the entry is still stored | `TestEarlyAckDoesNotStrandPublish` |
| MQ-P1-api-150 (low) | fixed `b3c557a`: `Publish`, `Subscribe`, `Unsubscribe` return the ctx's error and write nothing for a done ctx | `TestDoneContextWritesNothing` |
| MQ-P1-api-151 (note) | fixed `b3c557a`: zero or negative `AckTimeout`/`DialTimeout` select the default | `TestNonPositiveTimeoutsSelectDefaults` |
| MQ-P0-err-07 (low, carried) | fixed `b4975dd`: `TCPConfig.OnResubscribeError(filter, err)` on its own goroutine; the registration stays | `TestRejectedResubscribeReachesTheCaller` |
| MQ-P1-peer-54 (low) | fixed `b4975dd`: `ConnectResult.WildcardSubAvailable`, `SubscriptionIDAvailable`, `SharedSubAvailable`; `Subscribe` refuses, the replay skips and reports | `TestReplaySkipsSubscriptionTheBrokerCannotCarry` |
| MQ-P1-sess-108 (low) | fixed `b4975dd`: the rollback restores the identifier | `TestFailedResubscribeRestoresTheIdentifier` |
| MQ-P1-api-111 (low) | fixed `690886e`: `mock_broker_test.go`; `testing` leaves the library build | `TestLibraryDoesNotImportTesting` |
| MQ-P0-err-10 (note, carried) | fixed `c74f72e`: direct unit test | `TestValidateConnackLimits` |
| MQ-P1-test-09 (low) | fixed `79b614d`: literal Table 2-4 check, UTF-8 edge table, `$` oracle, `FuzzReadFrame` sentinel oracle, `FuzzPublishDecodeRoundTrip` | `protocol/spec_guards_test.go`, `fuzz_test.go` |
| MQ-P1-wire-12 (note) | fixed `60ff02f`: the empty user name documented on `ConnectPacket` | — (doc) |
| MQ-P1-wire-06 (note) | accepted as documented `60ff02f`: §2.4 reading on `ReasonCode` | — (doc) |
| MQ-P1-sess-50 (low) | fixed `52ae07c` (decision 34): the first connect of a `TCPClient` sends Clean Start 1; 5.0 Session Expiry 0 always clean | `TestFirstConnectStartsClean` |
| MQ-P1-sess-51 (low) | fixed `52ae07c`: replay drops a stored PUBLISH the new CONNACK forbids, with its identifier and permit | `TestReplayDropsWhatTheNewSessionCannotCarry` |
| MQ-P1-sess-56, MQ-P1-wire-13 (note, merged) | fixed `52ae07c`: 3.1.1 empty `ClientID` with a resumable connect refused locally (`ErrInvalidConfig` since `8b1aeca`); 5.0 reuses the Assigned Client Identifier | `TestEmptyClientIDNeedsCleanStartOn311`, `TestResumableConnectReusesTheAssignedClientID` |
| MQ-P1-peer-52 (low) | fixed `52ae07c`: PUBACK for QoS 2 / PUBREC for QoS 1 → Protocol Error 0x82 | `TestAckOfTheWrongQoSIsAProtocolError` |
| MQ-P1-bound-58 (note) | fixed `52ae07c`: broker Maximum Packet Size below 6 refused | `TestTinyBrokerPacketSizeIsRefused`, `TestValidateConnackLimits` |
| MQ-P1-peer-55 (note) | fixed `52ae07c`: `KeepAlive` clamped to 65535 s | `TestKeepAliveIsClampedToTheCONNECTField` |
| MQ-P1-err-106 (low) | fixed `8b1aeca`: `ConnectWithRetry` gives up on `ErrLifecycleStarted`, `ErrLifecycleStopped`, `ErrBadBrokerURL`, the new `ErrInvalidConfig` | `TestConnectWithRetryGivesUpOnPermanentErrors` |
| MQ-P1-conc-107 (low) | fixed `8b1aeca`: `ConnectWithRetry` ends with `ErrLifecycleStopped` when `Stop` ran between attempts; an explicit `Start` after `Stop` still restarts (the contract `TestLifecycleStopClearsStateAndAllowsFreshRestart` pins) | `TestStopEndsConnectWithRetry` |
| MQ-P1-api-109 (low) | fixed `8b1aeca`: `Lifecycle.OnDisconnect`, `LifecycleConfig.OnConnectError` | `TestLifecycleReportsDropsAndFailedReconnects` |
| MQ-P1-conc-53 (low) | fixed `8b1aeca`: `Disconnect` waits without `connMu`; the handler case documented on `Disconnect` | `TestDisconnectFromHandlerReleasesConnect` |
| MQ-P1-err-113 (note) | fixed `8b1aeca`: `Disconnect` returns an error wrapping `ctx.Err()` when the loops outlive its ctx | `TestDisconnectFromHandlerReleasesConnect` |
| MQ-P1-api-114 (note) | fixed `8b1aeca` (doc): `Jitter` zero documented | — (doc) |
| MQ-P1-wire-04 (low) | fixed `9c618ca`: the encoders apply the topic rules | `TestEncodersApplyTheTopicRules` |
| MQ-P1-wire-05 (low) | fixed `9c618ca`: No Local on `$share/` refused on 5.0 | `TestSharedSubscriptionRefusesNoLocal` |
| MQ-P1-api-10 (note) | fixed `9c618ca`: `MatchTopic` fails closed | `TestMatchTopicFailsClosedOnAnInvalidFilter` |
| MQ-P1-err-08 (note) | fixed `9c618ca`: `io.ErrUnexpectedEOF` inside a frame | `TestReadFrameCutInsideAFrame` |
| MQ-P1-err-61 (note) | fixed `9c618ca`: a corrupt CA certificate wraps `ErrInvalidCAFile` | `TestNewClientTLSConfigWithCABadFiles` |
| MQ-P1-wire-07 (note) | fixed `9c618ca`: 3.1.1 type 15 logged as reserved; the 3.1.1 server DISCONNECT keeps its teardown (same outcome) | `TestReservedPacketTypeOn311` |
| MQ-P1-sess-160 (low, pre-merge) | fixed `897013f`: an empty ClientID with no Assigned Client Identifier (every 3.1.1 client) starts clean on every connect instead of failing each reconnect; the 3.1.1 encoder refuses the combination (completes wire-13) | `TestEmptyClientIDAlwaysStartsClean`, `TestEncodeConnectEmptyClientIDNeedsCleanSession311` |
| MQ-P1-flow-164 (note, pre-merge) | fixed `897013f`: uncarriable stored messages dropped before the quota is seeded (`dropUncarriable`), so no permit is handed back | `TestReplayDropDoesNotOverCreditTheQuota`, `TestReplayDropsWhatTheNewSessionCannotCarry` |
| MQ-P1-conc-163 (low, pre-merge) | fixed `897013f`: the stop check runs under the lock that starts the lifecycle (`startSince`) | `TestStopEndsConnectWithRetry` |
| MQ-P1-doc-161, -doc-162, -api-166 (low, low, note, pre-merge) | fixed `897013f`: README breaker classification, `CleanStart` doc, `CLAUDE.md` quota/connMu/resume lines, CHANGELOG `Unsubscribe` line | — (doc) |
| MQ-P1-conc-165 (note, pre-merge) | carried to phase 2 (X3): a second concurrent `Disconnect` returns nil while the first one's goroutines still run | — |
| Held wording (pre-merge) | fixed `897013f`: the bound-105 test comment and the `publishAcked` comment describe behaviour only | — |
| Fuzz-smoke (gates) | fixed `897013f`: `FuzzMatchTopicWalk`'s reference follows the fail-closed `#` (api-10); `FuzzPublishDecodeRoundTrip` skips a Response Topic the encoder refuses (decode stays lenient so a publisher cannot end subscribers' connections); both failing inputs kept as seeds | `make fuzz-smoke` |
| MQ-P0-err-08 (note, carried) | carried to phase 4 with api-110: unreachable while no caller can plug in a store; the remedy is the `SessionStore` contract | — |
| MQ-P1-api-110 (note) | carried to phase 4: `/v2` ledger candidate (exported `SessionStore` that cannot be plugged in) | — |
| MQ-P1-api-11 (note) | carried to phase 4: `/v2` ledger candidate (unused `V3ConnackError`, 3.1.1 return codes 6–255) | — |
| MQ-P1-doc-01 (low) | carried to phase 3 (docs): `doc.go` repeatable-property limit | — |
| MQ-P1-cite-02, MQ-P1-doc-60 (low, merged) | carried to phase 3 (cite) | — |
| MQ-P1-cite-03 (note) | carried to phase 3 (cite) | — |
| MQ-P1-doc-59 (note) | carried to phase 3 (docs): the lock-order paragraph | — |
| MQ-P1-doc-104 (low) | carried to phase 3 (docs): `Publish` outcome after a failure past the wire | — |
| MQ-P1-doc-112 (note) | carried to phase 3 (docs): `ReasonError` example (same as phase 0's `mqtt.NotAuthorized` row) | — |
| MQ-P1-conc-57 (note) | carried to phase 2 (X3): TLS `close_notify` before waiters fail | — |
| Implementer note | carried to phase 3: `DecodeSuback`/`DecodeUnsuback` return `ErrProtocolViolation` for an unsupported `Version` while `protocol/errors.go` says every decode failure wraps `ErrMalformedPacket`; `FuzzTopicMatch` stalls at 0 execs/s after a few seconds | — |
| Consumer rows (G) | consumer: go-mtec2mqtt, go-keba2mqtt, go-daikin2mqtt, go-zendure2mqtt, openccu-loom announce through the `Breaker` (fixed here by api-100 on the lift); go-keba2mqtt, go-mtec2mqtt keep a private `ConnectWithRetry` (lift item); go-zendure2mqtt subscribes again after every `Connect`, doubling the client's own replay (issue) | — |

## Break ledger

Decision 21: phase 4 decides whether these justify `/v2`.

| ID | Change | Kind | Phase |
| --- | --- | --- | --- |
| MQ-P0-api-20 | reject userinfo in `BrokerURL` | signature-free break | 4 |
| MQ-P1-api-100, -api-101 | `Breaker` classification (`ErrNotConnected`, reason codes other than 0x80/0x83/0x97 neutral) | behaviour fix in v1 (decisions 32, 33); listed so phase 4 sees it | — |
| MQ-P1-sess-50, -sess-160 | first connect, and every connect without an identity to resume under, starts clean | behaviour fix in v1 (decision 34); no consumer uses `CleanStart: false` | — |
| MQ-P1-err-113, -err-106, -conc-107, -sess-102, -wire-04, -api-10, -err-08 | `Disconnect`/`Stop` report a ctx that ended first; `ConnectWithRetry` gives up on permanent errors; `Unsubscribe` drops the registration; `protocol` encoders refuse invalid topics; `MatchTopic` fails closed; `ReadFrame` returns `io.ErrUnexpectedEOF` inside a frame | behaviour fixes in v1, each with its `CHANGELOG.md` line; listed so phase 4 sees them (pre-merge read) | — |
| MQ-P1-api-110 | `SessionStore` contract or removal | candidate | 4 |
| MQ-P1-api-11 | `V3ConnackError` unused | candidate | 4 |

## Owner calls

None for repository settings in this phase.
