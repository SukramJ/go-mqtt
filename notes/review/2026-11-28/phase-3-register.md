# Phase 3 — the dispositions

Branch `review/p3` from `f109b2d` (the phase-2 merge); the pull request is
squashed, its single commits stay retrievable through the pull request's
reference. Sources: `phase-3-A.md` (arch and tests, IDs 01–49),
`phase-3-D.md` (docs and supply, 50–99), `phase-3-C.md` (cite, 100–149),
`phase-3-verify.md` (verdicts, deduplication, the fix groups),
`phase-3-premerge.md` (the pre-merge read, IDs 170+), `decisions.md` rows
40–43. Severity is the verifier's where it re-graded, else the reporter's.
Every behaviour test named here carries its row ID in its comment and was
shown red without its fix; every guard row was shown to bite (the named
production line mutated, the test red with its message, restored, green).

Commits of the wave: coordinator `8d95190` (alias reason codes), `25e2b9d`
(PUBCOMP error after PUBREC success), `b588838` (3.1.1-only broker named),
`6ea9fff` (security docs), `43ced5a` (contract docs), `484da53` (auto-merge
timeout, 3.1.1 subscription-identifier pin), `c36696a` (lint of the merge),
`8cf7e13` (pre-merge read); implementer branch `review/p3-impl` (43 commits,
`145ab5c`..`f394108`, one per row), merged in `c5de75a`. Regression tests:
`review_round8_test.go`, `review_round8c_test.go`,
`protocol/review_round8_test.go`, `protocol/review_round8c_test.go`,
`example_test.go`, `e2e/gencert/main_test.go`, the mock self-tests and the
strengthened tests named below.

Nothing was held in this phase. Gates at `8cf7e13`: `make check`,
`cover-check` (95.9 %, 98.2 %), `fuzz-smoke`, `vuln`; e2e against
mosquitto and EMQX at `c5de75a` with `MQTT_E2E_REQUIRE=1` (0 skips).

## Fixed

| Row | Disposition | Guard |
| --- | --- | --- |
| MQ-P3-test-01 (medium) | fixed `145ab5c`: the mock sends no PUBREL after a PUBREC ≥ 0x80 ([MQTT-4.3.3-4]); the peer-50 QoS 2 guard now bites (the `StoredInboundID` mutation turns `TestPublishContentRefusedAtQoS2EndsTheExchange` red) | `TestMockBrokerSendsNoPubrelAfterFailedPubrec` |
| MQ-P3-test-02 (low, regraded) | fixed `109640b`: `make test-e2e` sets `MQTT_E2E_REQUIRE=1`; a missing broker fails instead of skipping | e2e `TestMain`; brokers down → FAIL |
| MQ-P3-test-03 (low) | fixed `c77c0c5` | `TestQoS2DuplicatePubrecInPubrelStateResendsPubrel` and the no-PUBREL assertion after a failed PUBREC |
| MQ-P3-test-04 (low) | fixed `47b6a40`: unexported `TCPClient.newLink`, 13 fixtures through `r8iLink`, two production nil branches dropped | the `inboundQuotaExceeded` mutation fails with the guard's message |
| MQ-P3-test-05 (note) a, c, d, e | fixed `edcb7cc`, `f394108`: fixed-header flag check, refused CONNACK clears Session Present and closes, every CONNACK property, `PubcompReason` knob | `TestMockBrokerRefusesBadFixedHeaderFlags`, `TestMockBrokerRefusedConnackClearsSessionPresentAndCloses`, `TestMockBrokerConnackCarriesEveryConnackProperty`, `TestMockBrokerPubcompReason` |
| MQ-P3-test-06 (note; carried `FuzzTopicMatch` stall) | fixed `08f6f4b`: `FUZZ_MINIMIZE` (5 s) in `fuzz-run`; 343k execs in 30 s | `make fuzz-smoke` |
| MQ-P3-test-07 (note; carried MQ-P2-test-166 fuzz part) | fixed `74305ee` | `FuzzPublishContentErrorContract` (nil-packet and lost-alias mutations red) |
| MQ-P3-test-08 (low; carried MQ-P2-test-114) | fixed `8d32be0`: event-driven, flap count exact under `synctest`, watchdog test fails without pings | `TestLifecycleStableConnectionReconnectsImmediately`, `TestLifecycleServerKeepAliveOverridesPingCadenceAndWatchdogStillTrips` |
| MQ-P3-test-09 (note; carried MQ-P0-test-04 rest) | fixed `f7a09af` for 15 of 17 sites (no production hook needed); `review_round4_test.go:948` keeps its window as proposed; `lifecycle_test.go:126` under test-08 | the 11 tests listed in the commit |
| MQ-P3-test-10 (note; carried MQ-P0-log-60) | fixed `46ebeab` | `TestHandlerPanicLogRate` |
| MQ-P3-test-11 (low) | fixed `a6908e0`: requires a certificate verification error | `TestConnectTLSHandshakeFailsUntrustedCert` |
| MQ-P3-test-12 (note) bullets 1, 3 | fixed `53778de`: duplicate PUBREL test removed; the breaker race test asserts a transition | `TestBreakerStateStringAllValues`, the breaker race test |
| MQ-P3-test-13 (note) | fixed `7267293`: `gencert` checks that CA, certificate and key belong together, writes atomically | `TestRunRegeneratesAnInconsistentSet` |
| MQ-P3-test-14 (note) | fixed `18f26f7`: e2e TLS through `NewClientTLSConfigWithCA`; wrong ServerName requires a verification error | e2e TLS scenarios (ran at `c5de75a`) |
| MQ-P3-sess-15 (low, regraded) | fixed `25e2b9d`, `8cf7e13` (sess-171): a PUBCOMP error after PUBREC Success completes the `Publish` as delivered; `mqtt.tcp.pubcomp_error` (warn with a waiter, debug for a replayed PUBREL) | `TestPubcompErrorAfterSuccessfulPubrecIsDelivered` |
| MQ-P3-peer-104 (low; decision 40) | fixed `8d95190`: DISCONNECT 0x82 for an alias with no mapping, 0x94 for alias 0 or above the maximum; a decoded Topic Alias 0 wraps `ErrProtocolViolation` and `ErrMalformedPacket` | `TestInboundUnknownTopicAliasDisconnects0x82` (was `…0x94`), `TestTopicAliasZeroDisconnects0x94`, `TestRefusedPublishWithUnknownAliasDisconnects0x82`, `TestTopicAliasZeroWrapsProtocolViolation` |
| MQ-P3-doc-50, -doc-51 (low; decision 41) | fixed `6ea9fff`, `8cf7e13` (doc-174): README "Security", `SECURITY.md`, `CHANGELOG.md` `### Security` with the verifier's two corrections | — (doc) |
| MQ-P3-doc-54, -57, -58, -60, -61, -62, -67 (`MaximumPacketSize`), -71 (`tls_config.go`) | fixed `43ced5a` (coordinator wording) | doc-57: `TestSubscriptionIDOnV311IsRefused` |
| MQ-P3-doc-52, -53, -55, -56, -59, -63, -64, -65, -66, -67 (rest), -68, -69 (text), -70, -71 (rest), -72 | fixed `c45e04d`..`515bc39` | doc-55: `ExampleReasonError` |
| MQ-P3-doc-69 code | fixed `b588838`: a 5.0 Connect answered with the 3.1.1 CONNACK 0x01 returns `*ReasonError` 0x84 | `TestV5ConnectAgainstV311OnlyBrokerNamesTheVersion` |
| MQ-P3-cite-100, -101, -102, -103, -105, -106, -107, -108, -109, -110, -111 | fixed `f4910ab`..`0ef7ecc` with `phase-3-C.md`'s texts; IDs grepped against the pinned texts | — |
| MQ-P3-sup-50 | fixed `484da53`: `timeout-minutes: 5` on the auto-merge job | yamllint `key-duplicates` |
| MQ-P3-sup-51, -sup-52 | fixed `683bfb6`, `d4b2360`, `8cf7e13` (sup-176: the hook judges the staged copy) | — |
| MQ-P3-api-17 doc part (decision 42) | folded into doc-57 | — |

## Pre-merge read (`phase-3-premerge.md`)

| Row | Disposition |
| --- | --- |
| MQ-P3-test-170 (low) | fixed `8cf7e13`: the refused-PUBLISH alias test now carries a real content error (ill-formed User Property); bites with `refusePublish` forced to 0x94 |
| MQ-P3-sess-171 (note) | fixed `8cf7e13`: warn only when a waiter was signalled |
| MQ-P3-peer-172 (note) | fixed `8cf7e13` for the doc line in `protocol/errors.go`; a dedicated sentinel → phase 4 API pass (decision 43) |
| MQ-P3-cite-173, -doc-174, -doc-175, -sup-176, -doc-177 (notes) | fixed `8cf7e13` |

## Carried

| Row | Disposition |
| --- | --- |
| MQ-P3-api-16, MQ-P3-api-17 (`ProtocolVersion()` accessor), MQ-P3-api-18, MQ-P3-peer-19, MQ-P3-peer-172 (sentinel) | phase 4 API pass (decision 43) |
| Implementer note | phase 4: the stall-rule check in `TestBlockedHandlerIsNotAStalledQuota` stays green without its handler condition; the `readBytes` and `closeSocket` nil branches remain |
| MQ-P2-sess-163, -sess-167 | phase 4, as carried by phase 2 |

Carried rows of earlier phases assigned to phase 3 are all disposed in the
reports' section 5 (A, D, C) and above: MQ-P0-test-04 → test-09,
MQ-P0-log-60 → test-10, MQ-P0-test-05 rest and MQ-P1 doc rows → doc-52..68,
MQ-P0-doc-20/-data-21 → doc-50, MQ-P0-bound-19 → doc-67, MQ-P1-cite-02/-doc-60
→ cite-100, MQ-P1-cite-03 → cite-101, MQ-P0-cite-50 holds (C), the
MQ-P2 rows of `phase-2-verify.md` section 5 → doc-58..66, test-07, test-08.

## Break ledger

Decision 21: phase 4 decides whether these justify `/v2`.

| ID | Change | Kind | Phase |
| --- | --- | --- | --- |
| MQ-P3-api-17 | refuse `WithNoLocal` and the other 5.0-only subscribe options on 3.1.1 (consumer: go-hamqtt `publisher/gomqtt/gomqtt.go` `SubscribeNoLocal`, `SubscribeAttributed`) | break, `/v2` ledger (decision 42) | 4 |
| MQ-P3-api-18 | only if `EncodeAck` or sentinel texts are removed rather than aliased | possible break | 4 |
| MQ-P3-peer-104 | DISCONNECT reason byte for invalid aliases | behaviour fix in v1, `CHANGELOG.md` line | — |
| MQ-P3-sess-15 | `Publish` returns nil after PUBREC Success + PUBCOMP error | behaviour fix in v1, `CHANGELOG.md` line | — |
| MQ-P3-doc-69 code | `*ReasonError` 0x84 instead of a malformed-packet error for a 3.1.1-only broker | behaviour fix in v1, `CHANGELOG.md` line | — |

## Owner calls

None for repository settings in this phase.
