# Phase 4 — the dispositions

Branch `review/p4` from `0d6a5b9` (the phase-3 merge); the pull request is
squashed, its single commits stay retrievable through the pull request's
reference. Phase 4 is convergence: full-cut runs over the HEAD of the day
until one yields no new high or medium, the API pass of decision 43 and the
`/v2` decision of decision 21.

Sources: run 1 `phase-4-run1-R.md` (peer side, IDs 101–139),
`phase-4-run1-C.md` (caller side and API pass, 140–179),
`phase-4-run1-verify.md` (180–199); run 2 `phase-4-run2-R.md` (201–239),
`phase-4-run2-C.md` (240–279), `phase-4-run2-verify.md` (280–299); run 3
(narrow, decision 51) `phase-4-run3-D.md` (301–339),
`phase-4-run3-verify.md` (380–399); `decisions.md` rows 44–55. Severity is
the verifier's where it re-graded, else the reporter's. Every behaviour test
named here carries its row ID in its comment and was shown red without its
fix; every guard row was shown to bite (the named production line mutated,
the test red, restored, green).

**Convergence:** run 1 yielded two mediums (api-140, bound-180), run 2 none
(phase 4 converged, decision 49), run 3 over the run-2 fix delta none.

Commits: decisions `5895366`, `781f9ed`, `d32503f`; run 1 coordinator
`510d055`, `dc84519`, `b1c7a6a`, `5cd21c2`, implementer `8cd4751`, `d21f399`,
`7162dc0` (merged `6a2582a`); run 2 coordinator `2aebd43`, `6470135`,
`239e53d`, `11ce472`, `7735c67`, implementer `99fef1f`, `2039019`, `88ad895`,
`7103717`, `37c4ac7`, `50ee699` (merged `51852cd`, lint `fc40a1a`); run 3
coordinator `826405d`, `c525b7b`. Regression tests:
`review_round9c_test.go`, `review_round9c_session_test.go`,
`review_round9c_stall_test.go`, `review_round9c_idle_test.go`,
`review_round9i_test.go`, `review_round9i2_test.go`,
`protocol/review_round9c_test.go`.

Held rows (published with this pull request): MQ-P4-bound-180 (medium,
`phase-4-run1-verify.md` appendix), MQ-P4-sess-204 (note,
`phase-4-run2-R.md` appendix), MQ-P4-bound-301, MQ-P4-sess-302 (notes,
`phase-4-run3-D.md` appendix), MQ-P4-bound-380 (note,
`phase-4-run3-verify.md`).

## Fixed

| Row | Disposition | Guard |
| --- | --- | --- |
| MQ-P4-api-140 (medium) | fixed `dc84519` (decision 44): `Breaker` doc names the deadline limit; opt-in `BreakerConfig.SlowPublish`; `context.Canceled` neutral | `TestBreakerSlowPublishCountsDeadlines` |
| MQ-P4-bound-180 (medium, held) | fixed `510d055` (decision 44): the stall verdict is judged on the quota's clock (`progressAt`), so short-deadline callers see it | `TestStallRuleHoldsForShortCallerDeadlines`, `TestQuotaStallVerdictOnContextEnd` |
| MQ-P4-sess-101 (low) | fixed `b1c7a6a`, `5cd21c2`: stored PUBRELs replay at once and hold no permit (`link.permitless`, [MQTT-3.3.4-8]) | `TestReplayedPubrelsAreNotPacedByReceiveMaximum`, `TestApplySessionSeedsQuotaMinusInflight` |
| MQ-P4-sess-102 (note) | fixed `b1c7a6a`: a PUBREC for a queued PUBLISH leaves the queue, its PUBREL is permit-less | `TestPubrecForQueuedEntryDoesNotOvercommit` |
| MQ-P4-sess-103 (note), MQ-P2-sess-167 (note) | fixed `b1c7a6a`: inbound QoS 2 and PUBREC store updates under `underLink` | `TestStalePubrecRewriteDoesNotReachTheNewSession`, `TestUnderLinkSkipsAStoppedLink` |
| MQ-P4-test-105 (note) | fixed `510d055`: `closeSocket` nil branch removed; `newLink` allocates the read meter | — |
| MQ-P4-sess-141 (low; carried MQ-P2-sess-163) | fixed `b1c7a6a`: the read loop confirms the subscription before it wakes `Subscribe` | `TestSubackConfirmsBeforeTheWaiterWakes`, `TestSubscribeWiresTheConfirmHook` |
| MQ-P4-test-142 (low) | fixed `8cd4751` | `TestBlockedHandlerWithProgressIsNotAStall` |
| MQ-P4-api-143 (note), MQ-P0-api-20 (ledger) | fixed `b1c7a6a` (decision 47): `Connect` refuses userinfo or an empty host | `TestBrokerURLRefusesUserinfoAndEmptyHost`, `TestConnectLogsRedactedBrokerURL` |
| MQ-P4-conc-144 (note) | fixed `7162dc0`, completed by conc-240 | `TestRestartBehindAnUnwindingStart` |
| MQ-P4-test-145 (note) | fixed `d21f399` | `TestNoOnDisconnectAfterTheRunContextEnds` |
| MQ-P4-bound-201 (low), MQ-P4-test-280 (note) | fixed `2aebd43` (decision 50): a stall is judged only while the read loop idles between packets with nothing unread and completed a packet since the quota's last progress | `TestSlowInboundFrameIsNotAStall`, `TestSlowInboundFrameDoesNotLoopReconnects`, `TestSmallFrameThenSlowFrameIsNotAStall` |
| MQ-P4-sess-202 (note), MQ-P4-sess-246 (duplicate) | fixed `6470135`: the SUBACK hook runs under `waitersMu` before the waiter leaves the table | — (window without a hook; read) |
| MQ-P4-sess-204 (note, held) | fixed `6470135`, `7735c67`: PUBREC rewrite re-checks under the guard; failed-write cleanup under `settleMu`, also on a stopping link (MQ-P2-err-105 holds) | `TestPubrecDuringFailedWriteCleanupLeavesNoPhantomPubrel`, `TestPublishOnATornDownLinkReportsConnectionLost` |
| MQ-P4-sess-302 (note, held) | fixed `c525b7b` (decision 54, shape A): the cleanup takes the guard of the link that owns the quota generation | `TestFailedWriteCleanupTakesTheOwningLinksGuard` |
| MQ-P4-conc-240 (low) | fixed `99fef1f`: a superseded `Start` leaves the restart alone; `CHANGELOG.md` line states what holds | `TestSupersededStartLeavesTheRestartConnected`, `TestSupersededStartSucceedsBehindTheRestart` |
| MQ-P4-conc-241 (note) | fixed `2039019` (decision 52): comment reworded, behaviour kept | `TestStartOnAConnectedClientIsNotAdopted` |
| MQ-P4-test-244 (low) | fixed `88ad895` | `TestSubscribeWiresTheConfirmHook` |
| MQ-P4-api-242, MQ-P4-api-243 (notes) | fixed `239e53d`: `PublishSize` and `SlowPublish` docs state their limits | — |
| MQ-P4-api-249 (note) | fixed `239e53d`, `37c4ac7`: `ErrConnectionRefused` deprecated; the scheme is checked before the host | `TestSchemelessBrokerURLIsBad` |
| MQ-P4-test-247, MQ-P4-test-248 (notes) | fixed `7103717`, `50ee699` | `TestConnectResultSessionExpiryZeroOn311`, `TestV5SubscribeOptionsDoNotWarnOn50`, `TestQuotaStallVerdictOnContextEnd` |
| MQ-P4-api-303 (low) | fixed `826405d`: no part of userinfo in the unsupported-scheme error | `TestUnsupportedSchemeErrorNamesNoUserinfo` |
| MQ-P4-test-305 (low), MQ-P4-docs-306 (note) | fixed `826405d` | `TestIdleGapThenSlowFrameIsNotAStall`, `TestSilentWithholderIsNotJudged` |

## API pass (decisions 43, 45, 46)

| Row | Disposition | Guard |
| --- | --- | --- |
| MQ-P3-api-16 | added `(*TCPClient).PublishSize`, `PacketTooLargeError` (matches `ErrPacketTooLarge`, same text) | `TestPublishSizeAndPacketTooLargeError` |
| MQ-P3-api-17 (accessor) | added `(*TCPClient).ProtocolVersion` | `TestProtocolVersionAccessor` |
| MQ-P3-api-17 (refusal) | **accepted for v1** (decision 46): documented, one `mqtt.tcp.subscribe_options_ignored` warning per client; the refusal stays a `/v2` item | `TestV5OnlySubscribeOptionsWarnOnceOn311` |
| MQ-P3-peer-19 | added `ConnectResult.SessionExpirySeconds` | `TestConnectResultSessionExpiry`, `TestConnectResultSessionExpiryZeroOn311` |
| MQ-P3-peer-172 | added `protocol.ErrTopicAliasInvalid` | `TestTopicAliasZeroWrapsItsSentinel` |
| MQ-P3-api-18 | added `protocol.(*AckPacket).Encode`, `EncodeAck` deprecated; sentinel texts unchanged | `TestAckPacketEncodeMatchesEncodeAck` |
| MQ-P1-api-110, MQ-P0-err-08 | deprecated in v1: `SessionStore`, `StoredMessage`, `StoredKind` and its constants (0 consumer references) | — |
| MQ-P1-api-11 | deprecated in v1: `protocol.V3ConnackError` (+ `ErrConnectionRefused`, api-249) | — |

## Accepted

| Row | Reason |
| --- | --- |
| MQ-P4-wire-104 (note) | decoders stay lenient on acknowledgement reason bytes; a stricter decode gives a hostile broker nothing it lacks and a buggy one a reason to cut the link |
| MQ-P4-conf-203 (note) | frames after the client's own DISCONNECT before the teardown; pre-existing, the mock cannot observe it, the broker closes anyway |
| MQ-P4-bound-301, MQ-P4-bound-380 (notes, held) | decision 53: a withholding broker that keeps a packet half-sent or the read buffer never empty is not judged by the stall rule; documented on `AckTimeout` and in `CHANGELOG.md`; the alternatives bring back bound-201 or bound-105 |
| MQ-P4-conc-304 (note) | decision 55: generic-`Connector` residual of conc-240, impossible with `TCPClient`; stated in `CHANGELOG.md` |

## Break ledger and the version (decisions 21, 46)

The ledger is empty: every row became a v1 behaviour fix, an additive API or
a deprecation. The release is **v1.9.0**; no `/v2`. The one item that would
need a `/v2` if one is cut later: refusing the 5.0-only subscribe options on
an MQTT 3.1.1 link (MQ-P3-api-17). The vanity host resolves
`sukramj.dev/go-mqtt/v2` to the repository (measured 2026-11-29: `go list -m
sukramj.dev/go-mqtt/v2@0d6a5b9` resolves and is refused only for the
`go.mod` path).

## Lift wave (go-hamqtt first, then the seven others)

- Every consumer: `go-mqtt` v1.9.0; no code change is forced.
- go-homeconnect2mqtt: set `AckTimeout` at or below its 5 s publish deadline
  or `BreakerConfig.SlowPublish` (api-140); operator note that a
  `BrokerURL` with userinfo or without a host is refused (api-20).
- openccu-loom: operator note on the `BrokerURL` refusal; for a
  `protocol_version: "3.1.1"` deployment the `subscribe_options_ignored`
  warning appears once (go-hamqtt `Split` passes `WithNoLocal`).
- go-daikin2mqtt, go-homeconnect2mqtt, go-keba2mqtt, go-mtec2mqtt
  (optional): replace the 64-byte size guess by `PublishSize`.
- Stale "Breaker counts ErrNotConnected" workarounds (phase 1):
  go-unifi2mqtt `internal/coordinator/plane.go`, go-homeconnect2mqtt
  `internal/haplane/transport.go`, `cmd/homeconnect2mqtt/main_test.go`.

## Owner calls

None for repository settings in this phase. The `v1.9.0` tag after the
merge needs the owner's go (decision 22).

## Lift wave (2026-12-01 – 2026-12-02, done)

All eight consumers pin v1.9.0: go-hamqtt in its own review, the six
bridges in L2, openccu-loom in L3.

| Consumer | Took | Pull request, merge commit |
| --- | --- | --- |
| go-daikin2mqtt | `PublishSize`, `Breaker.Reset` on connect | #119 `5450e73` |
| go-homeconnect2mqtt | `BreakerConfig.SlowPublish` 4 s below its 5 s deadline (api-140), `BrokerURL` note (api-20), `PublishSize`, `Breaker.Reset`, stale `ErrNotConnected` comments fixed | #85 `1fca2bf` |
| go-keba2mqtt | `PublishSize`, `Breaker.Reset` | #19 `8ba7e4e` |
| go-mtec2mqtt | `PublishSize`, `Breaker.Reset` | #99 `5ffc6c8` |
| go-unifi2mqtt | `Breaker.Reset`, stale `ErrNotConnected` comments fixed | #64 `7041d0e` |
| go-zendure2mqtt | `Breaker.Reset` | #87 `2977529` |
| openccu-loom | `BrokerURL` note and the 3.1.1 `subscribe_options_ignored` warning documented; a `broker_url` with user information is refused on save | #1208 `5331aff3` |

Correction to "no code change is forced" above (go-hamqtt phase 4,
api-147): v1.9.0 turned tests red — `TestMQTTSessionPublishIsCircuitGated`
in go-daikin2mqtt, go-homeconnect2mqtt and go-zendure2mqtt (`ErrNotConnected`
is breaker-neutral) and go-homeconnect2mqtt's encoder test with an empty
topic. Production code needed no change.

Follow-up: go-homeconnect2mqtt keeps its availability-marker bypass of the
breaker (owner L2-5, note only).

Releases of the wave, each on the owner's go: go-ha2fabric 0.8.0 (#91
`6c5788d`), go-daikin2mqtt v0.19.0 (#120 `d2e55f5`), go-homeconnect2mqtt
v0.21.0 (#86 `7fa0d8b`), go-keba2mqtt v0.5.0 (#20 `dd3260c`), go-mtec2mqtt
v4.2.0 (#100 `24cf1c9`), go-unifi2mqtt v3.2.0 (#65 `cf02801`),
go-zendure2mqtt v0.17.0 (#88 `ddcb289`). openccu-loom is merged and not
released (owner, 2026-12-02).
