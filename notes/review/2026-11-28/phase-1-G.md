# Phase 1 — unit G: the API and the caller-side state

- **Unit:** G (reviewer Opus), HEAD `7d8d646`, worktree `go-mqtt-review`,
  branch `review/p1`. Finding IDs `MQ-P1-<theme>-100` … `-114`.
- **Files read whole:** `client.go` (220), `options.go` (243), `errors.go` (98), `publish.go`
  (428), `session.go` (391), `lifecycle.go` (457), `breaker.go` (426).
- **Read in slices:** `adapter_tcp.go:49-119` (TCPConfig), `:338`, `:389`
  (store wiring), `:399-470` (accessors, `Connect` head), `:500-520`
  (CONNACK refusal), `:560-600` (replay order), `:652-846`
  (`applySession` … `Disconnect`), `:1004-1102` (subscription registry);
  `pump.go:620-640` (`storeContains`); `test_mock_broker.go:1-40`,
  `:1018-1066`, function list; tests `review_round4_test.go:270-290`,
  `ack_edges_test.go:445-470`, `adapter_integration_test.go:28-46`,
  `:95-160`, `helpers_test.go` function list.
- **Consumers (decision 23):** every file importing `sukramj.dev/go-mqtt`
  in the eight archives under `scratchpad/consumers/` (28 non-test files),
  grepped for every exported identifier, then read at the call sites cited
  below.
- **Probed (measured):** `scratchpad/p1/G-probe/lib/gprobe_test.go` (+
  `gprobe_helper_test.go`) on a `git archive` copy of HEAD, `GOMAXPROCS=1
  go test -p 1 -count=1 -run TestGProbe`: nine probes, all red at HEAD
  (each failure message starts `MEASURED:`). Binary probe
  `scratchpad/p1/G-probe/bin1` (a consumer `main` built against HEAD with
  and without `test_mock_broker.go`).

## Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P1-api-100 | medium | open | `Breaker` counts `ErrNotConnected`/`ErrConnectionLost`: an outage opens it, the online announce after the reconnect is refused; five consumers announce through it, two built a bypass |
| MQ-P1-api-101 | low | open | one topic the broker's ACL denies opens the circuit for every topic |
| MQ-P1-sess-102 | medium | open | `Unsubscribe` while disconnected (or on ack timeout / ctx cancel) keeps the local registration, which every reconnect re-SUBSCRIBEs for the life of the process |
| MQ-P1-err-103 | low | open | the ack timeout has no exported sentinel; a caller can tell it only by its text |
| MQ-P1-doc-104 | low | open | `Publish` does not say that an error after the PUBLISH went out leaves the outcome unknown (it may still be delivered) |
| held: MQ-P1-bound-105 | high | held | — |
| MQ-P1-err-106 | low | open | `ConnectWithRetry` retries errors that cannot heal (`ErrLifecycleStarted`, `ErrLifecycleStopped`, `ErrBadBrokerURL`, an invalid will topic) |
| MQ-P1-conc-107 | low | open | `Lifecycle.Stop` between `ConnectWithRetry` attempts does not stop it; the lifecycle comes up after `Stop` returned |
| MQ-P1-sess-108 | low | open | a failed re-`Subscribe` with a new subscription identifier rolls back handler and options but keeps the new identifier; stamped deliveries of the live subscription are dropped |
| MQ-P1-api-109 | low | open | `Lifecycle` has no disconnect / reconnect-failure hook; consumers poll `IsConnected`, one re-implements the loop |
| MQ-P1-api-110 | note | open | `SessionStore`, `StoredMessage`, `StoredKind` are exported but cannot be plugged in; no consumer uses them (`/v2` ledger candidate) |
| MQ-P1-api-111 | low | open | `test_mock_broker.go` links `testing` into every consumer binary (+29 143 bytes, `testing.init`) |
| MQ-P1-doc-112 | note | open | the `ReasonError` doc example `mqtt.NotAuthorized` does not compile; reason-code constants live only in `protocol` |
| MQ-P1-err-113 | note | open | `TCPClient.Disconnect` returns nil when its ctx expires before the loops exit; `Lifecycle.Stop` cannot report an incomplete shutdown |
| MQ-P1-api-114 | note | open | `LifecycleConfig` zero `Jitter` means "off" while every other zero field means "default" |

Counts: high 1 (held), medium 2, low 7, note 4 (15 rows; 9 measured, 6
inferred). Consumer rows: 4 (below). Carried rows: 2 (dispositioned below).

## Findings

### MQ-P1-api-100 — the breaker trips on a disconnect and refuses the reconnect's first publish

- **Where:** `breaker.go:398-400` (`ErrConnectionLost`, `ErrNotConnected`
  countable), `breaker.go:95-96` (documented so); the stated purpose
  `breaker.go:87-89` ("the degraded-broker case the reconnect loop cannot
  see: the TCP link is up, but the broker stops acknowledging"); no reset
  path (no exported method besides `State`/`Publish`, `breaker.go:168`,
  `:175`). Pinned by `review_round4_test.go:280`.
- **Claim:** `ErrNotConnected` and `ErrConnectionLost` are fail-fast errors —
  no publish waits out `AckTimeout` on a dead link (`publish.go:55-58`,
  `CLAUDE.md` "Fail-fast") — so opening the circuit on them saves nothing,
  and it contradicts the breaker's own purpose (the link is not up). A bridge
  publishing through the breaker during an outage opens it after five
  publishes; `openedAt` is refreshed by each failed half-open probe while
  the outage lasts (`breaker.go:276-282`). When `Lifecycle` reconnects, the
  `OnConnect` callback's availability publish ("online", retained) meets an
  open circuit and gets `ErrCircuitOpen`; nothing retries it, so the
  retained marker stays at the Last Will's "offline" until the next
  reconnect, while the bridge publishes state. Nothing in go-mqtt resets the
  breaker on reconnect.
- **Measured:** `TestGProbeBreakerOpensOnOutageAndRefusesFirstPublishAfterReconnect`:
  five `ErrNotConnected`, then the inner publisher succeeds; the next
  publish returns `mqtt: circuit open` (state `open`).
- **Consumers (the API's measure):** two consumers found it and built a
  bypass, each with a long comment naming this mechanism:
  `go-unifi2mqtt/cmd/unifi2mqtt/main.go:316-327`,
  `internal/coordinator/plane.go:186-205`;
  `go-homeconnect2mqtt/internal/haplane/transport.go:128-141`,
  `cmd/homeconnect2mqtt/main.go:265-284`. Five announce online through the
  breaker (consumer rows below).
- **Proposed fix (smallest):** make `ErrNotConnected` and
  `ErrConnectionLost` neutral in `countableFailure` (they say "no link", the
  reconnect loop's business, not "broker degraded"), and add
  `func (b *Breaker) Reset()` (transition to closed with an epoch bump, queued
  `OnStateChange`) for callers that want to clear it in `OnConnect`. The
  first half is a behaviour change, the second additive.
- **Guard:** the probe as a regression test (outage of N×`ErrNotConnected`,
  then success → admitted); `review_round4_test.go:280` flips to `false`.
- **Break:** no signature; behaviour yes (`CHANGELOG.md`). Call sites that
  then become unnecessary but stay correct: the two bypasses above.
- **Needs coordinator:** yes (public behaviour of an exported type).

### MQ-P1-api-101 — a per-topic broker rejection opens the circuit for every topic

- **Where:** `breaker.go:419-421` (every `*ReasonError` with a failure code
  counts), `breaker.go:95-97`.
- **Claim:** reason codes such as 0x87 Not authorized (an ACL on one topic),
  0x90 Topic Name invalid, 0x99 Payload format invalid describe that one
  message, not the broker's health. Five consecutive publishes to one denied
  topic open the circuit and every healthy topic fails fast for
  `RecoveryTimeout`. Codes that do describe the broker (0x80 Unspecified,
  0x83 Implementation specific, 0x97 Quota exceeded) are a different class.
- **Measured:** `TestGProbeBreakerPerTopicRejectOpensForAll` (five 0x87 on
  `denied/x`, then `allowed/y` → `ErrCircuitOpen`).
- **Proposed fix:** count only codes that speak about the broker (0x80,
  0x83, 0x97); treat 0x87, 0x90, 0x99 as neutral; or an additive
  `BreakerConfig.Countable func(error) bool` with the current set as
  default. The verifier/coordinator picks; the list is a judgement call.
- **Guard:** table rows in the `countableFailure` test
  (`review_round4_test.go:270-290`).
- **Break:** behaviour only (or none with the hook). **Coordinator:** yes.

### MQ-P1-sess-102 — Unsubscribe that does not complete leaves a subscription the client replays for ever

- **Where:** `publish.go:317-320` (`ErrNotConnected` returned before the
  registry is touched), `publish.go:322-331` (ack timeout / ctx cancel /
  `ErrConnectionLost` return before `removeSubscriptionIfCurrent`),
  replay `adapter_tcp.go:740-775`.
- **Claim:** a caller that unsubscribes while the link is down cannot remove
  the subscription at all: the local registration stays, and the next
  `Connect` re-SUBSCRIBEs it, and every reconnect after it, for the life of
  the `TCPClient`. The same holds when the UNSUBSCRIBE went out and its
  UNSUBACK was not seen (timeout, ctx cancel, drop). All eight consumers use
  `CleanStart: true` (grep), so after a reconnect the broker holds nothing
  of the old session — the replay alone re-creates a subscription the caller
  asked to end. For a wildcard sweep this is the retained tree re-delivered
  on every reconnect to an inert handler.
- **Measured:** `TestGProbeUnsubscribeWhileDisconnectedIsReplayed`: subscribe
  `sweep/#`, TCP reset, `Unsubscribe` → `mqtt: not connected`, `Connect` →
  the broker receives a new SUBSCRIBE.
- **Consumers:** openccu-loom calls it "the structural half of the other
  defect here" and opens a throw-away client per sweep to contain it
  (`openccu-loom/internal/north/mqtt/sweep_subscriber.go:55-62`,
  `retain_cleanup.go:555-565`); go-hamqtt's snapshot sweep has no such
  containment (`go-hamqtt/publisher/sweep.go:453-462`: logs
  `snapshot.unsubscribe_failed` and moves on) and reaches every bridge that
  runs the hamqtt runtime on the shared client.
- **Proposed fix:** `Unsubscribe` removes the local registration
  (token-checked, as today) in every outcome, before or regardless of the
  round trip; on a disconnected client it returns nil when the session is
  clean (nothing at the broker to remove) and `ErrNotConnected` otherwise,
  documented as "registration removed; the broker may still hold the
  subscription until the session ends". Messages that still arrive for the
  filter find no handler and are dropped by `dispatch`, which is the
  behaviour the caller asked for.
- **Guard:** the probe as a regression test, plus a timeout variant
  (silent broker, `AckTimeout` short, reconnect, no SUBSCRIBE for the
  filter).
- **Break:** behaviour (yes, `CHANGELOG.md`); no signature. Call sites:
  `go-hamqtt/publisher/gomqtt/gomqtt.go:193-195`,
  `go-hamqtt/publisher/sweep.go:459`, openccu-loom `sweep_subscriber.go`
  `Unsubscribe`, `retain_cleanup.go:563`. Their workarounds stay correct.
- **Needs coordinator:** yes (resubscribe behaviour is a `CLAUDE.md`
  compatibility item).

### MQ-P1-err-103 — the acknowledgement timeout cannot be matched

- **Where:** `publish.go:17-19` (`errAckTimeout`, unexported), returned at
  `publish.go:395-396`; documented sentinels `errors.go:15-57`.
- **Claim:** a caller cannot tell "the broker did not acknowledge in time"
  from any other failure except by the string; it does not wrap
  `context.DeadlineExceeded` or `os.ErrDeadlineExceeded` either. Only the
  in-package `Breaker` can classify it (`breaker.go:398`), so a breaker or
  retry policy written by a consumer around any `Publisher` cannot. The
  `Publish` doc (`publish.go:21-26`) lists the other outcomes by name and
  leaves this one out.
- **Measured:** `TestGProbeAckTimeoutHasNoExportedSentinel` (the error
  `mqtt/tcp: timed out waiting for acknowledgement` matches none of
  `ErrNotConnected`, `ErrConnectionLost`, `context.DeadlineExceeded`,
  `ErrPacketIDExhausted`, `*ReasonError`).
- **Proposed fix:** export it as `ErrAckTimeout` (additive; keep the text),
  name it in the `Publish`/`Subscribe`/`Unsubscribe` docs.
- **Guard:** `TestEveryErrorfWrapsASentinel`'s family: a test that the ack
  timeout matches `ErrAckTimeout`.
- **Break:** no. **Coordinator:** yes (`errors.go`).

### MQ-P1-doc-104 — Publish does not state that a failed QoS>0 publish may still be delivered

- **Where:** `publish.go:21-30`, `client.go:143-157`; the behaviour
  `publish.go:172-197` (comments only).
- **Claim:** after the PUBLISH reached the wire, ctx cancellation, the ack
  timeout and `ErrConnectionLost` all leave the message in flight: the broker
  may still deliver it, it is resent as DUP on a resumed session, and it
  keeps its send-quota permit until acknowledged or the session is reset.
  The exported docs say only "fails with"; a caller that retries on error
  produces duplicates without knowing it.
- **Inferred** (read).
- **Proposed fix:** one paragraph on `Publisher.Publish` / `TCPClient.Publish`:
  "an error after the PUBLISH was written means the outcome is unknown";
  which errors are pre-wire (validation, `ErrNotConnected`,
  `ErrPacketTooLarge`, `ErrPacketIDExhausted`) and which are not.
- **Guard:** none (doc); phase 3 docs re-reads. **Break:** no.
  **Coordinator:** yes (a doc that states protocol behaviour).

### held: MQ-P1-bound-105 — high

### MQ-P1-err-106 — ConnectWithRetry retries errors that cannot heal

- **Where:** `lifecycle.go:430-456` (every non-nil `Start` error is retried);
  `lifecycle.go:163-166` (`ErrLifecycleStarted`), `:209-219`
  (`ErrLifecycleStopped`); `adapter_tcp.go:452-455` (`ErrBadBrokerURL`),
  `:456-467` (will topic validation).
- **Claim:** with the default `MaxAttempts` 0 ("retry until ctx is done —
  the right choice for a daemon", `lifecycle.go:391-393`) a typo in
  `BrokerURL`, an invalid will topic, a second `ConnectWithRetry` on a
  running lifecycle, or a `Stop` during the first `Start` loops for ever with
  a warning every 30 s instead of failing the boot.
- **Measured** for `ErrLifecycleStarted`
  (`TestGProbeConnectWithRetryRetriesErrLifecycleStarted`: `MaxAttempts` 4 →
  `connect gave up after 4 attempts: mqtt.lifecycle: already started`);
  inferred for the others (read).
- **Proposed fix:** return at once (wrapped) for `ErrLifecycleStarted`,
  `ErrLifecycleStopped`, `ErrBadBrokerURL` and the will-topic error (give
  the latter a sentinel or wrap `protocol.ErrMalformedPacket` as today and
  match that). CONNACK refusals (`*ReasonError`) stay retried: credentials
  can be fixed broker-side. Optional additive `RetryConfig.Permanent
  func(error) bool`.
- **Guard:** the probe, plus a bad-URL case.
- **Break:** behaviour (a boot that looped now fails). Call site:
  `go-unifi2mqtt/cmd/unifi2mqtt/main.go:343`. **Coordinator:** yes.

### MQ-P1-conc-107 — Stop does not stop a ConnectWithRetry in progress

- **Where:** `lifecycle.go:231-254` (`Stop` clears `started`, cancels a run
  context that does not exist between attempts), `lifecycle.go:450-455`
  (`ConnectWithRetry` waits on the caller's ctx only).
- **Claim:** a `Stop` that lands while `ConnectWithRetry` waits between
  attempts (or during the first `Start`, which then returns
  `ErrLifecycleStopped`, retried per err-106) is forgotten: the next attempt
  starts the lifecycle and the reconnect loop runs after `Stop` returned.
- **Measured:** `TestGProbeStopDoesNotStopConnectWithRetry` (first connect
  fails, `Stop` during the 200 ms backoff, `ConnectWithRetry` returns nil and
  the connector is connected).
- **Reach:** low — go-unifi2mqtt, the one caller, cancels ctx before its
  deferred `Stop` (`main.go:343`, `:383-391`).
- **Proposed fix:** a `stopped` flag set by `Stop` that `Start` honours
  (`ErrLifecycleStopped`) until an explicit restart, or document "cancel the
  ctx passed to `ConnectWithRetry` to abandon it". With err-106's fix the
  `ErrLifecycleStopped` path ends the retry.
- **Guard:** the probe. **Break:** behaviour if `Start` after `Stop` is
  refused (no consumer restarts a lifecycle: grep). **Coordinator:** no
  (lifecycle only) unless the restart semantics change.

### MQ-P1-sess-108 — a failed re-Subscribe keeps the new subscription identifier

- **Where:** `adapter_tcp.go:1065-1074` (`restoreSubscription` restores
  `options`, `handler`, `token`, not `subID`); set at `adapter_tcp.go:1024`;
  called from `publish.go:283-301`. (`adapter_tcp.go` is unit S's file; the
  path is the `Subscribe` API.)
- **Claim:** re-subscribing an existing filter with a different
  `WithSubscriptionID` that the broker rejects (or that times out) leaves the
  registration with the new identifier while the broker still holds the old
  one. Deliveries stamped with the old identifier no longer find their
  subscription and are dropped (`dispatch` fails closed, CLAUDE.md
  "Subscription identifiers"); the next reconnect replays the new
  identifier.
- **Measured:** `TestGProbeFailedResubscribeKeepsNewSubID` (subscribe `a/#`
  with id 1, re-subscribe with id 2 rejected 0x87, registration shows
  `subID=2`, a PUBLISH stamped 1 on `a/x` is not delivered within 1 s).
- **Proposed fix:** restore `subID` with the rest (one line). **Guard:** the
  probe. **Break:** no. **Coordinator:** no.

### MQ-P1-api-109 — Lifecycle tells the caller about connects only

- **Where:** `lifecycle.go:124-149` (`OnConnect` is the only hook),
  `lifecycle.go:315-332` (reconnect failures, including a CONNACK refusal
  `*ReasonError` from `adapter_tcp.go:515-517`, only logged), `lifecycle.go:279`
  (the drop is seen, not passed on).
- **Claim:** a caller cannot learn that the link dropped or that reconnects
  keep failing (bad credentials after a rotation, 0x86/0x87, retried at
  `MaxBackoff` for ever with one warn line each), except by polling.
- **Consumers:** `go-zendure2mqtt/internal/zendure/cloud/source.go:231-262`
  re-implements the reconnect loop to get a disconnect edge
  (`sessionUp(false)`); `go-zendure2mqtt/cmd/zendure2mqtt/main.go:246` and
  the `MQTTConnected: mqttClient.IsConnected` wiring; openccu-loom
  `internal/north/mqtt/health_probe.go:80-92` polls `IsConnected` and
  `LastConnectedAt`; go-daikin2mqtt `cmd/daikin2mqtt/main.go` uses
  `IsConnected` as `faikinConnected`.
- **Inferred** (read).
- **Proposed fix (additive):** `func (l *Lifecycle) OnDisconnect(fn
  func(context.Context))`, same contract as `OnConnect`, run on the loop
  goroutine when `lost` fires; and `LifecycleConfig.OnConnectError
  func(error)` for every failed reconnect attempt (not
  `ErrAlreadyConnected`). The carried MQ-P0-err-07 hook (below) can share
  the shape.
- **Guard:** lifecycle tests with a fake connector. **Break:** no.
  **Coordinator:** yes (new public API).

### MQ-P1-api-110 — an exported extension point nobody can plug in

- **Where:** `session.go:16-87` (`StoredKind` + constants, `StoredMessage`,
  `SessionStore`), `session.go:107-109` ("no configuration hook … yet"),
  `adapter_tcp.go:338`, `:389` (store hard-wired to `newMemStore()`);
  `CLAUDE.md` Non-Goals ("A persistent SessionStore").
- **Claim:** three exported types and three constants are public API that no
  caller can use (no field, option or constructor accepts a store; grep of
  all eight consumers: no use), and the contract they freeze is already known
  to be insufficient: the read path needs `Contains` (`session.go:97-105`),
  the publish failure path needs a conditional delete
  (`publish.go:161-167`), and `StoredMessage.Publish` is a
  `*protocol.PublishPacket`, so a persistent store would serialise codec
  types. Every consumer runs `CleanStart: true` (grep), so resumption is
  unused in the fleet today.
- **Inferred** (read + grep).
- **Proposed:** `/v2` ledger row: unexport the three types (no consumer call
  site touched), or, if a persistent store is wanted, add
  `TCPConfig.SessionStore` together with the contract lines of MQ-P0-err-08
  (below). In v1: a doc line on `SessionStore` saying it cannot be supplied.
- **Break:** yes for unexporting (ledger; zero consumer call sites).
  **Coordinator:** yes.

### MQ-P1-api-111 — the mock broker ships in every consumer binary

- **Where:** `test_mock_broker.go:23-37` (`import "testing"` in a non-test
  file), `:77`, `:128` (`*testing.T`); rationale `:14-17`.
- **Claim:** the file is compiled into the library, so `testing` (and its
  dependencies `internal/testlog`, `internal/sysinfo`, `runtime/trace`)
  becomes part of every consumer's dependency graph and binary, with
  `testing.init` running at start-up, and govulncheck and SBOMs list it. The
  rationale ("reachable from every test file in the package without
  visibility tricks") does not need a non-test file: all 21 test files that
  use it are `package mqtt` (no `package mqtt_test` file exists).
- **Measured:** a consumer `main` that only calls `NewTCPClient`
  (`G-probe/bin1`): `go list -deps` includes `testing`; `go tool nm` shows
  `testing.init`, `testing..inittask`, `testing.supportedTypes`; size
  4 532 036 bytes vs 4 502 893 with the file removed (+29 143). Renamed to
  `mock_broker_test.go`, the package's tests still compile (`go test -run
  '^$' .` ok). No flags are registered (`flag.VisitAll`: 0).
- **Proposed fix:** rename to `mock_broker_test.go`; its own test file
  `test_mock_broker_test.go` stays. `CLAUDE.md` structure table and test
  section follow (phase 3 docs).
- **Guard:** a test (or CI step) that `go list -deps sukramj.dev/go-mqtt`
  does not contain `testing`. **Break:** no. **Coordinator:** no. Phase 3
  arch owns the package cut; recorded here because the brief asks G.

### MQ-P1-doc-112 — the ReasonError example does not compile

- **Where:** `errors.go:62-66` (`re.Code == mqtt.NotAuthorized`);
  `NotAuthorized` exists only as `protocol.NotAuthorized`
  (`protocol/reason.go:37`); `client.go:29-31`, `:48-51` (aliases exist "so
  callers configure the wire dialect without importing the codec package",
  but no reason-code constant is re-exported).
- **Measured:** grep (no root declaration).
- **Proposed fix:** `protocol.NotAuthorized` in the example; optionally
  re-export the failure codes a caller matches (additive).
- **Break:** no. **Coordinator:** no (doc), yes if constants are added.

### MQ-P1-err-113 — Disconnect reports success when it gave up waiting

- **Where:** `adapter_tcp.go:823-829` (`case <-ctx.Done():` falls through to
  `return nil`); `lifecycle.go:250-252` returns that value.
- **Claim:** a `Stop`/`Disconnect` whose ctx expired before the read and
  keep-alive loops exited returns nil; the caller cannot tell a clean
  shutdown from one that left goroutines running (a blocked handler,
  MQ-P0-conc-20).
- **Inferred.** **Proposed:** return `ctx.Err()` in that branch (behaviour;
  consumers ignore the value: `_ = lc.Stop(stopCtx)` in five bridges,
  unifi logs it at debug). **Break:** behaviour, tiny. **Coordinator:** no.

### MQ-P1-api-114 — zero Jitter is "off", every other zero is "default"

- **Where:** `lifecycle.go:46-51`, `:103-114`, `DefaultLifecycle`
  `lifecycle.go:71-78`.
- **Claim:** `LifecycleConfig{Logger: l}` gets 1 s/30 s/10 s defaults but no
  jitter; the only way to get the default jitter is to start from
  `DefaultLifecycle()`. go-daikin2mqtt (`main.go:153`, `:211`) and
  go-zendure2mqtt (`main.go:137`) pass `LifecycleConfig{Logger: logger}`.
  One instance per broker, so no herd today; a trap for a fleet.
- **Inferred.** **Proposed:** document it on `LifecycleConfig`, or default
  zero to 500 ms and make negative "off" (as `FlapWindow` does) — behaviour.
  **Coordinator:** no.

## Consumer rows (decision 23)

- consumer: go-mtec2mqtt `cmd/mtec2mqtt/main.go:257`, `:363` — the online
  announce (`internal/coordinator/coordinator.go:1320-1331`) goes through the
  `Breaker`; refused after an outage (api-100). Resolved by the library fix
  on lift; otherwise a bypass like go-unifi2mqtt's.
- consumer: go-keba2mqtt `cmd/keba2mqtt/main.go:179`, `:229`;
  go-daikin2mqtt `cmd/daikin2mqtt/main.go:181`, `:297`; go-zendure2mqtt
  `cmd/zendure2mqtt/main.go:155`, `:240`; openccu-loom
  `cmd/openccu-loom/daemon_north.go:883`, `:937-939` — same as above.
- consumer: go-keba2mqtt `cmd/keba2mqtt/main.go:278-297`, go-mtec2mqtt
  `cmd/mtec2mqtt/main.go:431` — a private copy of `ConnectWithRetry`; lift
  item: use the library's (and inherit err-106).
- consumer: go-zendure2mqtt `internal/zendure/cloud/source.go:237-241` —
  `subscribeAll` after every `Connect` duplicates the client's own
  resubscribe replay (`adapter_tcp.go:578`), so each reconnect sends every
  filter twice and the broker replays retained messages twice (inferred).

## Read and found sound

- `Publish` validation order: topic, QoS ≤ 2, Response Topic wildcards on
  5.0, link check, Maximum QoS / Retain Available against the live
  `ConnectResult` (`publish.go:31-89`); QoS 0 bypasses quota and store.
- `storedCopy` clones `Payload` and `CorrelationData`; the other property
  fields are strings or package-owned (`publish.go:220-229`) — the
  buffer-ownership contract of `Publisher.Publish` holds.
- `publishAcked` release discipline: every pre-send failure releases ids and
  quota against acquire-time generations; ack timeout and ctx cancel keep
  the unit (`publish.go:94-204`). The residual window `:156-167` is as
  documented (one permit lost, never over-credit). Lock order with S's
  MQ-P0-peer-03 not re-read here.
- `requestAck` removes the waiter before releasing the id on timeout
  (`publish.go:362-372`); SUBSCRIBE/UNSUBSCRIBE ids never survive a call.
- `Subscribe` registers before the SUBSCRIBE (retained replay race) and
  rolls back token-guarded (`publish.go:277-301`), except sess-108.
  Subscription-identifier range and v3.1.1 refusal (`publish.go:264-275`).
  `RetainHandling` > 2 refused by the codec (`protocol/subscribe.go:42-43`).
- `idAllocator`: 0 never handed out, wrap at 65535, `ReleaseAt`
  generation-checked, `Reset` bumps the generation (`session.go:203-263`).
- `quota`: broadcast channel captured under the lock (no lost wake-up),
  `fail`/`reset` semantics, generation on `releaseAt`
  (`session.go:276-391`); the missing ceiling is MQ-P0-peer-03 (S).
- `memStore`: Seq kept on re-save, `All` sorted, `Reset` restarts Seq
  (`session.go:126-179`).
- `Lifecycle`: defaults for negative backoffs, inverted pair raised
  (`lifecycle.go:95-122`); stale-token drain placement (`:172-196`);
  Stop-during-Start teardown (`:207-220`); flap streak doubling capped at
  `MaxBackoff` (`:280-302`); `jittered` overflow guard and d/2 floor
  (`:358-371`); `time.After` per iteration is collected (Go ≥ 1.23).
- `ConnectWithRetry`: ctx error outranks the Start error, wraps the last
  cause (`lifecycle.go:416-457`) — apart from err-106/conc-107.
- `Breaker`: epoch guard on every outcome, half-open entry seeds
  `probes = 1` with the admission epoch read after the bump
  (`breaker.go:204-210`), neutral outcomes free only their own probe slot,
  FIFO `OnStateChange` drain with re-entrancy and panic handling
  (`breaker.go:352-391`); callbacks never overlap.
- `ReasonError.Error` quotes and bounds the peer's text on a rune boundary
  (`errors.go:85-98`).
- `SplitClient`, `LegacyHandler` (`client.go:185-220`): no state, as
  documented.

## Carried rows from phase 0

### MQ-P0-err-07 (low) — a rejected resubscribe after a reconnect is only logged

- **Re-read at HEAD:** `adapter_tcp.go:782-800` (`awaitResubscribe`, warn
  `mqtt.tcp.resubscribe_rejected` at `:796-799`); the write and
  id-exhaustion failures in `replaySubscriptions` (`:747-751`, `:767-771`)
  are likewise warn-only.
- **Measured:** `TestGProbeResubscribeRejectOnlyLogged` (subscribe `cmd/#`,
  TCP reset, broker set to reject 0x87, reconnect): the client is connected,
  the warn line is the only trace; the caller's `Subscribe` succeeded long
  ago and nothing reaches it.
- **Disposition:** confirmed, low; additive fix proposed:
  - `TCPConfig.OnResubscribeError func(filter string, err error)` — called
    once per filter whose replay failed: with the `*ReasonError` for a SUBACK
    failure code (from `awaitResubscribe`, which already runs on its own
    goroutine, not the read loop), with `ErrPacketIDExhausted` or the write
    error from `replaySubscriptions`. Contract as `MessageHandler`'s: return
    quickly; it must not call `Connect`/`Disconnect` (the replay runs under
    `connMu`, so the two synchronous failure paths are invoked after
    `Connect` releases it, or on a goroutine).
  - The registration stays (the next reconnect retries it); a caller that
    wants it gone calls `Unsubscribe` (with sess-102's fix that works while
    disconnected too).
  - Not a teardown/reconnect: a broker that refuses a filter will refuse it
    again, and reconnecting would take the healthy subscriptions down with
    it.
  - Consumers that would wire it: go-hamqtt's `publisher/gomqtt` adapter
    (`gomqtt.go:24-36`), to feed its `CommandRouter`, which today turns the
    same rejection into a `Start` failure at boot
    (`go-hamqtt/publisher/command.go:1431-1436`); openccu-loom
    `internal/north/mqtt/command_subscriber.go:838`; go-homeconnect2mqtt
    `internal/bridge/command.go:98`; go-unifi2mqtt
    `internal/coordinator/command.go:210`; go-zendure2mqtt
    `internal/zendure/cloud/source.go:282-284` (logs its own subscribe
    failures and would log these the same way). MQ-P1-api-109's hooks can
    share the callback style.
  - Break: no. Needs coordinator: yes (new `TCPConfig` field).

### MQ-P0-err-08 (note) — a failing SessionStore.All reads as "no such exchange"

- **Re-read at HEAD:** `pump.go:624-638` (`storeContains`: `All` error →
  false). The same "error means empty" fallback exists twice more:
  `adapter_tcp.go:682-686` (`inflightPermits` → 0, which seeds the quota at
  the full Receive Maximum while stored exchanges are still in flight) and
  `adapter_tcp.go:701-705` (`replaySession` logs and replays nothing).
- **Reach today: none.** The store cannot be supplied
  (`adapter_tcp.go:389`, `session.go:107-109`), and `memStore` never returns
  an error (`session.go:127-179`), so all three branches are dead code. The
  row therefore becomes a design rule for the day a store can be plugged in,
  tied to MQ-P1-api-110.
- **Disposition:** confirmed as a latent defect, note. Remedy, for the hook
  (v1 additive field or `/v2`), as contract lines on `SessionStore`:
  1. An error from `Save`, `Delete`, `All` or `Reset` is fatal for the link:
     the client tears the connection down (no DISCONNECT reason needed beyond
     0x80/0x83 on 5.0) and `Connect` fails with the error wrapped, so the
     reconnect loop retries against a store that may have recovered; it
     never proceeds as if the store were empty.
  2. `Contains(id, kind) (bool, error)` becomes part of the interface (the
     read path depends on it; `All` per inbound ack is not a contract to
     offer).
  3. A conditional delete (`DeleteIf(id, kind, seq)`) if the residual window
     of `publish.go:156-167` is to close.
  In v1 without a hook: no code change; one sentence on `SessionStore` that
  it cannot be supplied in v1 and that the client treats any store error as
  connection-fatal is premature — leave the doc to api-110's decision.
- Break: only with the hook (new interface methods). Needs coordinator: yes.

## Held rows, published with the fix

Held during phase 1 (`held/phase-1-G-held.md`), fixed in `b3c557a` (decision 31).

Unit G (API and caller-side state), HEAD `7d8d646`. One row held under the
brief's rule: a broker can trigger it and it is not fixed. The public report
(`notes/review/2026-11-28/phase-1-G.md`) names it by ID and severity only.

## MQ-P1-bound-105 — a broker that withholds acknowledgements parks every later QoS>0 Publish without bound

- **Severity:** high (brief: "peer can … hang the consumer"). If the verifier
  reads "hang the consumer" as the process rather than its publishing
  goroutine, medium; the mechanism is the same.
- **Where:** `publish.go:95` (`c.quota.acquire(ctx)`, bounded by ctx only);
  `session.go:295-319` (`acquire` selects on `ctx.Done()` and `wake`, nothing
  else); `publish.go:181-190` (on an ack timeout the permit is deliberately
  kept: "the identifier, stored PUBLISH and the held send-quota permit all
  survive"); `publish.go:25-26` and `client.go:143-146`, `:164-166` (the docs
  promise "Each acknowledgement wait is bounded by ctx and the configured
  AckTimeout").
- **Claim:** each QoS>0 PUBLISH whose PUBACK/PUBCOMP does not arrive within
  `AckTimeout` keeps its send-quota permit for as long as the link lives. A
  broker (or an on-path party on `tcp://`) that advertises a small Receive
  Maximum — or simply uses the default it advertises — and withholds that
  many acknowledgements while still answering PINGREQ leaves the quota at
  zero. Every later QoS>0 `Publish` then parks in `quota.acquire` with no
  timeout of its own; only the caller's ctx, a teardown (`quota.fail`) or a
  reconnect (`quota.reset`) releases it. Holding the permit is right
  (§4.9 [MQTT-4.9.0-2]/[MQTT-4.9.0-3]: no PUBLISH at QoS>0 while the send
  quota is zero; [MQTT-4.4.0-1]: no resend on the same connection); the
  defect is that the wait for it is unbounded although the contract says
  every wait is bounded by `AckTimeout`.
- **Reach:** every consumer publishes with its run context, which has no
  deadline (grep of `WithTimeout` in `go-hamqtt/publisher`,
  `go-mtec2mqtt/internal/coordinator`, `go-keba2mqtt/internal/coordinator`,
  `openccu-loom/internal/north/mqtt`: only teardown contexts carry one). The
  `Breaker` in front does not save it: after five timeouts it opens, and
  each half-open probe that times out consumes one more permit; once the
  quota is gone the next probe parks for ever holding the only half-open
  slot (`breaker.go:211-216`), so the breaker answers `ErrCircuitOpen` for
  every later publish and the goroutine that issued the probe (the bridge's
  poll loop) never returns. With Receive Maximum 1 the second QoS>0 publish
  already parks, before the breaker has counted enough failures to open.
- **Measured:** probe `TestGProbeQuotaWaitNotBoundedByAckTimeout`
  (`scratchpad/p1/G-probe/lib/gprobe_test.go`): CONNACK Receive Maximum 2,
  `AckTimeout` 100 ms, two PUBACKs dropped (both publishes return the
  ack-timeout error after 100 ms), the third QoS 1 `Publish` with
  `context.Background()` is still blocked after 2 s with `IsConnected()`
  true. Red at HEAD.
- **Proposed fix (smallest):** bound the quota wait by `AckTimeout` in
  `publishAcked` (a timer in `quota.acquire`'s select, or a derived context
  there), returning the same exported ack-timeout sentinel proposed in
  MQ-P1-err-103 (or a new `ErrFlowControlTimeout` wrapping it). Optional
  second half, a design question for the coordinator: after N consecutive
  ack timeouts on one link (or when the quota has been at zero for
  `AckTimeout` with no acknowledgement arriving), tear the link down so the
  reconnect's `quota.reset` recovers the permits — the client may close the
  network connection at any time; the spec forbids only the resend on the
  same connection.
- **Guard:** the probe above, turned into a regression test that expects
  the third publish to return within `AckTimeout` + slack with the
  ack-timeout sentinel.
- **Break:** no signature change; behaviour change (a publish that parked
  for ever now fails after `AckTimeout`). `CHANGELOG.md` line in behaviour
  terms only, without the trigger, until the fix merges.
- **Needs coordinator:** yes (flow-control accounting is a `CLAUDE.md`
  behaviour contract; public error surface).
- **Interaction:** MQ-P0-peer-03 (S, quota double release) touches the same
  accounting; fix after or with it.
