# Phase 3 pre-merge read — go-mqtt

Published with the phase 3 pull request (kept in `held/` until then). Reader: one Opus agent,
2026-11-29, read-only on the worktree except this file. Diff `f109b2d..c5de75a` (branch
`review/p3`, not pushed): coordinator commits `8d95190` (peer-104), `25e2b9d` (sess-15),
`b588838` (doc-69), `6ea9fff` (doc-50/51), `43ced5a` (doc-54/57/58/60/61/62/67/71),
`484da53` (sup-50, doc-57 test) and the implementer branch `review/p3-impl` merged in
`c5de75a` (43 commits); 67 files, +3567/−522. Checked against `held/phase-3-verify.md` §2 and
§7 (fix-wave grouping), `phase-3-{A,C,D}.md`, `decisions.md` rows 40–43; spec claims against
the pinned texts (`…/scratchpad/spec/mqtt-v5.0-os.txt`, `mqtt-v3.1.1-os.txt`, "v5 l.N").

Probes: `/tmp/claude-1000/-home-markus-Dokumente-GitHub/be776e20-824b-4c7e-96d5-115783da77b6/scratchpad/p3/PM-probe/`
(a `git archive c5de75a` copy) with `zz_probe_pm_test.go` and `protocol/zz_probe_pm_test.go`;
mutation driver `…/p3/PM-mut.py` (one mutation at a time, file restored after each run). All
runs `GOMAXPROCS=1 go test -p 1 -count=1 -run '<names>' ./<pkg>`; the e2e package once with
the five broker variables on `127.0.0.1:9`. Gates not run (the coordinator runs them).

## Summary

| ID | Severity | One line |
| --- | --- | --- |
| MQ-P3-test-170 | low | `TestRefusedPublishWithUnknownAliasDisconnects0x82` never reaches `refusePublish`: its frame is not a content error, so the 0x82 path for a refused PUBLISH has no guard (measured) |
| MQ-P3-sess-171 | note | `mqtt.tcp.pubcomp_error` is a warn also for a PUBCOMP 0x92 that answers a replayed PUBREL, the case §3.7.2.1 calls "not an error during recovery" |
| MQ-P3-peer-172 | note | Alias 0 is recognised in `handlePublish` by "wraps both sentinels"; an implicit marker that any future decode error wrapping both would inherit (0x94), and the package error contract does not state it |
| MQ-P3-cite-173 | note | The doc-69 code comment and its test cite `[MQTT-3.1.2-2]` without a version; the 0x01 return code is the 3.1.1 statement, 5.0's ID is a different rule |
| MQ-P3-doc-174 | note | README Security says the `BrokerURL` userinfo is redacted; only its password is (`url.URL.Redacted` keeps the username) |
| MQ-P3-doc-175 | note | `MessageHandler` godoc: "logs `mqtt.handler_panic` (with the stack for the first ten …)" omits that later panics are logged once per thousand |
| MQ-P3-sup-176 | note | Pre-commit partial-staging check (sup-51) looks at the worktree file, not the staged blob: a staged-unformatted, worktree-formatted file passes stage 1 |
| MQ-P3-doc-177 | note | `Makefile:168` help and `CLAUDE.md:268` still say `e2e-certs` is "idempotent unless expired/expiring soon"; it now also regenerates a set that does not belong together |

Counts: high 0, medium 0, low 1, note 7. Nothing held. Nothing blocks the PR; test-170 is a
three-line test fix worth taking before the push (the test's own comment claims the path it
misses).

## Findings

### MQ-P3-test-170 — the refused-PUBLISH alias test exercises the accepted path (low)

- **Where:** `review_round8c_test.go:54-69` (`TestRefusedPublishWithUnknownAliasDisconnects0x82`,
  comment `:59-60` "Payload Format Indicator 1 with an ill-formed UTF-8 payload: a content
  error"); the path it means is `pump.go` `refusePublish` (`if _, rc := c.resolveTopicAlias(l,
  pub); rc != 0 { c.protocolError(l, rc)`).
- **Claim:** the client does not check a payload against the Payload Format Indicator (that is
  the documented contract: `client.go` `PayloadFormatUTF8`, README Security "the publisher's
  claim, not a check"), so PFI 1 + payload `0xFF` decodes without error. The PUBLISH goes
  through `handlePublish`'s own `resolveTopicAlias` call, which `TestInboundUnknownTopicAliasDisconnects0x82`
  already guards. The `refusePublish` half of the peer-104 change has no guard.
- **Measured:** `TestProbePMRefusedAliasFrameIsContentError` (`PM-probe/protocol/zz_probe_pm_test.go`):
  `DecodePublish` on the test's exact body returns `err=<nil>` (red). Mutation M2b
  (`refusePublish` sends a fixed 0x94): the test stays **green**. A corrected probe,
  `TestProbePMRefusedContentUnknownAlias0x82` (`PM-probe/zz_probe_pm_test.go`; alias 3 + a
  User Property with ill-formed UTF-8, `r7UserProp("k", "\xC3\x28")`): green at HEAD, red under M2b
  ("DISCONNECT reason = 0x94, want 0x82 via refusePublish").
- **Fix:** in the test, replace the property bytes with `append([]byte{0x23, 0x00, 0x03},
  r7UserProp("k", "\xC3\x28")...)` and a plain payload; reword the comment ("an ill-formed
  User Property: a content error"). Guard: the probe above. Break no; coordinator no.

### MQ-P3-sess-171 — pubcomp_error warns on the recovery case (note)

- **Where:** `pump.go:509-522` (the `protocol.Pubcomp` case), `completeOutbound` `pump.go:538-547`.
- **Claim:** the warn is written for every error PUBCOMP before `completeOutbound` learns
  whether a waiter existed. After a resumed reconnect the client resends its stored PUBRELs; a
  broker that had completed one answers PUBCOMP 0x92, which §3.7.2.1 (v5 l.4546-4566) calls
  "not an error during recovery". Before the wave that case logged `mqtt.tcp.ack_replayed`
  at debug only; now it also logs a warn (rate-limited, so bounded). Behaviour (success,
  entry deleted) is right in both cases. Inferred (read).
- **Fix (optional):** log the warn only when `settleOutbound` signalled a waiter (pass the
  code into `completeOutbound`, or let it return `signalled`), debug otherwise. Or leave it and
  say in the CHANGELOG line that the warn also appears after a resumed session. Break no.

### MQ-P3-peer-172 — alias 0 marked by a sentinel pair (note)

- **Where:** `pump.go:260` (`errors.Is(err, ErrProtocolViolation) && errors.Is(err,
  ErrMalformedPacket)` → 0x94); `protocol/properties.go:536-543` (the only site that wraps
  both); package contract `protocol/errors.go:10-15` ("A decode failure caused by the bytes
  wraps ErrMalformedPacket …") does not mention the pair, `DecodePublish`'s doc does.
- **Checked and sound today:** `decodeProperties` rejects an identifier illegal for the target
  before `decodeOne` (`properties.go:476-480`), so 0x23 reaches `readPropUint16` only for
  PUBLISH; CONNACK/SUBACK/UNSUBACK/AUTH/DISCONNECT decodes can never produce the pair. No other
  decode path wraps both (grep). `countableFailure` (`breaker.go:462-463`) treats both
  sentinels alike; the fuzz oracles (`protocol/fuzz_test.go:200-210`, `:535`) need only
  `ErrMalformedPacket`, which the pair keeps. No consumer imports a protocol decoder (grep of
  the eight archives).
- **Risk:** a future decode error that wraps both (e.g. an encode-side validator reused on
  decode) silently becomes a 0x94 teardown. **Fix (phase 4 API pass, additive):** a dedicated
  sentinel or typed error for the alias case (wrapping both for compatibility), matched by
  name in `handlePublish`; until then one line in `protocol/errors.go` naming the pair as the
  Topic Alias 0 marker.

### MQ-P3-cite-173 — unlabelled two-dialect ID in the doc-69 fix (note)

- **Where:** `adapter_tcp.go:675`, `review_round8c_test.go:113`: "3.1.1 CONNACK return code
  0x01, unacceptable protocol level ([MQTT-3.1.2-2])".
- **Claim:** 3.1.1 [MQTT-3.1.2-2] (v3 l.1418-1422) is that rule; 5.0 [MQTT-3.1.2-2]
  (v5 l.2180-2189) is "MAY send a CONNACK with 0x84 … then MUST close". The wave's own
  convention (`0ef7ecc`, cite rows) labels such IDs.
- **Fix:** "3.1.1 [MQTT-3.1.2-2]"; optionally cite [MQTT-2.2.2-1] (v5 l.1617-1621, the
  mandatory Property Length) for "a 5.0 CONNACK is never 2 bytes long", which is correct.

### MQ-P3-doc-174 — "the BrokerURL userinfo … redacted" (note)

- **Where:** `README.md:334-337`; also the older godoc `adapter_tcp.go:166` ("the userinfo
  of BrokerURL is masked").
- **Claim:** `redactBrokerURL` (`adapter_tcp.go:202-211`) returns `u.Redacted()`, which
  replaces only the password (`tcp://user:xxxxx@host`); the username stays. Only a URL that
  does not parse is masked whole. Inferred from the standard library's documented behaviour.
- **Fix:** "the password in the `BrokerURL` userinfo"; same words in the godoc.

### MQ-P3-doc-175 — handler-panic log rate missing from the godoc (note)

- **Where:** `client.go:148-150`; code `pump.go:909-917` (stack for the first `peerNoiseBurst`
  = 10, then one line per `peerNoiseEvery` = 1000); `CHANGELOG.md:232-236` states it right.
- **Fix:** "(with the stack for the first ten panics of a client, then one line per thousand
  with a count)". Guard exists (`TestHandlerPanicLogRate`).

### MQ-P3-sup-176 — partial-staging check reads the worktree (note)

- **Where:** `.githooks/pre-commit:113-137`.
- **Claim:** for a file with unstaged changes the hook runs `gofumpt -l` / `goimports -l` on
  the worktree file. A file whose staged hunks are unformatted but whose worktree copy was
  formatted afterwards passes, and the commit carries unformatted code (before the change the
  hook re-staged the formatted whole file). The reverse case (staged formatted, worktree not)
  now fails, a safe false positive. CI's lint job still checks formatting, so no CI gate is
  weakened; the local guard has a gap. Inferred (read; no repository probe of the hook).
- **Fix:** for a partial file check the index blob: `git show ":$f" | "$GOFUMPT_BIN" -l`
  (gofumpt reads stdin) and likewise `goimports`; fail when either prints.

### MQ-P3-doc-177 — e2e-certs help text (note)

- **Where:** `Makefile:168`, `CLAUDE.md:268`; behaviour `e2e/gencert/main.go` package doc
  and `setFresh`.
- **Fix:** "(idempotent while the set is consistent and not expiring)".

## Bite proofs (measured)

Each mutation applied alone in `PM-probe`, the named tests run, the file restored.

| Row | Mutation | Test(s) | Result |
| --- | --- | --- | --- |
| peer-104 (alias 0) | `handlePublish` alias-0 branch disabled | `TestTopicAliasZeroDisconnects0x94` | red: 0x81 |
| peer-104 (protocol) | `readPropUint16` 0x23 dual wrap disabled | `TestTopicAliasZeroWrapsProtocolViolation`; `TestTopicAliasZeroDisconnects0x94` | both red |
| peer-104 (unknown) | `resolveTopicAlias` unknown alias → 0x94 | `TestInboundUnknownTopicAliasDisconnects0x82`, `TestRefusedPublishWithUnknownAliasDisconnects0x82` | both red |
| peer-104 (refused) | `refusePublish` → fixed 0x94 | `TestRefusedPublishWithUnknownAliasDisconnects0x82` | **green** → MQ-P3-test-170 |
| sess-15 | PUBCOMP error coercion disabled | `TestPubcompErrorAfterSuccessfulPubrecIsDelivered` | red: `*ReasonError` 0x92 |
| doc-69 | 2-byte CONNACK shortcut disabled | `TestV5ConnectAgainstV311OnlyBrokerNamesTheVersion` | red: `malformed packet: truncated byte` |
| test-01 (mock) | mock sends PUBREL after PUBREC ≥ 0x80 again | `TestMockBrokerSendsNoPubrelAfterFailedPubrec` | red |
| test-01 (guard) | `refuseMessage` saves a `StoredInboundID` before PUBREC 0x80 | `TestPublishContentRefusedAtQoS2EndsTheExchange` | red: "left a dedup record" |
| test-03 | `handlePubrec` sends PUBREL after a failed PUBREC | `TestPublishRejectedPubrecYieldsReasonError` | red |
| test-04 | `if false && c.inboundQuotaExceeded(l)` | `TestInboundQoS2BeyondReceiveMaximum` | red with its own message (`want [PUBREC 1 PUBREC 2 DISCONNECT 0x93]`), no nil-map panic |
| test-02 | e2e with `MQTT_E2E_REQUIRE=1`, brokers on `127.0.0.1:9` | `./e2e` | FAIL (34 failing subtests/parents); with `=0`: `ok` (skips) |

Repeatability on one CPU: `TestBreakerConcurrentPublishNoRace`, `TestHandlerPanicLogRate`,
`TestMockBrokerSendsNoPubrelAfterFailedPubrec`, `TestPubcompErrorAfterSuccessfulPubrecIsDelivered`,
`TestLifecycleFlappingBrokerIsDamped`, `TestLifecycleDrainsStaleConnectionLostToken`,
`TestLifecyclePingWatchdogToleratesSingleDroppedPing`: `-count=30`, all green.

## Read and found sound

- **peer-104** follows §3.3.4 (v5 l.4001-4022) and decision 40: 0x94 for alias 0 (hard decode
  error, `pub == nil`) and above the maximum, 0x82 for no mapping, on both the accepted and the
  refused path. A content error recorded before an alias 0 does not win: the hard error
  returns `nil` packet, so the content branch (`pub != nil`) is skipped. Duplicate 0x23 stays
  0x81 (duplicate check precedes `decodeOne`). 3.1.1 has no path (no property block).
- **sess-15**: only an error PUBCOMP is coerced. A PUBCOMP answers a PUBREL, which the client
  sends only after a success PUBREC (`handlePubrec` `pump.go:615-621`) or replays from a
  `StoredPubrel` saved there, so ownership had passed ([MQTT-4.3.3-8], v5 l.6418-6420) on every
  path. 3.1.1 PUBCOMP carries no code (`ReasonCode` is Success), so 3.1.1 is untouched. A
  replayed PUBREL has no waiter and completes as before. The `ReasonError` and `Publish` docs
  now match the code (`errors.go:74-86`, `publish.go:25-33`).
- **doc-69**: 5.0 requires the Property Length even when zero ([MQTT-2.2.2-1], v5 l.1617-1621;
  §3.2.2.3.1 l.3202-3205), and 0x01 is no 5.0 CONNACK code, so a 2-byte `00 01` body is
  unambiguous. The shortcut closes the socket like the other refusals; `Lifecycle`/
  `ConnectWithRetry` keep retrying it (not in `permanentStartError`), as they did the malformed
  error before. MIGRATION.md's new paragraph matches.
- **newLink / removed nil branches**: the only `&link{` left is in `newLink`
  (`adapter_tcp.go:388-397`); Connect sets the three CONNACK-derived fields after it, before
  the link is published, under `connMu`, as before. Every test link (`r8iLink`,
  `review_round3_test.go:346`) has a socket (`net.Pipe`), so `writeFrameCtx` deadlines and the
  ctx poison work on it; `inboundQoS2` is always made. No production path can reach
  `writeFrameCtx` with a nil `conn`.
- **Mock changes**: fixed-header flag check, refused CONNACK closes with Session Present 0
  ([MQTT-3.2.2-6]/[MQTT-3.2.2-7] v5, [MQTT-3.2.2-4]/[MQTT-3.2.2-5] v3.1.1 — IDs checked),
  `PubcompReason` one-shot and 3.1.1-ignored, `ClosedCount` incremented after the conn close in
  the serve defer, `complainHook` an atomic pointer. The two-round-trip ordering argument in
  `TestMockBrokerSendsNoPubrelAfterFailedPubrec` and the test-03 assertion holds: the serve
  goroutine writes the PUBREL before it reads the next client frame, so the second injected
  PUBLISH follows it on the wire.
- **Docs against code**: README Security bullets (log keys at `adapter_tcp.go:1885`, `:1919`,
  `pump.go:181`; 1 MiB default `adapter_tcp.go:28`; `MaxRepeatedProperties` 1024; 3.1.1
  oversized PUBLISH acknowledged incl. QoS 2 dedup `pump.go:181-192`; no use of `u.User` for
  login), the verifier's two corrections in CHANGELOG `### Security` and README; the eight
  Security bullets map to fixed register rows; `SECURITY.md` (private vulnerability reporting
  is enabled: `gh api repos/SukramJ/go-mqtt/private-vulnerability-reporting` → `enabled:true`;
  latest release only; no response-time promise, decision 41). `Publish` error-outcome
  paragraph (write failures surface as `ErrConnectionLost`, `adapter_tcp.go:1299-1308`;
  `ErrPacketTooLarge` is pre-wire). Breaker paragraph, `OnStateChange` panic note (drain loop
  `breaker.go:411-433`), `Start`/`ConnectWithRetry` (`permanentStartError` `lifecycle.go:490-493`),
  `FlapWindow`, `SessionStore` note, `cleanStart` (`!c.established`), replay under Connect's
  ctx (`adapter_tcp.go:745-750`), `AckTimeout` stall rule (`publish.go:111-124`, decision 38),
  `MaximumPacketSize`, `WithSubscriptionID` refusal, subscription replay carries the
  identifier (`adapter_tcp.go:1103-1105`), MIGRATION module path, CLAUDE.md fuzz-target list,
  CI job list (six jobs), dependabot and release-on-tag descriptions, `make` table.
  `release-on-tag.yml`'s awk stops only at `## [`, so `### Security` lands in the release body.
- **Citations added by the wave** (every `[MQTT-…]` on an added line, both texts): the
  version labels hold for 1.5.3/1.5.4, 2.1.3/2.2.2, 2.2.1/2.3.1, 3.2.0-2, 3.2.2-1/-2/-4/-5/-6/-7,
  3.2.2-15, 3.2.2-21, 3.3.1-2, 3.3.1-13, 3.3.2-2, 4.3.3-4 (v5 l.6398-6402), 4.3.3-8, 4.4.0-1,
  4.6.0-1, 4.8.0-1, 4.12.0-6; [MQTT-3.3.4-2] for "one copy is required" is the MUST that
  further copies are a MAY beside (v5 l.3966-3970, cite-106 as verified). Only exception
  MQ-P3-cite-173.
- **Workflows/Makefile**: `timeout-minutes: 5` on the write-token auto-merge job (no other
  key touched, no duplicate key); `-timeout=120s` in `make test` equals CI; `FUZZ_MINIMIZE`
  passed as `-fuzzminimizetime` to every `fuzz-run` (smoke and full); `MQTT_E2E_REQUIRE=1`
  only in `test-e2e`, every broker-gated test goes through `brokerURL`/`certsDir`, CI's e2e job
  calls `make test-e2e` after `make e2e-up`, so a dead broker now fails it. No gate removed.
- **Windows/macOS**: new negatives use barriers (markers, `ClosedCount`, synctest) instead of
  windows; `TestLifecycleFlappingBrokerIsDamped`'s exact count (3) is exact inside synctest
  (jitter off); the new raw-listener test reads the CONNECT before answering and waits for the
  client's close, so no RST race; `TestHandlerPanicLogRate` parses slog text lines (no CRLF
  in the logger output); gencert's temp-file + rename works on Windows (`os.Rename` replaces),
  and its 0600 assertion is skipped there; `TestConnectTLSHandshakeFailsUntrustedCert` asserts
  `*tls.CertificateVerificationError`, which every platform verifier is wrapped in.
- **e2e/gencert**: `setFresh` (key pair + chain to ca.pem for localhost); write order key →
  leaf → CA, so every interrupted state is rejected on the next run.

## Held

None. No finding is exploitable by a broker, a publisher or an outside contributor: test-170
is a guard gap over a correct path, the rest are wording and a local hook.
