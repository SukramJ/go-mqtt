# Phase 0 verification — go-mqtt

Held while the fixes were open; published with the phase 0 pull request
(one row stays held: held: MQ-P0-peer-21). Verifier: one Opus agent, 2026-11-29, read-only on the
worktree. Pins: HEAD `9cd7c43` + working tree (`fuzz_client_test.go`,
`Makefile`); go1.27.4; spec copies under `…/scratchpad/spec/`.
Probes: a copy of the tree at `…/scratchpad/verify/tree/` with one added
file `zz_verify_probe_test.go`, run `GOMAXPROCS=1 taskset -c 0 go test -p 1
-run TestVerify`. Results quoted as **P1–P6** below.

| Probe | Result |
| --- | --- |
| P1 v5, `MaximumPacketSize` 512, inject a 1 000-byte QoS 1 PUBLISH | connection lost; broker received **0** DISCONNECT, 0 acks |
| P2 v3.1.1, same | connection lost; 0 DISCONNECT, 0 acks |
| P3 control: inject AUTH on v5 (`protocolError` path) | broker received **1** DISCONNECT |
| P4 test-01 fix shape: rounds in a `synctest` bubble (toggle, 8 workers × 25, `wg.Wait`, `Sleep(RecoveryTimeout)`) | 30/30 runs exactly 30 transitions, chain intact; `-race -count=3` ok |
| P5 subscribe `bridge/+/set` with `WithSubscriptionID(7)`, inject topic `x/y` stamped 7 | handler received `"x/y"` |
| P6 `BrokerURL` `tcp://user:s3cret@broker:port` | `mqtt/tcp: bad broker url: parse "tcp://user:s3cret@broker:port": invalid port ":port" after host` |
| P7 baseline loop semantics: `for … ; do false/true; done` | exit 0 (the failing first target is masked) |

## Verdicts

Columns: reported severity; verdict; reason (`file:line` at the pin); fix
OK?; API break (→ `/v2` ledger, decision 21)?; coordinator-only (public
API, wire encoding, `tls_config.go`, credentials, `CLAUDE.md` "Sub-Agent
Delegation")?

### Mediums (all re-read)

| ID | Sev | Verdict | Reason | Fix OK? | API break? | Coord.? |
| --- | --- | --- | --- | --- | --- | --- |
| MQ-P0-test-01 | medium | **confirmed** | `review_round4_test.go:1359-1376`: workers unsynchronised with the toggle loop; `breaker.go:201` needs the monotonic clock to move. Windows: `time.now` reads `_INTERRUPT_TIME` (`$GOROOT/src/runtime/time_windows_amd64.s:11-15`; the report cites `sys_windows_amd64.s:200-201`, which is `nanotime1` — same source, cite nit). Required check (`test (windows-latest)`) | yes — P4 shows the rounds-in-`synctest` shape deterministic (30 transitions, chain kept). Use virtual `Sleep(RecoveryTimeout)` after `wg.Wait` per round | no | no (test file) |
| MQ-P0-test-02 | medium | **confirmed** | `publish.go:123` `Save` before `:129` `registerWaiter`; `pump.go:289-300` completes without a waiter; drain loop `adapter_integration_test.go:375-392` acks from `c.store.All()` | yes; giving `mockPublished` the packet id (`test_mock_broker.go:1088`) and acking from `b.Published()` removes the window from the test's side | no | no (`test_mock_broker.go` is unexported test support) |
| MQ-P0-test-05 | medium | **confirmed** | baseline `Makefile:99-111` (git `HEAD`): `for` loop status = last target (P7); `./protocol` only; empty list passes | yes, working-tree `fuzz-run` is right: `set -e` catches a failing `go test` and a failing `-list` substitution; a failing `go list` in the `for` word list is not caught by `set -e` but yields `n=0` → exit 1. Still open: `ci.yml:93` step name, `CLAUDE.md` fuzz lines | no | no |
| MQ-P0-test-06 | medium | **regraded → low** | `pump.go:145-153` and `:178-180` are uncovered by root tests (only `test_mock_broker_test.go:303` injects QoS 1, against a raw client). But inbound QoS 1 through `TCPClient` is exercised end to end by the required `e2e` job (`e2e/pubsub_test.go:21`, `:112`, `:157`, `e2e/session_test.go:44`); the hostile-bytes half is closed by the new fuzz targets. Left: a named unit regression for PUBACK-after-dispatch and unknown alias → 0x94 | yes | no | no |
| MQ-P0-bound-20 | medium | **confirmed** (fix to split by dialect) | `pump.go:31-42`: `ReadFrame` error → `teardownLink`, no DISCONNECT, on both dialects (P1, P2; control P3 sends one). `inboundMax` is the same cap for 3.1.1 (`adapter_tcp.go:316-318`, `:485`). Retained/resumed redelivery loop: I | see "bound-20 fix check" | no (additive `protocol` type needed) | **yes** (`protocol/wire.go` + read path) |

### bound-20 fix check (specification)

- **MQTT 5.0 — skip-and-ack is not the conforming reaction.** §3.1.2.11.4
  (Maximum Packet Size), `mqtt-v5.0-os.txt:2472-2476`: "The Server MUST NOT
  send packets exceeding Maximum Packet Size to the Client [MQTT-3.1.2-24].
  If a Client receives a packet whose size exceeds this limit, this is a
  Protocol Error, the Client uses DISCONNECT with Reason Code 0x95 (Packet
  too large), as described in section 4.13." §4.13.1 (`:7195-7203`): on a
  Protocol Error the Client SHOULD close and SHOULD send DISCONNECT with the
  reason code. A conforming server discards an oversized message "as if it
  had completed sending" ([MQTT-3.1.2-25], `:2477-2479`), so the retained
  loop cannot arise against a conforming v5 broker. **Today on v5** the
  client closes silently (P1: 0 DISCONNECT) and logs `mqtt.tcp.read`; that
  is MQ-P0-peer-20. Fix for v5: keep the teardown, add DISCONNECT 0x95 via
  `protocolError` (`pump.go:412-418`) when `errors.Is(err,
  protocol.ErrFrameTooLarge)`; 0x81 for a malformed length.
- **MQTT 3.1.1 — allowed, with one interpretive caveat.** 3.1.1 has no packet
  size negotiation; packets up to 268 435 455 bytes are legal
  (`mqtt-v3.1.1-os.txt:1063`), so an oversized PUBLISH is not a protocol
  violation and [MQTT-4.8.0-1] (`:3985-3988`) does not oblige a close. The
  acks require only that the receiver has "accepted ownership"
  ([MQTT-4.3.2-2], `:3659-3667`; [MQTT-4.3.3-2], `:3720-3735`); what the
  receiver does with an owned message is its own business. Caveat:
  [MQTT-4.8.0-2] (`:3989-3994`) says a client that hits a *Transient Error*
  ("for example an internal buffer full condition") MUST close. A configured,
  permanent size policy is not transient, so skip-and-ack is defensible,
  but the reading must be written down where the code does it (comment +
  `CHANGELOG.md`), and it is the owner's call (question 1).
- **Shape of the fix.** `ReadFrame` (`protocol/wire.go:169-172`) returns
  `ErrFrameTooLarge` after consuming the fixed header and varint, with the
  length only in the message text. Skipping needs the length and the header
  byte as data: an additive exported error type (e.g.
  `*FrameTooLargeError{Header byte; Length uint32}` that `Is`
  `ErrFrameTooLarge`) or a `DiscardFrame` helper — public API of `protocol`,
  additive, coordinator-only. Only PUBLISH is skipped (any other packet type
  oversized → teardown as today). QoS 1: read topic + id (≤ 65 539 bytes,
  within any sane cap), `io.CopyN(io.Discard, …)`, PUBACK. QoS 2: go through
  the existing dedup (`handleInboundQoS2` minus dispatch) so a DUP gets
  PUBREC only and PUBREL → PUBCOMP works. One warn per frame, no topic.
- Behaviour change for v3.1.1 consumers (openccu-loom opt-in,
  go-zendure2mqtt cloud link): a dropped message instead of a reconnect.
  `CHANGELOG.md` line; no ledger row.

### Lows and notes — sample and merges

| ID | Sev | Verdict | Reason | Fix OK? | API break? | Coord.? |
| --- | --- | --- | --- | --- | --- | --- |
| MQ-P0-peer-03 | low | confirmed (reach corrected) | window `publish.go:123-130`; double release on write failure `:166-170` after `completeOutbound` already released (`pump.go:296-297`): `quota.releaseAt` is `avail++` with no ceiling (`session.go:332-339`), `ids.ReleaseAt` frees a possibly re-acquired id. "Predicts the rotating identifier" understates it: ids are sequential (`session.go:207-209`, `a.next++`) | yes (register before `Save`); phase 1 S checks lock order | no | yes (flow-control accounting is a `CLAUDE.md` behaviour contract) |
| MQ-P0-test-04 | low | confirmed (row 1 sampled) | `adapter_integration_test.go:209-232`: polls the store, then resets; a reset before `registerWaiter` lets the write fail and `publish.go:166-170` delete the entry → `:231` red | yes | no | no |
| MQ-P0-err-07 | low | confirmed | `adapter_tcp.go:722-726` warn only | yes, as phase 1 G | additive if a callback/option | yes |
| MQ-P0-err-08 | note | not sampled | — | — | — | yes (`SessionStore` doc = public API) |
| MQ-P0-err-09 | low | confirmed | `adapter_tcp.go:436` no `%w`; `lifecycle.go:165`, `:219` inline `errors.New` | yes; new sentinels are additive | no | yes (`errors.go`) |
| MQ-P0-err-10 | note | confirmed | `adapter_tcp.go:1112-1131` comment states unreachability | yes (direct unit test preferred over removal: defence in depth) | no | no (test) |
| MQ-P0-sup-11 | low | confirmed; **survivor** of sup-21 | `release-on-tag.yml:3-6` `'**'`, `:8-9` workflow-wide `contents: write`; ruleset 28322319 `refs/tags/v*` only (`gh api` GET 2026-11-29) | yes | no | coordinator reads (write token) |
| MQ-P0-sup-12 | low | confirmed; absorbs the action half of sup-22 | `release-on-tag.yml:71-80` | yes | no | no (allow-list change is an owner `gh api` call) |
| MQ-P0-sup-13 | low | confirmed; **survivor** of sup-23 | `ci.yml:21-23`, `codeql.yml:20-22`; no `timeout-minutes` | yes | no | no |
| MQ-P0-sup-14 | low | confirmed | `ci.yml:26`, `codeql.yml:25` | yes | no | no |
| MQ-P0-sup-15 | low | not sampled; absorbs the CODEOWNERS half of sup-24 | — | — | no | no |
| MQ-P0-sup-16 | note | confirmed; **survivor** of sup-25 | `codeql.yml:16-18`, `:36` | yes | no | no |
| MQ-P0-sup-17 | low | confirmed | no `cover-check`/`vuln` job in `ci.yml` (jobs `lint`, `test`, `fuzz-smoke`, `e2e`) | yes; new required checks are an owner `gh api` call | no | no |
| MQ-P0-leak-18 | low | confirmed (P6); **survivor** of leak-20 | `adapter_tcp.go:380-383`; logged `lifecycle.go:327`, `:448` | redaction yes. Keep a typed cause: wrap `(*url.Error).Err` with a sentinel (`ErrBadBrokerURL`) so `errors.As(*url.Error)` callers are the only ones affected (none in the eight consumers, `grep`). Rejecting userinfo = api-20 → ledger | redaction no; reject-userinfo **yes** | **yes** (credentials) |
| MQ-P0-bound-19 | low | **regraded → note**; **survivor** of bound-25, bound-26 | alias bytes bounded by a caller-chosen `TopicAliasMaximum` (0 by default, `adapter_tcp.go:81-84`); dedup ≤ 65 535 small entries (`pump.go:209`). Spec answer for its open question: the 0x93 reaction is unnumbered prose after [MQTT-3.3.4-9], `mqtt-v5.0-os.txt:4060-4064` ("the Client uses DISCONNECT with Reason Code 0x93"); [MQTT-3.3.4-9] itself binds the server. Only QoS 2 awaiting PUBREL can exceed it with inline dispatch | yes (count `StoredInboundID`, 0x93 above advertised max on v5; doc the alias bound) | no | yes (read path) |
| MQ-P0-bound-21 | low | confirmed | `protocol/properties.go:560-568`, `:665-674` unbounded `append` | partly: **not** 0x81 — a packet with many User Properties is well formed, 0x81 would be a false Malformed Packet (§4.13.1). Drop excess and count, or cap Subscription Identifiers at `len(c.subs)` in `pump.go` | no (if internal limit); a `TCPConfig` field is additive | **yes** (wire decode) |
| MQ-P0-bound-22 | low | confirmed | `protocol/topic.go:93` two `strings.Split` per call; `pump.go:501-509` per unstamped sub | yes (zero-alloc walk) | no | yes (`protocol` public func) |
| MQ-P0-data-22 | low | confirmed (P5) | `pump.go:487-492` no `MatchTopic` in the identifier branch | yes; behaviour change → `CHANGELOG.md`; read README "Subscription identifiers" first | no | yes (dispatch contract) |
| MQ-P0-data-23 | low | confirmed | `pump.go:530-532` `h(msg)`, no `recover` in any non-test file. Nit: go-homeconnect2mqtt has **three** `recover()` sites (`internal/homeconnect/session.go:241`, `internal/bridge/device.go:194`, `:531`), openccu-loom ten outside `north/mqtt`; none around a go-mqtt handler, so the conclusion holds | yes (owner question 2) | no (behaviour) | yes (`MessageHandler` contract) |
| MQ-P0-leak-20 | low | **duplicate of MQ-P0-leak-18** | same site, same probe | — | — | — |
| MQ-P0-sup-20 | low | confirmed | `gh api` GET: open alert #2 `go/clear-text-logging` at `pump.go:399` | yes; prefer the CodeQL `query-filters` config over reshaping the log line | no | no (dismissal is an owner `gh api` call) |
| MQ-P0-sup-21 | low | **duplicate of MQ-P0-sup-11** | same lines, same ruleset read | — | — | — |
| MQ-P0-peer-20 | note | confirmed (P1 vs P3) | `pump.go:31-42` silent close on v5. **Cite wrong** — see MQ-P0-cite-50 | yes (part of the bound-20 fix) | no | yes |
| MQ-P0-bound-25 | note | **duplicate of MQ-P0-bound-19** | same dedup claim; cite issue in cite-50 | — | — | — |
| MQ-P0-bound-26 | note | **duplicate of MQ-P0-bound-19** | same alias claim | — | — | — |
| MQ-P0-sup-22 | note | confirmed; survives for `persist-credentials` only (action half → sup-12) | `release-on-tag.yml:23-27` no `persist-credentials: false` | yes | no | coordinator reads (token) |
| MQ-P0-sup-23 | note | **duplicate of MQ-P0-sup-13** | — | — | — | — |
| MQ-P0-sup-24 | note | survives for the `github.repository` guard only (CODEOWNERS half → sup-15); not re-read | — | yes | no | no |
| MQ-P0-sup-25 | note | **duplicate of MQ-P0-sup-16** | — | — | — | — |
| MQ-P0-api-20 | note | not re-run (TM measured); **ledger** | reject userinfo breaks a caller passing `user:pass@` today | yes, owner question 4 | **yes → `/v2` ledger** | yes |
| evidence err-08, sup-15; threat model bound-23, data-20, tls-20, test-20, conc-20, data-21, leak-21, tls-21, doc-20 | — | not sampled | — | data-20 changes `Error()` text and leak-21 adds `String`/`LogValue` (changes `%v` output): behaviour, `CHANGELOG.md`, no ledger | no | data-20, leak-21, tls-20, tls-21: **yes** (`errors.go`, `TCPConfig`, credentials, TLS) |
| held: MQ-P0-peer-21 | — | — | — | — | — | — |

Counts (45 rows: 19 evidence + 26 threat model): confirmed 24, regraded 2
(test-06 → low, bound-19 → note), duplicate 6 (leak-20, sup-21, bound-25,
bound-26, sup-23, sup-25), refuted 0, not sampled 13. Sample: evidence lows
and notes 13/15 read, threat-model lows and notes 13/25.

## Held material in the public report

`notes/review/2026-11-28/phase-0-evidence.md` names no held mechanism except
two hints: `:122` "4. **URL parse error.** See held MQ-P0-leak-18." and
`:433` "the URL probe". Replace with "4. See held MQ-P0-leak-18." and "a
probe". Nothing else from leak-18 or bound-19 appears (the alias rows at
`:54-56`, `:87` describe coverage, not the bound).

Hold mismatch: the evidence holds leak-18, the threat model marks the same
defect (leak-20) **not** held and describes it in Surface 4
(`held/threat-model.md:248-256`), a part it says "may be committed".
Whichever status the owner picks (question 5) must apply to the surviving
leak-18 and to that Surface 4 bullet, the api-20 row and candidate
question 4.

## New findings

| ID | Sev | Where | Claim | M/I |
| --- | --- | --- | --- | --- |
| MQ-P0-cite-50 | note | `held/threat-model.md:128-131`, `:149`, `:370` | peer-20 cites [MQTT-3.1.2-24] and [MQTT-4.13.1-1] for the client's duty, bound-25 cites [MQTT-3.3.4-9] for the 0x93 reaction; all three numbered statements bind the **Server**. The client's text is unnumbered: `mqtt-v5.0-os.txt:2474-2476` (0x95), `:4062-4064` (0x93), `:7195-7203` (client SHOULD close, SHOULD send DISCONNECT). Any comment or `CHANGELOG.md` line of the fix must cite §3.1.2.11.4 / §3.3.4 / §4.13.1 prose, not those IDs. Also test-01's runtime cite (see its row) | M (read) |
| MQ-P0-test-50 | low | `fuzz_client_test.go:248-288`, `:290-347`, `:350-358`; `Makefile` `fuzz-run` | `FuzzClientBrokerStream` and `FuzzClientConnack` open real TCP connections per exec and fail on wall-clock bounds (`mustConnect` 3 s, `adapter_integration_test.go:41`; `waitLinkDone` 5 s). In the required `fuzz-smoke` check they run with one worker per runner core; a scheduling stall becomes a "crasher" that fails the gate and writes `testdata/fuzz/…`. `make fuzz` (5 min) churns ~700 loopback connections/s (TIME_WAIT; Linux reuses on loopback, macOS not measured). Same flake class as test-01/test-04 | I |

## Recommended fix waves

Disjoint files; at most one Opus implementer at a time (`CLAUDE.md`).

**Coordinator (sequential, one branch `review/p0`):**

1. Read path and codec — `protocol/wire.go` (+ additive
   `FrameTooLargeError`), `pump.go` `readLoop`/`resolveTopicAlias`/
   `handleInboundQoS2`, `protocol/properties.go`, `protocol/topic.go`:
   bound-20, peer-20, bound-19, bound-21, bound-22. Tests in a new
   `review_round5_test.go`.
2. Dispatch and handler contract — `pump.go` `dispatch`, `client.go` docs:
   data-22, data-23, data-21 (doc), conc-20, bound-23.
3. Errors and credentials — `errors.go`, `adapter_tcp.go:380-383`, `:436`,
   `:1233-1249`, `:530-533`, `lifecycle.go:165`, `:219`: leak-18, err-09,
   data-20, leak-21, tls-20, tls-21; api-20 only after question 4.
4. Session — `publish.go:110-130`, `pump.go:289-300`: peer-03 (after phase
   1 S reads the lock order) and err-07 (after phase 1 G).
5. Workflow token parts — `release-on-tag.yml`: sup-11, sup-22
   (persist-credentials), sup-12; owner `gh api` calls for the allow-list,
   new required checks and the alert dismissal.

**One implementer (tests, mock broker, CI non-secret, Makefile):**
`review_round4_test.go` (test-01), `adapter_integration_test.go` +
`test_mock_broker.go` (test-02), the test-04 sweep files,
`fuzz_client_test.go` + `Makefile` (test-50), a new
`inbound_qos1_test.go` (test-06), `ci.yml`/`codeql.yml`/`dependabot.yml`/
`.github/CODEOWNERS`/`dependabot-auto-merge.yml` (sup-13, -14, -15, -16,
-17 jobs, -24), `.github/codeql/` (sup-20), `Makefile` e2e (test-20).
Not `review_round5_test.go`, not production files.

Docs (doc-20, `CLAUDE.md` fuzz lines, bound-19 alias note) go to phase 3.

## Owner questions (recommendation first)

1. **Oversized PUBLISH on 3.1.1 (bound-20).** Recommended: skip and
   acknowledge on 3.1.1 only (QoS 2 through the dedup path), one warn per
   frame; on v5 keep the teardown and add DISCONNECT 0x95. Alternative:
   keep the teardown on both and document it — conforms to the strict
   reading of [MQTT-4.8.0-2] but leaves any publisher able to hold a 3.1.1
   consumer in a reconnect loop.
2. **Handler panics (data-23).** Recommended: `recover` per handler call,
   log `mqtt.handler_panic` with the stack (no topic), ack as usual,
   continue. Alternative: document that a panic ends the process.
3. **Property counts (bound-21).** Recommended: fixed internal limit, excess
   dropped and counted, Subscription Identifiers capped at the registered
   count; never 0x81. Alternatives: a `TCPConfig` field; pre-sizing only.
4. **Userinfo in `BrokerURL` (leak-18, api-20).** Recommended: redact the
   parse error now (no break) and record "reject userinfo" in the `/v2`
   ledger for phase 4. Alternatives: reject now (break); take userinfo as
   credentials when `Username`/`Password` are empty.
5. **Hold status of leak-18.** Recommended: keep it held and drop the
   Surface 4 bullet and api-20 wording from the published threat model
   until the fix merges. Alternative: unhold (caller-only reach,
   decision 6) and publish both.
6. **Socket fuzz targets in the required check (test-50).** Recommended:
   `fuzz-smoke` runs the two in-process client targets and the five
   `protocol` targets; the two socket targets run only in `make fuzz`.
   Alternative: keep all nine with `-parallel 1` for the socket targets.
