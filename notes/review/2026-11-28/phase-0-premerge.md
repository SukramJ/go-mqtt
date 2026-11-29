# Phase 0 pre-merge read — go-mqtt

Held while the fixes were open; published with the phase 0 pull request.
Reader: one Opus agent in the Fable reference-reader
role (owner rule), 2026-11-29, read-only on the worktree. Scope:
`git diff d1db59b..HEAD` on `review/p0` (HEAD `58e0b2c`). Spec text:
`…/scratchpad/spec/mqtt-v5.0-os.txt`, `mqtt-v3.1.1-os.txt`. Probes in
`…/scratchpad/premerge/tree/` (a `git archive HEAD` copy), one core:
`GOMAXPROCS=1 go test -p 1 -run <narrow>`.

| Probe | Result |
| --- | --- |
| R1 new tests (round 5, limits, inbound QoS 1, synctest breaker/ping, flow drain), `-race` | all ok |
| R2 `fmt.Sprintf("%v"/"%+v", *TCPClient)`, `slog` `"client", c` | **Password and BrokerURL password printed** (`cfg` is an unexported field, fmt does not call its `String`) |
| R3 `%#v` of `TCPConfig` | redacted, but prints as `mqtt.tcpConfigFields{…}`; CONNECT `UserProperties` values printed |
| R4 v5, `ReceiveMaximum` 2, two `StoredInboundID` records already in the store (resumed session), one new QoS 2 PUBLISH | client writes **DISCONNECT 0x93** |
| R5 broker URL error with `@`: `%v`, `%#v` | no userinfo |

## Verdict

**Not merge-ready as is**: one medium (MQ-P0-flow-60) and several small
lows; each fix is a few lines. Everything else holds: the arithmetic and
short-read handling of the 3.1.1 skip, the QoS 2 dedup on the skip path,
`callHandler` vs. the ack/`isStopping` order, the stamped filter check,
`matchLevels` (traced and differential-tested, `$share` stripped before
the walk, empty levels equal to the split reference), `skipString`,
`FrameTooLargeError` (same text, `Is` works), `memStore` kinds counter
against `Save`/`Delete`/`Reset` (only `store.mu`, consistent with the
lock order at `adapter_tcp.go:285-301`), `brokerURLError`/`redactedError`,
the TLS and plaintext warnings (scheme decides TLS, `adapter_tcp.go:1262-1287`),
`ReasonError` cut. The workflows are correct: `vuln` finds `govulncheck`
on PATH (setup-go adds `GOPATH/bin`, the lint job already relies on it),
`cover-check` has CGo on `ubuntu-latest`, `origin/main` exists after a
`fetch-depth: 0` checkout regardless of `persist-credentials`, and
`--verify-tag` is right.

## Findings

| ID | Sev | Where | Claim | Fix |
| --- | --- | --- | --- | --- |
| MQ-P0-flow-60 | **medium** | `pump.go:313-323`, `:345-350`; `session.go` `Count` | The inbound Receive Maximum is counted from session-store records, which survive a resumed session. The spec makes the quota per connection: "The value of Receive Maximum applies only to the current Network Connection" (§3.1.2.11.3, `mqtt-v5.0-os.txt:2450-2451`); "The send quota and Receive Maximum value are not preserved across Network Connections … They are not part of the session state" (§4.9, `:6878-6880`). A conforming broker that sends new QoS 2 PUBLISHes before re-sending the old PUBRELs gets DISCONNECT 0x93 (R4), and again after every reconnect while the records stand. The comment at `:314-318` ("each is a dedup record this client holds") states the wrong quantity | Count per link: a `link` counter incremented where this link saves a `StoredInboundID` (handleInboundQoS2 and the skip path) and decremented in `handleInboundPubrel` only for identifiers this link saved (a small per-link set, at most Receive Maximum entries). Add a round-5 case with carried-over records. Fix the comment; the CHANGELOG line stays true |
| MQ-P0-leak-60 | low | `adapter_tcp.go:303` (`cfg TCPConfig`), `:121-128` | `%v`/`%+v` of a `*TCPClient`, and `slog.Any` of one, print `Password` and the BrokerURL password (R2): fmt reaches `cfg` through reflection on an unexported field and never calls `TCPConfig.String`. leak-21's own reason ("a consumer that logs … wraps it") applies to the client value too | `func (c *TCPClient) String() string` (and `LogValue`) printing e.g. the redacted config or only ClientID/broker; a case in `TestTCPConfigFormattingRedactsSecrets` |
| MQ-P0-read-60 | low | `pump.go:165`; `pump.go:813` | Reading past a large 3.1.1 PUBLISH is one `io.CopyN` of up to 268 435 455 bytes with no liveness credit; the watchdog only counts PINGRESPs, which queue behind the body. On a slow link a large message outlasts ~2 ping intervals, the link is torn down and the message returns on reconnect — the loop the fix ends persists for that case | Copy in chunks (e.g. 64 KiB) and `l.outstandingPings.Store(0)` after each chunk (bytes from the broker prove the link alive), or mark "skipping since" like `handlerSince` and let the watchdog wait |
| MQ-P0-doc-60 | low | `CHANGELOG.md:21-23` | "Error texts are unchanged except for the broker URL" is false: `adapter_tcp.go:482` now reads `mqtt/tcp: mqtt: protocol violation: expected CONNACK, got …`, `:1269` `mqtt/tcp: mqtt: bad broker url: unsupported scheme …` | Name both changed texts (no consumer matches them: grep of the eight, 2026-11-29) |
| MQ-P0-doc-61 | low | `pump.go:96-103`; `CHANGELOG.md:34-39` | The 3.1.1 reading against [MQTT-4.8.0-2] (`mqtt-v3.1.1-os.txt:3989-3994`, Transient Error "for example an internal buffer full condition" MUST close) is implied ("not a transient error") but not cited, and the CHANGELOG is silent; the verify note (`held/phase-0-verify.md:59-64`) asked for both. Also "only require the receiver to have taken ownership" overstates [MQTT-4.3.3-2] (`:3718-3735`, which also forbids duplicate onward delivery — met here through the dedup record) | Comment: "a configured size policy is not a Transient Error in the sense of [MQTT-4.8.0-2]"; replace "only require" with "require … having accepted ownership"; CHANGELOG: one clause that this is the module's reading of 3.1.1 |
| MQ-P0-held-60 | low | `CHANGELOG.md:38-39`; `pump.go:97-98`; `protocol/properties.go:64-65` | Held wording. The CHANGELOG and the pump comment state trigger and effect of held bound-20 on released versions ("ending the connection brought it back on every reconnect"; "the same retained or unacknowledged message back on every reconnect"). `properties.go` gives held bound-21's amplification ratio ("a slice element per five bytes"). Milder, still pointing: `protocol/topic.go:103` and `protocol/limits_test.go:164` ("tens of thousands of levels", bound-22), `pump.go:741-743` ("at line rate … turn its bytes into log volume", bound-23), `pump.go:722-723` ("panics on one hostile message would otherwise take down the whole process", data-23). Commit subjects and bodies are clean | Behaviour only: CHANGELOG "…is read past and acknowledged instead of ending the connection"; comment "…so ending the connection would not get rid of it"; properties "the specification sets no count, so the decoder sets one"; drop the size/rate figures and "hostile" |
| MQ-P0-doc-62 | low | `client.go:103-126` | The `MessageHandler` contract (the documented behaviour contract) is not updated: it says nothing of recovered panics and still names a "spurious `ping_timeout`" (`:122`), now `handler_blocked`. data-21 (doc), listed in wave 2 of the verify grouping, is not done; README "Subscription identifiers" and `CLAUDE.md` dispatch paragraph do not mention the filter check | Update the type doc in this wave (it is the contract the behaviour change alters), or record all four explicitly for phase 3 |
| MQ-P0-test-60 | low | `review_round5_test.go:354-368` | `TestWatchdogNamesBlockedHandler` stores `handlerSince` by hand; removing the `Store` in `dispatchOn` (`pump.go`) leaves it green, so the guard does not bite the production marker | Drive a real blocking handler through `readLoop` with the watchdog in a `synctest` bubble, or call `dispatchOn` with a handler that checks the watchdog log |
| MQ-P0-read-61 | note | `pump.go:173-177` | The skip path saves the QoS 2 dedup record without the `isStopping` check `handleInboundQoS2` has (`:325-335`); a teardown + reconnect between the end of the copy and the `Save` would put the record into the new session. Window is nanoseconds (no handler) | `if isStopping(l) { return false }` before the `Save` |
| MQ-P0-log-60 | note | `pump.go:729-738`; `pump.go:167` | `mqtt.handler_panic` writes a full stack per message, unthrottled; `oversized_publish_dropped` one line per frame (bounded by the limit, but a caller-chosen small `MaximumPacketSize` makes it dense). Same class as bound-23 | Stack for the first few per link, then a count (reuse the `warnPeerNoise` scheme) |
| MQ-P0-doc-63 | note | `CHANGELOG.md:52-55`, `:34`, `:40` | "first ten per connection" — the counter is shared by all five warnings (`pump.go:745-751`). "larger than `MaximumPacketSize`" — with it zero, the 1 MiB default applies. Not listed: `mqtt.tcp.properties_dropped`, `packet_too_large`, `malformed_frame` (v5 no longer logs `mqtt.tcp.read` there), `receive_maximum_exceeded`; `errors.Unwrap` of a `ReadFrame` size error no longer yields `ErrFrameTooLarge` (`errors.Is` still does) | Adjust the three phrases; one line for the new log keys |
| MQ-P0-fmt-60 | note | `adapter_tcp.go:128`; `:121` | `GoString` prints the internal type name `mqtt.tcpConfigFields{…}`; `String` prints CONNECT `UserProperties` values, which may carry tokens (R3) | Replace the type prefix with `mqtt.TCPConfig`; redact user-property values or say in the doc that they are printed |
| MQ-P0-api-60 | note | — | No break, no `/v2` ledger row. Additive: `FrameTooLargeError`, `MaxRepeatedProperties`, `Properties.Dropped`, five sentinels, `TCPConfig.String/GoString/LogValue`. `Properties` gains an unexported field (prevents unkeyed literals outside the package — allowed by Go 1 compat, impractical anyway); `String` is promoted into any struct embedding `TCPConfig` (none of the eight do, grep 2026-11-29). Behaviour changes (panic recovery, stamped filter check, 3.1.1 skip, 0x95/0x81/0x93, texts) are all in the CHANGELOG | — |
| MQ-P0-notes-60 | note | `notes/review/2026-11-28/phase-0-fix-impl.md` rows sup-20 and "Owner calls" | Tracked log still says `.github/codeql/codeql-config.yml` excludes `go/clear-text-logging` and "the filter stops recurrence"; `58e0b2c` removed the filter and reshaped the log line instead. Whether CodeQL accepts the numeric `0x%02X` as a sanitiser is unverified until a run | Amend the row; owner watches the first CodeQL run before dismissing alert #2 |
| MQ-P0-scope-60 | note | verify `:84` | err-10 (direct unit test of the CONNACK limit refusal) is confirmed but in no verifier wave, so not done; conc-20's goroutine-per-reconnect leak half is not addressed (log only, as the threat model's fix proposed) | Carry to phase 1/3 explicitly |
| MQ-P0-ops-60 | note | `.github/CODEOWNERS` | `* @SukramJ` with "Require review from Code Owners" on `main` would block the owner's own pull requests (no self-approval) | Leave that rule off, as for go-modbus |

## Specification statements checked

- §3.1.2.11.4 (0x95 on an oversized packet, `:2472-2476`) and §4.13.1
  (SHOULD send DISCONNECT, 0x81 for Malformed Packet, `:7195-7203`): the
  comment at `pump.go:89-92` and `CHANGELOG.md:40-43` are correct; no
  server-binding statement ID is cited (cite-50 respected).
- §3.3.4 0x93 (`:4060-4064`): the sentence is right; the counting is not
  (flow-60).
- 3.1.1 size: "up to 256 MB is legal" matches `mqtt-v3.1.1-os.txt:1060-1063`.
- [MQTT-4.3.2-2] (`:3659-3667`), [MQTT-4.3.3-2] (`:3718-3735`): see doc-61.
- [MQTT-4.8.0-2]: the skip-and-ack reading is defensible (a configured
  limit is a policy, not a transient condition), and is the owner's
  decision 24; it needs the citation (doc-61).
