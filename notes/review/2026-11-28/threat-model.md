# Threat model, phase 0 — go-mqtt

Published with the phase 0 pull request. Eight rows were held while their
fixes were open. Seven are published here unchanged, because their fixes
merge with this pull request: the six marked "published" in the column
"Hold" below and MQ-P0-leak-20 (held by decision 28 as the same defect as
MQ-P0-leak-18). The eighth, MQ-P0-peer-21, was held until phase 2 measured it; it is
published with the phase 2 pull request, which fixes it as MQ-P2-peer-50
(`phase-2-register.md`). Commit subjects, `CHANGELOG.md`
and `MIGRATION.md` describe a held fix by its behaviour, never by the
attack. Dispositions: `phase-0-register.md`.

Marks: **M** measured (probe run or `gh api` read on the date below),
**I** inferred from reading. Every `file:line` is at the pin. Spec
citations are from the pinned text copies (`§x.y` or `[MQTT-x.y.z-n]`);
the line numbers given for them are lines of `mqtt-v5.0-os.txt`.

## Pins

| Pin | Value |
| --- | --- |
| Code | HEAD `9cd7c43` (= baseline `d250ed2` + the two plan commits, which touch `notes/` only). During this read another phase-0 agent added the untracked `fuzz_client_test.go`; nothing here cites it, and no tracked file differed from HEAD (`git status --short`) |
| Go | 1.27.4 linux/amd64; probes pinned to one core (`GOMAXPROCS=1 taskset -c 0 go test -p 1`) |
| Specifications | `…/scratchpad/spec/mqtt-v5.0-os.txt` SHA-256 `3a92806a…05c452`, `mqtt-v3.1.1-os.txt` `ed55e859…a684df` |
| Repository settings | `gh api` GET reads of `SukramJ/go-mqtt`, 2026-11-29 |
| Consumers | `git archive` exports under `…/scratchpad/consumers/<repo>/` |
| Probes | `…/scratchpad/mqtt-tm/probe/` (`probe_test.go`, `raw_test.go`, `match_test.go`; a separate module with `replace sukramj.dev/go-mqtt => ../go-mqtt-review`, so the worktree was not written), `…/scratchpad/mqtt-tm/urlp/main.go`; scratchpad = `/tmp/claude-1000/-home-markus-Dokumente-GitHub/cc7781d0-25da-4643-8e20-4c124dd15958/scratchpad` |

## Assets

| Asset | Why it matters |
| --- | --- |
| A1 Broker credentials (`TCPConfig.Username`/`Password`, a client certificate key in `TLSConfig`) | One password usually opens every topic of a home broker, including the command topics of every other bridge |
| A2 Integrity of what reaches a handler | Bridges turn inbound messages into device writes (wallbox current, battery mode, HVAC); a wrong or doubled delivery is a physical action |
| A3 Liveness of the consumer process | One process per bridge; a crash, a stalled read loop or a reconnect loop stops every entity it serves |
| A4 Memory and CPU of small hosts | Bridges run as Home Assistant add-ons on Raspberry-class hardware |
| A5 Integrity of the consumer's logs | Operators diagnose from them; a forged or flooded log hides the real cause |
| A6 Integrity of the released module | Eight consumers pin it; a tampered tag or release reaches them on the next lift |

## Trust boundaries and actors (decision 6)

| Actor | Trust | Reach |
| --- | --- | --- |
| R1 Consuming code and its `TCPConfig`, handlers, `SessionStore` | trusted, may misuse | everything in-process |
| R2 The broker | **hostile** | every inbound byte and its timing; CONNACK limits; which messages are delivered, with which properties |
| R3 A network attacker on `tcp://` (or on `tls://` with `InsecureSkipVerify` or a wrong root) | **hostile** | everything R2 can, plus reading A1 off the wire |
| R4 Any client that may publish on a topic the consumer subscribes to | **hostile** | topic (within the filter), payload, the PUBLISH properties the broker must forward unaltered ([MQTT-3.3.2-17], line 3803), retain; size up to the broker's limit |
| R5 Supply chain: Actions, Dependabot, a fork pull request, docker images of the e2e harness | partly trusted | `main`, tags, releases, CI results |

Boundary B1 is `protocol.ReadFrame` in `readLoop` (`pump.go:31`) and in
`Connect` (`adapter_tcp.go:429`); B2 the decoders behind it; B3 the
handler call (`pump.go:530-532`); B4 the logger and the error values
returned to the caller; B5 the repository (workflows, settings).

## Entry points

| Entry | Code | Reached by |
| --- | --- | --- |
| E1 CONNACK | `adapter_tcp.go:428-466`, `buildConnectResult` `:1135-1172` | R2, R3 |
| E2 Inbound PUBLISH, alias, dispatch | `pump.go:120-212`, `:483-533`, `protocol/publish.go:93-158` | R2, R3, R4 |
| E3 PUBACK/PUBREC/PUBREL/PUBCOMP, SUBACK, UNSUBACK | `pump.go:227-390` | R2, R3 |
| E4 DISCONNECT, AUTH, client-only packet types | `pump.go:88-112`, `:394-403` | R2, R3 |
| E5 Keep-alive and timing (no bytes, slow bytes, half-open) | `pump.go:582-622`, write deadline `adapter_tcp.go:791` | R2, R3 |
| E6 TLS handshake | `adapter_tcp.go:1252-1273`, `tls_config.go:35-116` | R3 |
| E7 Errors and logs | `errors.go:58-63`, every `logger.*` call (list under "Surface 4") | R2, R3 through E1–E4 |
| E8 Reconnect | `lifecycle.go:256-337`, `:416-457` | R2, R3 |
| E9 Repository and CI | `.github/workflows/*`, `.github/dependabot.yml`, `Makefile:132-183`, settings | R5 |

## Surface 1 — the read path against a hostile broker (R2, R3)

What holds (each read at the pin, tests cited where they exist):

- **Frame cap before allocation.** `ReadFrame` compares the declared total
  size with the cap before `make` (`protocol/wire.go:169-173`); test
  `TestReadFrameRejectsOversizedBeforeAlloc` (`protocol/wire_test.go:181`).
  Remaining-length varint at most 4 bytes and minimal
  (`wire.go:207-232`).
- **Strings.** Ill-formed UTF-8 and U+0000 are Malformed (`wire.go:388-393`,
  [MQTT-1.5.4-1], [MQTT-1.5.4-2]); a wildcard in a PUBLISH topic is
  Malformed (`protocol/publish.go:118-120`). Disallowed code points
  (U+0001..U+001F, U+007F..U+009F, §1.5.4, lines 1052-1062) pass, which is
  the tolerant choice §5.4.9.3 remedy 2 recommends (line 7512): a publisher
  cannot make this client close the connection with a control character.
- **Every decode error is fatal with 0x81** on v5 (`pump.go:120-132`,
  `:227-233`, `:252-259`, `:355-361`, `:375-381`; `protocolError`
  `:412-418`), so a malformed QoS>0 frame cannot be retransmitted into a
  warn-log livelock.
- **Aliases.** 0, above `TopicAliasMaximum`, or unknown → 0x94
  (`pump.go:166-185`); the table is per link (`adapter_tcp.go:483`).
  Tests `dispatch_test.go:124`, `:173`; `protocol/review_round4_test.go:258`.
- **Unknown identifiers are answered**, not stranded: PUBREC → PUBREL 0x92
  (`pump.go:338-347`), PUBREL → PUBCOMP 0x92 (`:234-237`). Tests
  `review_round4_test.go:807`, `:854`; `qos_test.go:293`.
- **Ack class.** A SUBACK cannot resolve a PUBLISH waiter
  (`adapter_tcp.go:149-163`, `:895-916`).
- **Stale link.** Frames read after teardown are dropped (`pump.go:44-58`);
  identifier and quota releases are generation-checked (`pump.go:296-297`,
  `:318-319`).
- **CONNACK.** Non-CONNACK first frame refused (`adapter_tcp.go:434-437`);
  Receive Maximum 0 / Maximum Packet Size 0 refused by the decoder and
  again by `validateConnackLimits` (`:1119-1131`; test
  `review_round1_test.go:100`, `:120`); Session Present = 1 against Clean
  Start refused (`:453-466`). The whole pre-session exchange runs under one
  absolute deadline (`:400-416`).
- **AUTH, client-only packet types** → 0x82 (`pump.go:93-111`).
- **Server Reference / redirection** (§4.11, line 6971) is decoded
  (`protocol/properties.go:623-628`) and never acted on (no use outside
  `protocol/` and the mock broker, `grep`); the spec allows ignoring it
  (lines 7014-7015). No redirect-driven reconnect storm is possible.
- **Keep-alive.** Two unanswered PINGREQs tear the link down
  (`pump.go:21`, `:595-598`); every write has an AckTimeout deadline
  (`adapter_tcp.go:791`). A Server Keep Alive of 0 disables pings
  (`:1190-1193`, [MQTT-3.2.2-21] obliges the client to use it), a value of
  65535 s stretches them to 9 h; the broker may do both, and the OS TCP
  keep-alive of Go's default `net.Dialer` (`:1243`) still detects a dead
  peer (I). Tests `review_round4_test.go:906`, `:981`;
  `lifecycle_test.go:66`, `:106`, `:140`.

What does not hold:

- **v3.1.1 has no Maximum Packet Size** (the v3.1.1 text allows packets up
  to 256 MB, `mqtt-v3.1.1-os.txt:1063`), so the broker cannot know the
  client's cap. A PUBLISH above it is refused by `ReadFrame` and the link is
  torn down (`pump.go:31-42`). M (`TestProbeV311OversizedPublishTearsDown`):
  a 1 MiB + 100 B QoS 0 PUBLISH → `mqtt.tcp.read err="mqtt: remaining
  length exceeds limit: 1048683 > 1048576"` and a connection-lost signal.
  If the message is retained, every reconnect re-subscribes
  (`adapter_tcp.go:667-703`) and receives it again: a reconnect loop held
  only by the flap damping (`lifecycle.go:280-302`), for as long as the
  retained message exists (I). R4 reaches this. **MQ-P0-bound-20.**
- **On v5 the same refusal sends no DISCONNECT.** [MQTT-3.1.2-24] (line
  2473) makes an oversized packet a Protocol Error answered with DISCONNECT
  0x95; a malformed remaining length is a Malformed Packet (0x81). Both
  leave through `readLoop`'s I/O-error branch (`pump.go:31-42`), which
  closes silently. **MQ-P0-peer-20.**
- **A broker that forwards ill-formed UTF-8 in a property** (e.g. a User
  Property or Content Type) makes this client close with 0x81, correctly
  ([MQTT-1.5.4-1]); with QoS>0 on a resumed session or a retained message
  the redelivery repeats the close — the "poison message" of §5.4.9.2
  (line 7462) applied to ill-formed rather than disallowed strings.
  Precondition: a broker that does not validate property strings itself;
  not measured against Mosquitto 2 or EMQX 5.8 (I). **MQ-P0-peer-21.**
  (Phase 2 measured it: EMQX 5.8 forwards such properties; the client's
  close is a SHOULD (§4.13.1), not a MUST; fixed as MQ-P2-peer-50.)
- **Unknown or unsolicited acknowledgements each write one warn line**
  (`pump.go:235`, `:291`, `:346`, `:367`, `:387`; `adapter_tcp.go:906`).
  M (`TestProbeUnknownPubrecLogFlood`): 20 000 four-byte PUBRECs (80 kB in)
  → 20 000 warn lines, 1 849 029 log bytes (23×), each also answered with a
  PUBREL. A broker or path can fill an add-on's log volume at line rate.
  **MQ-P0-bound-23.**
- **Inbound Receive Maximum is advertised, not enforced.**
  `TCPConfig.ReceiveMaximum` goes into CONNECT (`adapter_tcp.go:1049-1052`);
  nothing counts unacknowledged inbound QoS>0 PUBLISHes, so the 0x93 reaction
  of [MQTT-3.3.4-9] (line 4060) never happens. Inbound QoS 2 dedup entries
  (`pump.go:209`) accumulate per unanswered identifier, bounded by 65 535
  entries in `memStore` (`session.go:127-139`) (I). Low impact because
  handlers run inline (one in flight at a time). **MQ-P0-bound-25.**

## Surface 2 — what a publisher on a subscribed topic controls (R4)

The broker must forward User Properties unaltered and in order
([MQTT-3.3.2-17], [MQTT-3.3.2-18], line 3803), so R4 controls topic,
payload, Content Type, Response Topic, Correlation Data, User Properties,
Payload Format and Message Expiry, up to the client's advertised Maximum
Packet Size (1 MiB by default, `adapter_tcp.go:27`, `:1053-1054`).

- **Property-count amplification.** Each User Property becomes a 32-byte
  struct appended to a growing slice (`protocol/properties.go:665-674`);
  each Subscription Identifier a `uint32` (`:560-568`). M
  (`TestProbeAmplification`, one 1 MiB PUBLISH body, `DecodePublish` only):

  | Property block | Items | B/op | ns/op (1 core) |
  | --- | --- | --- | --- |
  | empty User Properties (5 B each) | 209 710 | 35 435 520 | 67 489 001 |
  | 1-byte key/value User Properties | 149 793 | 28 185 600 | 88 639 558 |
  | Subscription Identifiers (2 B each) | 524 275 | 10 578 208 | 48 301 782 |

  34× allocation and ~70–90 ms of read-loop time per message on an x86
  core, reachable by R4 for User Properties (R2 only for identifiers,
  which then also cost `subs × ids` comparisons in `dispatch`,
  `pump.go:487-492`, `containsID` `:539-541`, I). Every handler receives
  the full slice (`pump.go:561`). **MQ-P0-bound-21.**
- **Topic matching allocates per subscription.** `MatchTopic` splits both
  filter and topic with `strings.Split` (`protocol/topic.go:93`), and
  `dispatch` calls it once per unstamped subscription (`pump.go:501-509`).
  M (`TestProbeMatchTopicDeepTopic`): a 65 535-byte topic of 32 768 levels
  costs 524 336 B and ~1.1 ms per subscription per message. Reachable by R4
  wherever the consumer holds a filter ending in `#` (the broker only
  forwards matching topics). **MQ-P0-bound-22.**
- **Disallowed code points reach the handler.** Topic, Content Type,
  Response Topic and User Properties may carry U+0001..U+001F and
  U+007F..U+009F (Surface 1). §5.4.9.1 (line 7449) names log masking as
  the exploit. `MessageHandler`'s contract (`client.go:103-126`) says
  nothing about which fields are peer-controlled, how large they can be,
  or that they are unfiltered. **MQ-P0-data-21** (doc).
- **A handler panic kills the process.** `dispatch` calls handlers without
  `recover` (`pump.go:530-532`) on the read-loop goroutine; a handler that
  panics on a hostile payload (an index on a split topic, a type
  assertion on decoded JSON) takes the whole consumer down, and with it
  every entity of the bridge. No consumer under review recovers around
  its handlers except go-homeconnect2mqtt (two `recover()` sites, not in
  handlers, by `grep`) (I). **MQ-P0-data-23.**

## Surface 3 — handlers on the read loop (R1 contract, R2/R4 trigger)

The contract is documented (`client.go:115-125`): handlers run inline and
must return quickly. Consequences read at the pin:

- A blocking handler stalls PINGRESP handling; the watchdog tears the link
  down after `2 × pingInterval` (`pump.go:595-598`); the stalled read loop
  then drops its frame and exits when the handler returns (`pump.go:150-152`,
  `:198-208`). The log line is `mqtt.tcp.ping_timeout`, which names the
  network, not the handler.
- A handler that never returns pins its read-loop goroutine forever;
  `Disconnect` waits only until its ctx (`adapter_tcp.go:748-753`), and each
  reconnect starts a new read loop that may block in the same handler: one
  leaked goroutine per reconnect (I).
- A handler that publishes at QoS>0 inline waits for an acknowledgement the
  blocked read loop cannot read, and fails after `AckTimeout`
  (`publish.go:387-396`, default 20 s, `adapter_tcp.go:38`) (I). Consumers
  checked hand off correctly: go-homeconnect2mqtt
  `internal/bridge/command.go:207-215`, go-daikin2mqtt
  `internal/coordinator/local.go:229-241`, go-unifi2mqtt
  `internal/coordinator/discovery.go:148-157`.

No defect in the contract itself; the diagnosability gap is
**MQ-P0-conc-20**.

## Surface 4 — credentials, TLS, logs and errors (R3, R2)

### Logs written by the library

Every `slog` field at the pin (`grep 'slog\.(String|Any)'` over the
non-test files): the redacted broker URL (`adapter_tcp.go:531`), the
version, error strings, caller filters (`:676`, `:697`, `:725`), enum
names, packet identifiers, counts. Codec errors carry fixed text and
numbers only (every `Errorf` in `protocol/`). No topic, payload or
property value of the peer is logged by the library — deliberately
(`pump.go:520-528`). Test `TestConnectLogsRedactedBrokerURL`
(`review_round3_test.go:361`) guards the success-path URL.

Two error paths do carry peer or secret text:

- **Reason String in `ReasonError.Error()`** (`errors.go:58-63`): raw, up
  to 65 535 bytes, from CONNACK (`adapter_tcp.go:445`), PUBACK/PUBREC
  (`pump.go:260`), SUBACK/UNSUBACK (`:362`, `:382`). M
  (`TestProbeConnackReasonStringInError`): a Reason String
  `"line1\nWARN fake=1\x1b[31mred‮"` comes back verbatim in
  `err.Error()` (LF and ESC present). `lifecycle.go:327` and `:448` log it
  through `slog.String`, which the stock handlers quote (I), but every
  consumer that formats the error with `%v` / `%s` into a non-slog sink
  prints it raw. **MQ-P0-data-20.**
- **`url.Parse` error carries the URL password.** `Connect` wraps the
  parse error verbatim (`adapter_tcp.go:380-383`). M (`urlp/main.go`):
  `parse "tcp://user:s3cret@host%zz:1883": invalid URL escape "%zz"`. That
  error is returned by `Start` and logged by `ConnectWithRetry` on every
  attempt (`lifecycle.go:444-448`). Userinfo in `BrokerURL` is otherwise
  ignored: it is never sent in CONNECT (`buildConnectPacket` reads only
  `cfg.Username`/`cfg.Password`, `adapter_tcp.go:1031-1039`), and the
  redaction test itself connects anonymously with a userinfo URL
  (`review_round3_test.go:370-374`). **MQ-P0-leak-20**, **MQ-P0-api-20**.
- **`TCPConfig` has no redaction.** No `String`, `GoString` or `LogValue`
  on `TCPConfig` (`grep`); `%+v` or `slog.Any("cfg", cfg)` prints
  `Password`. No consumer was found doing so; go-unifi2mqtt wraps its
  secret type itself (`internal/config/config.go:46`). **MQ-P0-leak-21.**

### TLS

- `tls://` with a nil `TLSConfig` verifies against the system roots with
  TLS 1.2 as floor (`adapter_tcp.go:1261-1264`); a supplied config is
  cloned and its empty `ServerName` filled from the URL (`:1265-1267`).
  Tests `dial_tls_test.go:124`, `:163`; `e2e/connect_test.go:152` (wrong
  ServerName fails).
- `NewClientTLSConfig` requires the server name, floors TLS 1.2
  (`tls_config.go:35-42`); `NewClientTLSConfigWithCA` rejects insecure +
  CA (`:75-77`, test `tls_config_ca_test.go:102`) and every bad bundle
  (`:89-116`, test `tls_config_ca_test.go:113`). A caller-built config
  without `MinVersion` still gets Go's client default of TLS 1.2 (I).
- Six bridges build their config with `NewClientTLSConfigWithCA(<host>,
  …)` where `<host>` is a bare host name (e.g. go-keba2mqtt
  `internal/config/config.go:145`, `MQTTBrokerURL` `:159-172`), so the
  verified name is right.
- **Plaintext credentials.** On `tcp://` the CONNECT password crosses the
  wire in clear (R3 reads A1). The library warns only when a `TLSConfig`
  is set and ignored (`adapter_tcp.go:1233-1241`, test
  `review_round3_test.go:404`), not when a password is sent in clear.
  Every bridge defaults to `tcp://` unless `MQTT_TLS` is set (e.g.
  go-daikin2mqtt `internal/config/config.go:364-370`). **MQ-P0-tls-20.**
- **`InsecureSkipVerify` is silent at dial.** The opt-in is documented
  (`tls_config.go:30-34`) and the bridges warn in their own config, but
  the library's connect log line (`adapter_tcp.go:530-533`) says nothing
  about an unverified peer. **MQ-P0-tls-21.**

## Surface 5 — reconnect behaviour a peer can drive (R2, R3)

- Refused CONNACKs back off exponentially 1 s → 30 s with jitter
  (`lifecycle.go:315-333`, defaults `:71-78`).
- A broker that accepts and drops at once is damped by `FlapWindow`
  (10 s default, `lifecycle.go:109-114`, `:280-302`); test
  `TestLifecycleFlappingBrokerIsDamped` (`review_round4_test.go:150`).
  A negative `FlapWindow` turns damping off (documented, `:60-64`).
- No redirect is followed (Surface 1). DISCONNECT from the broker is a
  lost connection (`pump.go:394-403`) and enters the same damping.
- Holds; no finding beyond MQ-P0-bound-20 and -peer-21, which use this
  loop.

## Surface 6 — supply chain, release, e2e harness (R5)

Read at the pin and with `gh api` (M, 2026-11-29):

| Item | State |
| --- | --- |
| Workflow permissions | `ci.yml:18-19` read; `codeql.yml:16-18` read + `security-events: write`; `release-on-tag.yml:8-9` `contents: write`; `dependabot-auto-merge.yml:14-16` contents + pull-requests write |
| Action pinning | every `uses:` a full SHA (`ci.yml:44,45,73,74,88,89,100,101`, `codeql.yml:32,33,38,46`, `release-on-tag.yml:24,72`, `dependabot-auto-merge.yml:29`); `release-on-tag.yml:72` carries only `# v3` |
| `pull_request_target` | `dependabot-auto-merge.yml:12`; no checkout; gate `pull_request.user.login == 'dependabot[bot]' && github.actor == 'dependabot[bot]'` (`:22-24`, #40); patch/minor only (`:31-35`); family modules excluded (`:37-42`); no `github.repository` guard |
| Dependabot | gomod (no `require` in `go.mod`, nothing to update) and github-actions grouped `*`; cooldown 7 days; `reviewers:` key (`dependabot.yml:11-12`, `:32-33`); no `CODEOWNERS` (`git ls-files`) |
| Branch protection `main` | checks `lint`, `test (ubuntu/macos/windows-latest)`, `fuzz-smoke`, `e2e`, `codeql (go)`, all `app_id 15368`, strict; `enforce_admins: true`; PR required with `required_approving_review_count: 0`, `dismiss_stale_reviews: true`; conversation resolution on; no force push, no deletion; no signed commits, no linear history |
| Rulesets | `release tags` (id 28322319) active on `refs/tags/v*`: creation, update, deletion, non-fast-forward; bypass: repository role 5 (admin), `always` |
| Actions permissions | `allowed_actions: selected` (GitHub-owned + `dependabot/fetch-metadata@*`, `softprops/action-gh-release@*`), `sha_pinning_required: true`; default token `read`; Actions cannot approve PRs |
| Releases | immutable releases enabled |
| Repository | public; squash only; auto-merge on; delete branch on merge; one collaborator (`SukramJ`); no environments, no Actions secrets, no webhooks |
| Security | secret scanning + push protection on (non-provider patterns and validity checks off); Dependabot security updates on; private vulnerability reporting on; open alerts: Dependabot 0, secret scanning 0, **code scanning 1** |
| Open code-scanning alert | #2, CodeQL `go/clear-text-logging` (security severity high), `pump.go:399`, created 2026-08-16 on `main`. Alert #1, the same rule at the then `pump.go:349`, is dismissed as false positive ("CodeQL conflates write and read on one net.Conn …") |
| Release | `release-on-tag.yml` on any tag `'**'` (`:3-6`), owner gate `:19`, notes from `CHANGELOG.md` (`:43-61`), `softprops/action-gh-release` (`:71-80`); checkout without `persist-credentials: false` (`:23-27`); no check that the tag is on `main` |
| CI shape | concurrency `ci-${{ github.ref }}` / `codeql-${{ github.ref }}` with `cancel-in-progress: true` (`ci.yml:21-23`, `codeql.yml:20-22`), also on pushes to `main`; no `timeout-minutes`; `cache: true` in every `setup-go` step, including the codeql job that holds `security-events: write` (`codeql.yml:33-36`) |
| e2e harness | `eclipse-mosquitto:2` and `emqx/emqx:5.8` by tag (`Makefile:145`, `:151`, `:154`); ports published on all host interfaces (`-p 1883:1883 -p 8883:8883 -p 1884:1884`, `-p 2883:1883`, `Makefile:149`, `:153`) with two anonymous listeners (`e2e/testdata/mosquitto.conf:26-33`); `server.key` forced to 0644 (`Makefile:147`) while `gencert` documents and writes 0600 (`e2e/gencert/main.go:17`, `:118`); passwd written by a root container into the worktree, 0644, owned by root (`Makefile:145-146`; M: `ls -la e2e/testdata`); CA private key never written (`gencert/main.go:112-118`), so the test CA cannot mint further certificates |

Analysis:

- The open CodeQL alert is the dismissed false positive of #1 re-raised
  because the line moved; it will re-open on every edit above it, and an
  open high alert on `main` is noise that trains the owner to ignore the
  tab. **MQ-P0-sup-20.**
- The tag ruleset covers `v*`, the release trigger any tag; a tag outside
  `v*` is unprotected and, if `CHANGELOG.md` holds a matching heading,
  becomes an immutable release. Nothing checks that a tagged commit is on
  `main` (go-modbus MB-P1-sup-56, confirmed here). **MQ-P0-sup-21.**
- The release job leaves its `contents: write` token in `.git/config` for
  the later steps (go-modbus MB-P0-sup-26, confirmed here), and pins
  `softprops/action-gh-release` behind a major-only comment (the
  go-ha-catalog move to `gh` applies). **MQ-P0-sup-22.**
- `cancel-in-progress` on `main` lets a second merge cancel the first
  merge's CI, so a commit on `main` can carry no completed run; no job has
  `timeout-minutes` (go-modbus MB-P1-sup-52, confirmed). **MQ-P0-sup-23.**
- Dependabot `reviewers` instead of `CODEOWNERS` (MB-P1-sup-55, confirmed)
  and no `github.repository` guard in the auto-merge job.
  **MQ-P0-sup-24.**
- The codeql job holds `security-events: write` with the Go cache on
  (CR-P1-sup-03 class); the release job does not use `setup-go`, so the
  write-token job that matters is clean. **MQ-P0-sup-25.**
- The e2e harness exposes two anonymous brokers on every interface of a
  developer machine while it runs, pulls mutable image tags into a
  required check, and loosens the test key against its own documentation.
  **MQ-P0-test-20.**
- Dependabot auto-merge of non-major Actions updates under a
  `GITHUB_TOKEN`-only repository is decision 9; not re-raised.

## Findings

| ID | Severity | Where | Claim | M/I | Hold |
| --- | --- | --- | --- | --- | --- |
| MQ-P0-bound-20 | medium | `pump.go:31-42`; `adapter_tcp.go:316-318`, `:667-703` | On MQTT 3.1.1 any publisher on a subscribed topic can send a message above the client's cap; the client tears the link down, and a retained one does so on every reconnect | M teardown, I loop | published |
| MQ-P0-bound-21 | low | `protocol/properties.go:560-568`, `:665-674`; `pump.go:487-492`, `:561` | Unbounded property counts: one 1 MiB PUBLISH costs 35 MB of allocation and ~70 ms of read-loop time; User Properties are publisher-controlled | M | published |
| MQ-P0-bound-22 | low | `protocol/topic.go:86-94`; `pump.go:501-509` | `MatchTopic` allocates two `Split` slices per subscription per message: 512 KiB and ~1.1 ms per subscription for a deep topic | M | published |
| MQ-P0-bound-23 | low | `pump.go:235`, `:291`, `:346`, `:367`, `:387`; `adapter_tcp.go:906` | One warn line per unknown or mismatched acknowledgement: a broker or path amplifies 80 kB into 1.8 MB of logs | M | published |
| MQ-P0-data-20 | low | `errors.go:58-63`; `adapter_tcp.go:445`; `pump.go:260`, `:362`, `:382` | The peer's Reason String goes raw (control characters, up to 64 KiB) into `ReasonError.Error()` | M | no |
| MQ-P0-data-22 | low | `pump.go:487-492` | A Subscription Identifier routes a message to a handler without checking the topic against that handler's filter; a broker can deliver any topic to any stamped handler | I | published |
| MQ-P0-data-23 | low | `pump.go:530-532` | A handler panic on hostile data crashes the consumer; no `recover` around the handler call | I | published |
| MQ-P0-leak-20 | low | `adapter_tcp.go:380-383`; `lifecycle.go:444-448` | A `BrokerURL` that fails to parse returns, and `ConnectWithRetry` logs on every attempt, the URL including its userinfo password | M | no |
| MQ-P0-tls-20 | low | `adapter_tcp.go:1233-1249` | A password sent over `tcp://` draws no warning; only an ignored `TLSConfig` does | I | no |
| MQ-P0-peer-21 | low | `pump.go:120-132`; `wire.go:388-390` | A broker that forwards ill-formed UTF-8 in a property lets any publisher force 0x81 closes, repeating on redelivery or retain | I | published (phase 2) |
| MQ-P0-sup-20 | low | GitHub code scanning alert #2; `pump.go:399` | An open high-severity CodeQL alert on `main`, the re-raised false positive of dismissed #1; it re-opens whenever the line moves | M | no |
| MQ-P0-sup-21 | low | `release-on-tag.yml:3-6`; ruleset 28322319 | Release on any tag, ruleset only on `v*`, no check that the tag is on `main` | M | no |
| MQ-P0-test-20 | low | `Makefile:145-154`; `e2e/gencert/main.go:17`, `:118` | e2e images by tag; anonymous brokers published on all interfaces; `server.key` forced 0644 against its documented 0600; root-owned passwd in the worktree | M | no |
| MQ-P0-peer-20 | note | `pump.go:31-42` | On v5 an oversized or malformed-length frame closes without DISCONNECT 0x95 / 0x81 ([MQTT-3.1.2-24], [MQTT-4.13.1-1]) | I | no |
| MQ-P0-bound-25 | note | `adapter_tcp.go:1049-1052`; `pump.go:209` | Inbound Receive Maximum advertised but not enforced (no 0x93); inbound QoS 2 dedup grows to 65 535 entries | I | no |
| MQ-P0-bound-26 | note | `adapter_tcp.go:81-84`; `pump.go:183` | `TopicAliasMaximum` has no documented memory bound: up to 65 535 aliases × 65 535-byte topics (≈ 4 GiB) if a caller sets the maximum | I | no |
| MQ-P0-conc-20 | note | `pump.go:595-598`; `client.go:115-125` | A blocked handler surfaces as `mqtt.tcp.ping_timeout`, which blames the network; a never-returning handler leaks one goroutine per reconnect | I | no |
| MQ-P0-data-21 | note | `client.go:103-126`; `client.go:62-101` | The handler contract does not say which `Message` fields are peer-controlled, how large they can be, or that disallowed code points pass | M (read) | no |
| MQ-P0-leak-21 | note | `adapter_tcp.go:48-118` | `TCPConfig` prints `Password` under `%v` / `slog.Any`; no `LogValue`/`String` redaction | I | no |
| MQ-P0-api-20 | note | `adapter_tcp.go:380`, `:1031-1039`; `review_round3_test.go:370` | Userinfo in `BrokerURL` is accepted and silently not used: the client connects anonymously | M (test reads so) | no |
| MQ-P0-tls-21 | note | `adapter_tcp.go:530-533`, `:1261-1273` | `InsecureSkipVerify` leaves no trace in the library's connect log | I | no |
| MQ-P0-sup-22 | note | `release-on-tag.yml:23-27`, `:72` | Release checkout persists the write token; `softprops/action-gh-release` behind `# v3` | M | no |
| MQ-P0-sup-23 | note | `ci.yml:21-23`; `codeql.yml:20-22` | `cancel-in-progress` on `main` pushes; no `timeout-minutes` | M | no |
| MQ-P0-sup-24 | note | `dependabot.yml:11-12`, `:32-33`; `dependabot-auto-merge.yml:22-24` | `reviewers` instead of `CODEOWNERS`; no `github.repository` guard on the auto-merge job | M | no |
| MQ-P0-sup-25 | note | `codeql.yml:33-36` | Go cache on in the job holding `security-events: write` | M | no |
| MQ-P0-doc-20 | note | `README.md` (no section); no `SECURITY.md` | No security statement: trust model, plaintext `tcp://`, what a broker and a publisher can do, the handler contract against hostile data, reporting through private vulnerability reporting (enabled, M) | M | no |

Counts: medium 1, low 12, note 13 (26). Held at the time: 8; published
now: 7; the eighth (MQ-P0-peer-21) published with phase 2.

### Details, preconditions, fixes and standing guards

**MQ-P0-bound-20 — medium, held until the fix, published.** Attack: a client allowed to publish on
any topic the consumer subscribes to publishes a retained message larger
than the consumer's `MaximumPacketSize` (1 MiB default); on a 3.1.1 link
the broker forwards it, the client drops the link, reconnects,
resubscribes, receives it again. Preconditions: `ProtocolVersion =
ProtocolV311` (openccu-loom opt-in, go-zendure2mqtt's cloud link), broker
message size limit above the client cap (Mosquitto's default is the
protocol maximum, I), publish rights on a subscribed topic. Fix: on a
frame above the cap, read and discard the body instead of failing the
link (`io.CopyN(io.Discard, r, length)` after parsing only the topic and,
for QoS>0, the packet identifier from the first bytes; acknowledge it so
the broker does not redeliver), count and warn once per frame without the
topic. On v5 keep the teardown but with DISCONNECT 0x95 (peer-20). Guard:
a mock-broker test per dialect — v3.1.1 oversize QoS 0/1/2 retained is
skipped, acknowledged, and the link stays up; v5 oversize yields 0x95 —
plus a client fuzz case (the phase-0 client fuzz target) with an oversize
length prefix.

**MQ-P0-bound-21 — low, held until the fix, published.** Attack: R4 publishes a 1 MiB message of
empty User Properties; each delivery costs ~35 MB of garbage and ~70 ms on
the read loop (more on ARM, I), at the publisher's bandwidth. Fix: a
decoder limit on repeatable properties (e.g. `MaxUserProperties`, default
a few hundred, a violation → 0x81 or, better, drop the excess and keep
the message), pre-size the slice from a first counting pass, and cap
Subscription Identifiers per PUBLISH (the client can never have more than
it registered: `len(c.subs)`). Guard: a benchmark-style test with
`testing.AllocsPerRun` / `AllocedBytesPerOp` asserting bytes allocated ≤
k × frame size for the three shapes above, in `make check`.

**MQ-P0-bound-22 — low, held until the fix, published.** Attack: R4 publishes a 65 535-byte topic of
32 768 levels under a `#` filter the consumer holds. Fix: match level by
level with `strings.Cut` (or index walking) instead of `strings.Split`,
zero allocations. Guard: `testing.AllocsPerRun(…, MatchTopic) == 0` for a
deep topic, plus the existing matcher tables unchanged.

**MQ-P0-bound-23 — low, held until the fix, published.** Attack: a broker or an on-path attacker
streams PUBRECs/PUBACKs/SUBACKs for unknown identifiers. Fix: count these
per kind and log at most one warn per interval (first occurrence plus a
periodic summary with the count); optionally treat a sustained storm as a
protocol error. Guard: a mock-broker test sending 10 000 unknown PUBRECs
asserting ≤ N log lines and every PUBREL still sent.

**MQ-P0-data-20 — low.** Attack: a broker returns a Reason String with CR,
LF or ESC; a consumer that logs `err` with `%v` into a line-oriented sink
gets forged lines or terminal escapes. Fix: keep `ReasonError.Reason` raw
(the caller may want it) but render it in `Error()` with `%q` or with
control characters escaped, and truncate in `Error()` to a few hundred
bytes. Guard: a table test on `ReasonError.Error()` with control
characters and a 64 KiB reason. API-visible (error text) → `CHANGELOG.md`.

**MQ-P0-data-22 — low, held until the fix, published.** Attack: a broker (or R3 on `tcp://`) stamps
a PUBLISH on topic `x/y` with the identifier of the subscription to
`bridge/+/set`; the command handler receives a topic outside its filter,
and a handler that indexes the split topic by the filter's shape reads
wrong data or panics (data-23). Fix: in the identifier branch also require
`MatchTopic(filter, topic)`; a mismatch is dropped and counted like an
unknown identifier. Guard: a dispatch test with a stamped PUBLISH whose
topic does not match the stamped filter.

**MQ-P0-data-23 — low, held until the fix, published.** Attack: R4 sends a payload that makes a
consumer handler panic; the process exits. Fix (owner choice): (a)
`recover` around each handler call in `dispatch`, log `mqtt.handler_panic`
with the stack (no topic), continue, ack as usual; (b) document that a
panicking handler kills the process and leave it to the consumers.
Recommended (a), as `net/http` does for its handlers. Guard: a test whose
handler panics on the first message and still receives the second.

**MQ-P0-leak-20 — low.** Attack: none by a peer; the operator's own
mistake (`tcp://user:pass@host%`) puts the password into every retry log
line. Fix: on a parse error return a message without the raw URL
(`errors.New("mqtt/tcp: bad broker url")` wrapping `err.Err`, the inner
error of `*url.Error`). Guard: a test with a malformed userinfo URL
asserting the password is absent from `err.Error()` and from the
`ConnectWithRetry` log.

**MQ-P0-tls-20 — low.** Attack: R3 on the LAN reads the CONNECT password of
every bridge configured for `tcp://`. Fix: one warn per `Connect` (or per
process) `mqtt.tcp.plaintext_credentials` when `Password != ""` on a
non-TLS scheme, without the value; documented in the security section
(doc-20). Guard: a log-capture test beside `TestTLSConfigIgnoredWarnsOnPlainScheme`.

**MQ-P0-peer-21 — low (held until phase 2).** Attack: R4 publishes a retained message with a
User Property holding an ill-formed UTF-8 sequence; a non-validating broker
forwards it; this client closes with 0x81 on each delivery. Fix: none in
the codec (the close is mandated by [MQTT-1.5.4-1]); phase 2 X2 measures
Mosquitto 2 and EMQX 5.8 in the e2e harness. If either forwards it, the
owner decides between documenting the dependency on a validating broker
and a tolerant mode that drops the offending PUBLISH (acknowledging QoS>0)
instead of closing, which §5.4.9.3 remedy 2 describes for disallowed code
points. Guard: an e2e test per broker publishing raw ill-formed UTF-8 in a
User Property.
Phase 2 outcome: EMQX 5.8 forwards it, Mosquitto 2 refuses it at the
publisher; the close is a SHOULD for a client (§4.13.1), so the tolerant
mode was taken (decisions 36, 37): MQ-P2-peer-50.

**MQ-P0-sup-20 — low.** Fix: dismiss #2 with the #1 comment and stop the
recurrence — log the DISCONNECT reason as `slog.Int("reason_code", …)`
plus the name from a constant table selected by `switch`, or add a CodeQL
config (`.github/codeql/codeql-config.yml`) with a `query-filters` exclude
scoped to this query and a comment, so the next line move does not reopen
it. Guard: a scheduled or PR step that fails on any open code-scanning
alert (`gh api …/code-scanning/alerts?state=open`), or the owner's routine.

**MQ-P0-sup-21 — low.** Fix: trigger on `tags: ['v*']` and fail the job
unless `git merge-base --is-ancestor "$GITHUB_SHA" origin/main`. Settings
are already right for `v*`. Guard: the ancestry step itself.

**MQ-P0-test-20 — low.** Fix: images by digest (`eclipse-mosquitto:2@sha256:…`,
`emqx/emqx:5.8@sha256:…`, bumped by hand or Dependabot `docker` ecosystem on
a compose file); publish on `127.0.0.1:` only; keep `server.key` 0600 and
give the container access by `--user "$(id -u):$(id -g)"` or a copy step;
write passwd as the invoking user. Guard: a `make e2e-up` lint step that
greps the Makefile for `-p 127.0.0.1:` and `@sha256:`.

**MQ-P0-peer-20 — note.** Fix: distinguish `ErrFrameTooLarge` and
`ErrMalformedPacket` from I/O errors in `readLoop` and call `protocolError`
with 0x95 / 0x81 on v5. Guard: two mock-broker tests reading the
DISCONNECT reason.

**MQ-P0-bound-25 — note.** Fix: count inbound unacknowledged QoS>0 (always
≤ 1 with inline dispatch except for QoS 2 awaiting PUBREL) and close with
0x93 above the advertised maximum; this also bounds the dedup set. Guard: a
mock-broker test sending ReceiveMaximum + 1 QoS 2 PUBLISHes without PUBREL.

**MQ-P0-bound-26 — note.** Fix: document the bound on `TopicAliasMaximum`
(memory ≈ maximum × longest topic) and recommend small values; or cap the
total alias bytes. Guard: doc only, or a test of the cap.

**MQ-P0-conc-20 — note.** Fix: track "dispatch in progress since" in an
atomic; when the watchdog fires during a dispatch, log
`mqtt.tcp.handler_blocked` with the duration instead of `ping_timeout`.
Guard: a test with a handler that blocks past two ping intervals asserting
the new log key.

**MQ-P0-data-21 — note.** Fix: extend the `MessageHandler`/`Message` docs:
every field is set by the publisher or the broker, sizes up to the frame
cap, control characters possible, log with `%q` or a structured logger.
Guard: phase 3 doc review.

**MQ-P0-leak-21 — note.** Fix: `func (c TCPConfig) LogValue() slog.Value`
and `String()`/`GoString()` that print `Password` as `xxxxx` when set and
`BrokerURL` redacted. Guard: a test formatting a config with `%v`, `%+v`,
`%#v` and `slog.Any`.

**MQ-P0-api-20 — note.** Fix (owner choice): reject userinfo in `BrokerURL`
with an error naming the fields to use, or take it as Username/Password
when those are empty. Recommended: reject (one source of truth). API break
for any caller relying on the silent ignore → break ledger.

**MQ-P0-tls-21 — note.** Fix: add `slog.Bool("tls_verify", …)` to
`mqtt.tcp.connected` when the scheme is TLS. Guard: log-capture test.

**MQ-P0-sup-22 — note.** Fix: `persist-credentials: false`; replace
`softprops/action-gh-release` by `gh release create` (go-ha-catalog's move),
then drop it from the allow-list.

**MQ-P0-sup-23 — note.** Fix: `cancel-in-progress: ${{ github.event_name ==
'pull_request' }}`; `timeout-minutes` per job.

**MQ-P0-sup-24 — note.** Fix: `.github/CODEOWNERS` with `* @SukramJ`, drop
`reviewers:`; add `github.repository == 'SukramJ/go-mqtt'` to the auto-merge
`if:`.

**MQ-P0-sup-25 — note.** Fix: `cache: false` in `codeql.yml:36`.

**MQ-P0-doc-20 — note.** Fix: a README "Security" section and a short
`SECURITY.md`: decision 6 in one paragraph, `tcp://` is plaintext
(credentials included), what the client validates and what it passes
through (data-21), the frame cap and the v3.1.1 caveat (bound-20), report
via private vulnerability reporting. Held wording rule applies until the
held fixes merge.

## Not findings (checked, holds)

- Frame cap, varint, UTF-8, U+0000, wildcard topic, alias bounds, decode
  errors fatal with 0x81, unknown identifiers answered, ack classes,
  generation-checked releases, CONNACK limits and Session Present
  (Surface 1, with tests cited there).
- No peer-supplied text in any library log line; codec errors are fixed
  text and numbers (Surface 4).
- TLS defaults: verification on, TLS 1.2 floor, ServerName filled, CA
  bundle strict, insecure + CA refused (Surface 4, tests cited).
- Server Reference ignored, so no redirect storm; reconnect backoff and
  flap damping hold (Surface 5).
- Consumers hand slow work off the read loop at the sites read
  (Surface 3).
- Workflows least-privilege at workflow level, every action SHA-pinned,
  SHA pinning required, actions allow-list, `enforce_admins`, required
  checks pinned to app 15368, `v*` tag ruleset, immutable releases
  (Surface 6, M). Note for the plan's facts: "reviews required" reads as
  a required pull request with **0** approvals (M).
- `test_mock_broker.go` is reachable from no exported identifier; it adds
  `testing` to the build but no listener a consumer can start (phase 3
  reads the package cut).

## Consumer issues (decision 23; issues in those repositories, no fix here)

| Repository | Issue | Sev | M/I |
| --- | --- | --- | --- |
| go-homeconnect2mqtt | Each `online` on the Home Assistant birth topic starts a goroutine (`internal/bridge/command.go:207-215`) that parks on `republishMu` while a pass runs (`internal/bridge/bridge.go:340-345`); a publisher flooding the birth topic queues unbounded goroutines for the length of a pass | low | I |
| go-zendure2mqtt | The cloud link is pinned to MQTT 3.1.1 (`internal/zendure/cloud/source.go:204`) against a third-party broker: exposed to MQ-P0-bound-20 until the lift; lift-wave item, not a defect | note | I |
| openccu-loom | `north.mqtt.protocol_version: "3.1.1"` (`cmd/openccu-loom/daemon_north.go:512-513`) exposes the north link to MQ-P0-bound-20; operator docs should say so after the fix | note | I |
| go-keba2mqtt | `MQTTBrokerURL` formats `scheme://host:port` without `net.JoinHostPort` (`internal/config/config.go:159-172`): an IPv6 literal in `MQTT_SERVER` yields an unparsable URL (functional, not security) | note | I |
| go-mtec2mqtt | Same `MQTTBrokerURL` pattern as go-keba2mqtt (`internal/config/config.go:250-262`) | note | I |

## Candidate owner questions (recommendation first)

1. **Oversized inbound frames on 3.1.1** (bound-20): (a, recommended) skip
   and acknowledge, keep the link; (b) keep the teardown, document it and
   raise the v3.1.1 default cap.
2. **Handler panics** (data-23): (a, recommended) recover, log, continue;
   (b) document that a panic kills the process.
3. **Property-count limits** (bound-21): (a, recommended) a fixed internal
   limit with excess dropped and counted; (b) a `TCPConfig` field; (c)
   pre-sizing only.
4. **Userinfo in `BrokerURL`** (api-20, leak-20): (a, recommended) reject
   with a clear error (break ledger); (b) use it when Username/Password are
   empty; (c) keep ignoring, redact the parse error only.
