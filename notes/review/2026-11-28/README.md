# Whole-codebase review, November 2026

Owner decision 2026-11-28: the five libraries under `sukramj.dev`
(go-ha-catalog, go-modbus, go-mqtt, go-hamqtt, go-hamapping) get a review
modelled on go-fabric's Review II (`go-fabric/notes/review/2026-11-13/`) as
go-fabric-ui and go-ha2fabric adapted it. Goal: every weakness found and
eliminated, over every aspect. This repository is the third, after
go-ha-catalog and go-modbus and before go-hamqtt and go-hamapping
(decision 2, bottom-up).

go-mqtt is the MQTT 5.0 and 3.1.1 client every bridge of the family talks
through: a dual-version wire codec (`protocol/`), a TCP/TLS client with QoS
0/1/2, session resumption and flow control (`adapter_tcp.go`, `pump.go`,
`publish.go`, `session.go`), a reconnect loop (`lifecycle.go`) and a
circuit breaker (`breaker.go`). No dependency outside the standard library,
tests included (`go.mod` has no `require` block). Its peer is the broker:
every byte the client reads comes from it, and through it from whoever
publishes on a subscribed topic (decision 6). The weight of this review is
that read path, the session state it drives, and the API eight consumers pin.

This file is the plan. It holds no finding. Every statement about the code
carries a `file:line` read at the baseline; every size is measured or says
it is an estimate. Written 2026-11-29, while go-ha-catalog and go-modbus run
their phase 2.

## Pins and baseline

| Pin | Value | Source |
| --- | --- | --- |
| Baseline HEAD | `d250ed2b7bc023a8dd6af3db86fc37de3a1da05b` (origin/main after #40, 2026-11-29) | `git rev-parse origin/main` after `git fetch` |
| Review branch | `review/p0`, worktree `../go-mqtt-review` | — |
| Version | `v1.8.0` (latest tag; `CHANGELOG.md:8`, "Unreleased" empty at `:6`) | `git describe --tags` |
| Module | `sukramj.dev/go-mqtt`, no `/v2` (`go.mod:1`); repository `github.com/SukramJ/go-mqtt` | `go.mod`, `git remote` |
| Go | `1.27.4` (`go.mod:3`; `ci.yml:26`, `codeql.yml:25`) | — |
| Specifications | OASIS MQTT Version 5.0 (`mqtt-v5.0-os`) and 3.1.1 (`mqtt-v3.1.1-os`), the two `CLAUDE.md` names (`CLAUDE.md`, "Which model does which work") | fetched once in phase 0 into the session scratchpad, SHA-256 recorded in `phase-0-evidence.md` |
| e2e brokers | `eclipse-mosquitto:2`, `emqx/emqx:5.8`, tags not digests (`Makefile:145`, `:151`, `:154`) | — |
| Consumers | eight, all at `v1.8.0` on `origin/main`: go-hamqtt (`go.mod:7`), go-mtec2mqtt (`:12`), go-keba2mqtt (`:12`), go-homeconnect2mqtt (`:12`), go-daikin2mqtt (`:11`), go-zendure2mqtt (`:11`), go-unifi2mqtt (`:11`), openccu-loom (`:62`). go-hamapping, go-ha2fabric and go-fabric-server do not require it | `git show origin/main:go.mod` in each sibling checkout |

Reviewers read the specifications from the pinned copies and the consumers
as `git archive origin/main` exports, never a sibling checkout's working
tree.

## Owner decisions

`decisions.md` carries them: rows 1–20 are the family decisions of
2026-11-28 and 2026-11-29, copied verbatim from go-ha-catalog; its section
"Reading for go-mqtt" says which rows bind here and how.

| Decision | Choice |
| --- | --- |
| Cut | **Five phases** (decision 1): 0 basis with threat model and fuzz, 1 package pass, 2 flows and adversarial, 3 architecture, tests, docs and supply chain, 4 convergence |
| Order | After go-ha-catalog and go-modbus, before go-hamqtt and go-hamapping (decision 2): go-hamqtt's review reads against this repository's new tag |
| Releases | **One tag at the end** (decision 3); then one consumer lift wave |
| API | **Breaks allowed** (decision 4), each with a `CHANGELOG.md` line and a `MIGRATION.md` note; a break means a `/v2` module, and v1 is then frozen (decision 8). When the cut is decided is open question 1 |
| Trust | **The caller trusted, the peer not** (decision 6): the consuming code and its `TCPConfig` are trusted; the broker, the network between, and anything that arrives on a subscribed topic are not |
| Process | As go-ha2fabric (decision 7): Opus for every role, at most five agents per phase for review and verification, at most two implementers, no sub-agents in implementer briefs, one fresh session per phase, one fix pull request per phase, open security items held back, owner questions as a wizard. This repository's `CLAUDE.md` is stricter in two places (section "Method per phase") |
| Supply-chain settings | Already applied here in the family sweep (decisions 9, 10, 19): the Dependabot gate (#40), the required checks, `enforce_admins`, the `release tags` ruleset, SHA pinning, the actions allow-list, immutable releases. Phase 0 reads them back as evidence, it does not redo them |

## What is in this directory, and what is not

The plan (this file), the owner's decisions (`decisions.md`), the threat
model (`threat-model.md`, phase 0), the dispositions of every finding
(`phase-<N>-register.md`) and the working reports
(`phase-<N>-<unit>.md`). Inventories go to
`notes/reads/read-review-p<N>-<unit>.md`.

A report that mentions a security item still open is not committed until the
pull request that fixes it; the register then says how many rows are held
back. Meanwhile held files live in `held/` of the review worktree, untracked
and listed in `.git/info/exclude` of the main checkout (present, line 7).
Commit subjects, `CHANGELOG.md` and `MIGRATION.md` describe a held fix by its
behaviour, never by the attack (go-modbus phase-1 pre-merge read).

## The tree the phases are sized from

Measured at the baseline with `git ls-files | xargs wc -l`: 93 tracked files,
25 969 lines.

| Area | Files | Lines | Read by |
| --- | --- | --- | --- |
| `protocol/` codec (`wire.go` 411, `properties.go` 705, `publish.go` 300, `subscribe.go` 319, `connect.go` 205, `control.go` 141, `topic.go` 218, `reason.go` 151, `doc.go` 92, `errors.go` 43, `version.go` 35) | 11 | 2 620 | phase 1 P |
| Client read path and connection (`pump.go` 622, `adapter_tcp.go` 1 285, `tls_config.go` 116) | 3 | 2 023 | phase 1 S |
| Caller-facing API and state (`client.go` 208, `options.go` 243, `errors.go` 63, `publish.go` 428, `session.go` 391, `lifecycle.go` 457, `breaker.go` 426) | 7 | 2 216 | phase 1 G |
| `test_mock_broker.go` (the scripted broker; a non-`_test.go` file of package `mqtt`) | 1 | 1 334 | phase 3 (tests); phase 1 G for what it adds to the library's build |
| Root tests (`*_test.go`, incl. `review_round1`–`4`) | 25 | 8 863 | phase 3; phase 1 reads the tests of its unit |
| `protocol/` tests (incl. `fuzz_test.go` 455, `review_round1`/`4`) and fuzz corpus | 12 + 2 | 4 088 + 6 | phase 3; phase 1 P reads them |
| `e2e/` (scenarios 1 429, `gencert/main.go` 262, `testdata/mosquitto.conf` 37) | 9 | 1 728 | phase 2 (flows), phase 3 (tests, `gencert`) |
| `README.md`, `CHANGELOG.md`, `MIGRATION.md`, `CLAUDE.md`, `AI_POLICY.md`, `.claude/agents/*`, `.claude/settings.json` | 10 | 2 165 | phase 3 |
| `.github/workflows/` (4: 296), `dependabot.yml`, `Makefile`, `.golangci.yaml`, `.githooks/pre-commit`, `.gitignore`, `FUNDING.yml`, `SPONSORING.md` | 11 | 902 | phase 3 |

Hand-written production code is 6 859 lines (root 4 239, `protocol` 2 620);
tests are 12 951 lines, about twice that.

Facts the cut rests on, read at the baseline:

- **Read path.** `readLoop` (`pump.go:28`) reads one frame at a time with
  `protocol.ReadFrame` (`protocol/wire.go:155`), which refuses a frame above
  the cap before it allocates the body (`wire.go:171`); the cap is
  `TCPConfig.MaximumPacketSize`, 1 MiB by default (`adapter_tcp.go:27`,
  `:316-318`). `handleFrame` (`pump.go:72`) dispatches to PUBLISH, the four
  acks, SUBACK/UNSUBACK, DISCONNECT and AUTH handlers (`pump.go:120-412`).
  Every decoder walks the bounds-checked `cursor` (`wire.go:318-378`); the
  decoders are `DecodeConnack` (`connect.go:150`), `DecodePublish`
  (`publish.go:93`), `DecodeAck` (`:252`), `DecodeSuback`
  (`subscribe.go:167`), `DecodeUnsuback` (`:277`), `DecodeDisconnect`
  (`control.go:65`), `DecodeAuth` (`:116`).
- **Peer-driven state.** Inbound topic aliases live per link
  (`pump.go:166-183`), bounded by `TCPConfig.TopicAliasMaximum`
  (`adapter_tcp.go:84`); inbound QoS 2 state and PUBREL (`pump.go:191-245`);
  ack matching by packet identifier (`pump.go:252-390`); the keep-alive
  watchdog, two unanswered PINGREQs (`pump.go:21`, `:582-620`); the broker's
  Receive Maximum sizes the send quota (`adapter_tcp.go:593-601`,
  `session.go:276-391`).
- **Handlers inline.** `dispatch` copies the matching handlers under
  `subsMu` and calls them on the read loop's goroutine (`pump.go:483-533`);
  the contract is on `MessageHandler` (`client.go:115-121`). Peer text is
  logged in places (`pump.go:34`, `:60`, `:129`, `:399`); the topic is
  deliberately not (`pump.go:516-528`).
- **Credentials and TLS.** `TCPConfig.Password` (`adapter_tcp.go:58-60`)
  goes into CONNECT (`:1037`); `NewClientTLSConfig` takes the server name as
  a parameter and sets TLS 1.2 as the floor (`tls_config.go:35-40`);
  `NewClientTLSConfigWithCA` replaces the system roots (`:71-89`).
- **Locks.** The documented order `connMu → quota.mu → ids.mu → store.mu →
  waitersMu → link.sendMu`, `subsMu` independent
  (`adapter_tcp.go:239-258`); identifier and quota releases are
  generation-checked (`session.go:203-257`, `:295-369`).
- **Mock broker in the library.** `test_mock_broker.go` is package `mqtt`,
  not a `_test.go` file, and imports `testing` (`:4`, `:33`, `:121`); its
  comment calls it unexported and outside the API (`:14-17`).
- **Fuzz.** Five targets, all in `protocol` (`fuzz_test.go:104`, `:228`,
  `:255`, `:338`, `:390`); `make fuzz-smoke` lists targets in `./protocol`
  only (`Makefile:99-104`). No target drives the client's state machine.
- **Gates.** `make check` is vet, gofumpt, golangci-lint and race tests with
  a 60 s timeout (`Makefile:56-58`, `:93-94`); CI runs the tests with 120 s
  (`ci.yml:82`). `cover-check` (`Makefile:113-130`) and `vuln`
  (`Makefile:85-87`, "CI does not run it yet" at `:33-34`) have no CI job
  (`ci.yml:39-121`), while `CLAUDE.md:261-262` says they all run in CI.
- **CI shape.** Test matrix ubuntu, macOS, Windows (`ci.yml:65-82`);
  `cache: true` in every `setup-go` step (`ci.yml:48`, `:77`, `:92`, `:104`;
  `codeql.yml:36`); `go-version` from an env value, not `go.mod`
  (`ci.yml:26`); concurrency cancels in-progress runs on every ref
  (`ci.yml:21-23`); no `timeout-minutes`. No `.gitattributes`.
- **Release.** `release-on-tag.yml` runs on any tag (`:3-6`) with
  `contents: write` (`:8-9`), extracts the `CHANGELOG.md` section (`:43-61`)
  and creates the release with `softprops/action-gh-release` (`:71-80`);
  no check that the tagged commit is on `main`.
- **Repository settings** (measured with `gh api`, 2026-11-29): required
  checks `lint`, `test (ubuntu-latest)`, `test (macos-latest)`,
  `test (windows-latest)`, `fuzz-smoke`, `e2e`, `codeql (go)`, strict,
  `enforce_admins` on, reviews required; ruleset `release tags` active;
  `allowed_actions: selected`, `sha_pinning_required: true`; immutable
  releases on.
- **Flakes in CI** (measured from the run history): `TestOnStateChangeChainUnderConcurrency`
  (`review_round4_test.go:1341`) failed on `test (windows-latest)` three
  times with "only 1 transitions observed" (`:1376`): runs 38032457212
  (2026-10-10), 40466333336 (2026-10-27), 46228920174 attempt 1
  (2026-11-29, the baseline's own merge). `TestFlowControlCapsInFlightAndDrains`
  failed once on macOS (`adapter_integration_test.go:396`, run 40558505996,
  2026-10-27). `test (windows-latest)` is a required check, so the flake
  blocks merges.
- **Consumers' reach into `protocol`.** One production call site among the
  eight: go-hamqtt `publisher/command.go` (`protocol.ValidateTopicFilter`);
  the other uses (go-hamqtt, go-homeconnect2mqtt, go-zendure2mqtt,
  go-unifi2mqtt) are in tests. Measured with `git grep` on `origin/main`.
- **Citations.** 230 specification references (`§x.y` or `[MQTT-x.y.z-n]`,
  60 of the latter) in 33 tracked files.
- **A `/v2` path.** The vanity host answers `sukramj.dev/go-mqtt/v2?go-get=1`
  with HTTP 404 and a body carrying the `sukramj.dev/go-mqtt` `go-import`
  line (measured 2026-11-29). Whether the `go` command resolves a `/v2`
  module through it is proven before any `/v2` tag (phase 4).

Carried in from the sibling reviews, each checked here in phase 0 or 3 and
recorded with its outcome (not findings until a reviewer reads them at this
baseline): go-modbus MB-P1-sup-52 (concurrency per event, `timeout-minutes`),
-sup-53 (`go-version-file`), -sup-55 (`CODEOWNERS` instead of Dependabot
`reviewers`, here `dependabot.yml:11-12`, `:32-33`), -sup-56 (release
only from a commit on `main`), -sup-50 (`fuzz-smoke` fails on an empty
target list), -test-55 (sentinel-error guard); go-ha-catalog CR-P1-sup-03
(the Go cache in jobs that hold a write token) and the move from
`softprops/action-gh-release` to `gh`. The lessons of the catalog/modbus run
in `decisions.md`, section "Lessons carried in", apply to every fix wave.

## Phases

| Phase | Content |
| --- | --- |
| 0 Basis | Pin the baseline (above). Mechanical evidence, each with HEAD and a summary line, run by the coordinator (`CLAUDE.md:508` forbids a sub-agent `make check`, `cover-check` and `fuzz-smoke`): `make check`, `make cover-check`, `make test-cover` plus an error-path reading, `make fuzz-smoke`, `make vuln`, `GOARCH=386 go test ./...`, `make e2e-up test-e2e e2e-down` where the machine's Docker allows (else the CI `e2e` job of the baseline as evidence, said so), a stress run `go test -race -count=50 -run '<the timing tests>'` per package pinned to its core share. **The Windows flake** `TestOnStateChangeChainUnderConcurrency` is reproduced or explained (`GOMAXPROCS=1`, `-cpu 1,2`), fixed and guarded in phase 0, with the other test helpers that read state after starting a racing goroutine (go-modbus lesson). Fuzz: new standing targets for the client's read path against a hostile byte stream (the `link` behind `readLoop`, the alias table, the inbound QoS 2 state), and `make fuzz-smoke` walking every package that has a target. The specifications fetched and pinned. The threat model, new (`threat-model.md`): the broker and a network attacker on `tcp://` (decision 6), anyone publishing on a subscribed topic, TLS and the credentials in CONNECT, peer data into handlers and logs, resource bounds a peer can push, the e2e harness (images, `gencert` keys), workflows, Dependabot, release, repository settings |
| 1 Package pass | Every hand-written Go file, unit by unit (table below) |
| 2 Flows and adversarial | End to end: connect and CONNACK negotiation, publish at QoS 0/1/2 with flow control, subscribe and dispatch, session resumption and replay, keep-alive and half-open, reconnect through `Lifecycle`, the breaker over a reconnecting client, shutdown. Attacker roles, each exploit written as a failing test against the mock broker's raw injection or the fuzz harness |
| 3 Architecture, tests, docs, supply chain | The package cut (root vs `protocol`, `test_mock_broker.go` in the build, what `protocol` exports and who uses it); test quality, flakes on the three OSes, the coverage gate, the e2e harness; every behavioural claim in `README.md`, `CHANGELOG.md`, `MIGRATION.md`, `CLAUDE.md`, `protocol/doc.go` and the doc comments; every specification citation; workflows, Dependabot, release, hooks, lint config, settings by `gh api` |
| 4 Convergence | A full-cut run over the HEAD of the day with the delta since the last phase, repeated until one yields no new high or medium; then the `/v2` decision's last step if one is due (module path, `MIGRATION.md`, the vanity host proven), and the release (decision 3) |

### Phase 1 units

Three reviewers and one verifier. The peer-facing code is cut into the codec
and the client's read path so that each is read whole.

| Unit | Files | Lines | Model |
| --- | --- | --- | --- |
| P, the codec | `protocol/*` (encode and decode, `propertySpec`, topic matching and validation, reason codes) against both specifications, with its tests and fuzz targets | 2 620 | Opus |
| S, the read path and the connection | `pump.go`, `adapter_tcp.go` (dial, CONNECT/CONNACK, session establishment and replay, `writeFrame`, waiters, teardown), `tls_config.go`; credentials and peer data in logs and errors | 2 023 | Opus |
| G, the API and the caller-side state | `client.go`, `options.go`, `errors.go`, `publish.go`, `session.go`, `lifecycle.go`, `breaker.go`; the consumers' call sites as the API's measure (open question 3); what `test_mock_broker.go` adds to the library's build | 2 216 | Opus |
| verifier | every high and medium; a sample of the lows (about one in five per unit, at least two) | — | Opus |

### Phase 2 units

| Unit | Content | Model |
| --- | --- | --- |
| X1 the hostile broker | A broker or a man in the middle on `tcp://` that sends malformed, oversized, reordered or unsolicited frames; lies in CONNACK (Receive Maximum, Maximum Packet Size, Server Keep Alive, Session Present, Maximum QoS); alias abuse; PUBREL and ack storms for unknown or reused identifiers; DISCONNECT and AUTH at any point; a broker that stops reading | Opus |
| X2 hostile topic data | Whatever a publisher on a subscribed topic controls: topic, payload, user properties, content type, response topic, correlation data, subscription identifiers, retained replay, `$`-topics and `$share` against `MatchTopic`; lengths and counts up to the frame cap; what reaches the handler, the logs and the error strings | Opus |
| X3 life cycle and flows | Connect/Disconnect races, reconnect under load, session replay order, generation checks across a reconnect, quota and identifier exhaustion, the breaker's state machine with callbacks, `Lifecycle.Stop`, goroutine and timer leaks; the timing-dependent tests as a class | Opus |
| verifier | as phase 1 | Opus |

### Phase 3 units

| Unit | Content | Model |
| --- | --- | --- |
| arch and tests | The package cut and the exported surface; `test_mock_broker.go`; tests that assert nothing, missing negative cases, the mock against the specifications, `review_round*` regressions still pinning what they claim, coverage gate, fuzz corpus, e2e harness and `gencert`, flakes on three OSes | Opus |
| docs and supply | Every behavioural claim in the docs and doc comments against the code; `MIGRATION.md`; workflows (permissions, pins, `pull_request_target`, caches, timeouts), Dependabot, release, hooks, `.golangci.yaml`, `Makefile` against CI, repository settings | Opus |
| cite | Every specification citation; the coordinator's script lists them and checks each section or conformance statement exists in the pinned text; the reviewer reads each that is the reason for behaviour, each doubtful one and a sample | Opus |
| verifier | as phase 1 | Opus |

## Aspects

The peer's bytes (decode, bounds, never panic) · protocol state against the
specifications (QoS handshakes, session, flow control, aliases, keep-alive)
· peer data into handlers, logs and errors · credentials and TLS ·
concurrency and life cycle (locks, generations, goroutines, timers) ·
resource bounds a peer can push · error paths (fail open, swallowed errors,
wrong sentinel) · API and the consumers' needs · tests and guards, flakes on
three OSes · supply chain and release · docs and citations against code.

## Method per phase

As go-ha2fabric's plan, "Method per phase": map (script, a map never a
citation) → review (findings into `phase-<N>-<unit>.md`: ID, severity,
`file:line`, claim, reference line, proposed fix; measured and inferred
apart) → verify (one verifier; highs and mediums re-read and refuted or
confirmed; a low or note verified by its fix's red regression test, plus a
sample) → fix (branch `review/p<N>`, red test first, one standing guard per
defect class, `make check` and the CI-only gates (`cover-check`,
`fuzz-smoke`, `test-e2e` where it runs) before the pull request, one pull
request per phase). Every API break gets its `CHANGELOG.md` line and
`MIGRATION.md` note in the commit that makes it and an entry in the break
ledger of the phase register (open question 1). Repository settings changes
go to the owner as exact `gh api` calls before they run. Decisions go to the
owner as a wizard, the recommendation first.

This repository's `CLAUDE.md` is stricter than decision 7 and wins: the
public API, the wire encoding, `tls_config.go` and credential handling are
implemented in the coordinating session, never by an agent
(`CLAUDE.md:476-479`); at most one Opus implementer at a time
(`CLAUDE.md:590`); no sub-agent runs `make check`, `cover-check`,
`fuzz-smoke` or a repo-wide lint (`CLAUDE.md:508-510`). Most fixes touch the
first list, so the fix waves here are mostly the coordinator's, with one
implementer on tests, the mock broker, the workflows' non-secret parts and
the docs.

Finding numbers per phase: phase 0 evidence 01–19, threat model 20–49,
verifier 50+; phase 1 P 01–49, S 50–99, G 100–149, verifier and pre-merge
read 150+; phase 2 X1 01–49, X2 50–99, X3 100–149, verifier 150+; phase 3
arch and tests 01–49, docs and supply 50–99, cite 100–149, verifier 150+;
phase 4 run `<r>` from `<r>01`.

## Agents per phase (estimates)

| Phase | Review and verification | Cut | Fix wave |
| --- | --- | --- | --- |
| 0 | 3 | 1 Opus evidence reading and fuzz targets (the gates run by the coordinator), 1 Opus threat model, 1 Opus verifier; inventory by script | ≤ 1 implementer beside the coordinator |
| 1 | 4 | P, S, G, verifier (Opus) | ≤ 1 |
| 2 | 4 | X1, X2, X3, verifier (Opus) | ≤ 1 |
| 3 | 4 | arch and tests, docs and supply, cite, verifier (Opus) | ≤ 1 |
| 4 | 3 per run | 1 peer side (P + S with the delta), 1 caller side (G + tests with the delta), 1 verifier (Opus) | ≤ 1 |

## Finding IDs

`MQ-P<N>-<theme>-<nn>`. Themes:

| Theme | Covers |
| --- | --- |
| `wire` | the codec: encode or decode against the specification, `propertySpec`, reason codes |
| `peer` | the client's reaction to a broker: CONNACK negotiation, acks, aliases, keep-alive, DISCONNECT, AUTH |
| `data` | peer data into handlers, `Message`, logs and error strings |
| `bound` | resource bounds: frame size, counts, maps, quotas, timeouts |
| `sess` | session state: QoS handshakes, store, replay, identifiers |
| `conc` | races, locks, goroutine and timer life cycle, the reconnect loop |
| `tls` | TLS configuration and the credentials |
| `leak` | a secret (password, CONNECT content) in a log, error or file |
| `err` | error paths: fail open, swallowed error, wrong sentinel |
| `api` | the exported surface, the package cut, the consumers' needs |
| `test` | tests, guards, flakes, the mock broker, the e2e harness |
| `sup` | workflows, Dependabot, release, hooks, settings |
| `doc` | docs against code |
| `cite` | a specification citation that does not hold |

Status: open / fixed (#PR) / struck (reason) / accepted (decision number,
and where it is documented) / upstream (issue elsewhere) / consumer (issue
or lift-wave item in a consumer, open question 3).

## Done

Every finding down to note has one of the closing statuses; every defect
class found has one standing guard in `make check` or a workflow; a
convergence run over the then-current HEAD yields no new high or medium;
held rows are published with the pull request that carries their fix; the
break ledger is empty or the `/v2` module is cut with `MIGRATION.md` and the
vanity host proven; the release is tagged (decision 3) and the consumer lift
wave is planned (go-hamqtt first, then the seven others).

## Open questions for the owner

1. **When is the `/v2` cut decided?** (a) **By findings, once** (recommended):
   breaks land in the phase pull requests on `main` under the v1 path, each
   with its `CHANGELOG.md` line, `MIGRATION.md` note and a row in the break
   ledger; no tag exists in between (decision 3), so no consumer sees them.
   At phase 4, a non-empty ledger means one commit moves the module to
   `sukramj.dev/go-mqtt/v2` and the release is `v2.0.0`; an empty one means
   `v1.9.0` and no freeze. Reason: a `/v2` without a break that earns it
   costs eight consumers an import rewrite for nothing, and the cut is one
   mechanical commit at the end either way. (b) Upfront: the path moves in
   phase 0 and every reviewer proposes the clean API freely; cheaper to read,
   but commits all eight consumers to `/v2` before a single break is
   confirmed.
2. **A high finding reachable from the broker before the end.**
   (a) **Hold to decision 3** (recommended): fixed in its phase, held until
   it merges, released with the one tag at the end; the owner is asked again
   only if a confirmed high lets a broker or publisher crash a consumer or
   read its credentials. (b) A `v1.8.x` patch from a branch for any confirmed
   high, outside decision 3.
3. **How far the review reads the eight consumers.** (a) **Call sites as
   evidence, defects as issues** (recommended, as ha2fabric decision 9):
   phase 1 G and phase 3 read how the consumers use go-mqtt to judge the API
   and the cost of a break; a defect found in a consumer becomes an issue
   there or an item of the lift wave, never a fix in this review. (b) API
   surface only, consumers not read. (c) Consumer misuse fixed in the
   consumers during the review; widens every phase beyond this repository.
