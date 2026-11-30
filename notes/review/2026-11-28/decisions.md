# Owner decisions, whole-codebase review

Each put as a wizard step with the recommendation first; the owner's choice
is the row. IDs are `MQ-…` (`README.md`, "Finding IDs"). Decisions of the
earlier family reviews are cited as "ha2fabric decision n"
(`go-ha2fabric/notes/review/2026-11-23/decisions.md`). Rows 1–20 are copied
verbatim from go-ha-catalog's `notes/review/2026-11-28/decisions.md`; the
`CR-…` and `MB-…` IDs in them are that repository's and go-modbus's.

## 2026-11-28, for the five libraries

The same rows stand in go-ha-catalog, go-modbus, go-mqtt, go-hamqtt and
go-hamapping. Two wizards of four questions; the owner took the
recommendation in seven of eight and chose otherwise in row 4.

| # | Subject | Decision |
| --- | --- | --- |
| 1 | Cut | **Staggered.** go-mqtt, go-hamqtt, go-hamapping: the adapted five phases of go-ha2fabric (0 basis with threat model and fuzz, 1 package pass, 2 flows and adversarial, 3 architecture, tests, docs and supply chain, 4 convergence). go-modbus and go-ha-catalog (each under 1 000 hand-written lines): **compact, three phases** (0 basis, 1 full pass including adversarial and supply chain, 2 convergence) |
| 2 | Order | **Bottom-up by dependency**: go-ha-catalog and go-modbus together, then go-mqtt, go-hamqtt, go-hamapping; fixes below are pinned before the libraries above are read |
| 3 | Releases | **One tag per repository at the end of its review.** Phase pull requests merge into main untagged; after a repository converges it is released, then one consumer lift wave (the bridges, openccu-loom, go-ha2fabric, the libraries above) |
| 4 | API breaks | **Allowed everywhere, go-mqtt included** (owner chose this over "v0 yes, go-mqtt no"): a clean API before compatibility; each break with a `CHANGELOG.md` line and a migration note; a break in go-mqtt means a `/v2` module (row 8) |
| 5 | The go-fabric-server audit (ha2fabric decision 55) | **After the five libraries**; go-ha2fabric and the server lift the new library versions in the consumer wave before the server is read |
| 6 | Trust in the threat models | **The caller trusted, the peer not**: the consuming code is trusted; everything from outside is not: the MQTT broker and its payloads (go-mqtt), the Modbus device or gateway (go-modbus), discovery payloads (go-hamqtt), Home Assistant entity data (go-hamapping); for go-ha-catalog the regeneration pipeline from Home Assistant's source is the supply-chain surface |
| 7 | Process | **As go-ha2fabric, unchanged**: every role Opus (owner rule of 2026-11-24 in place of Fable), at most five agents per phase for review and verification, at most two implementers, no sub-agents in implementer briefs, one fresh session per phase, one bundled fix pull request per phase (squash, auto-merge), open security items held back until their fix merges, owner questions as a wizard. go-ha-catalog and go-modbus run each phase in the same session, the cap counting both |
| 8 | go-mqtt v1 if a v2 is cut | **v1 frozen**: every consumer belongs to the owner and moves to v2 in the lift wave; v1 gets no further release, its README points to v2 |

## 2026-11-29, phase 0

Two wizards of four questions after the phase-0 verification (go-ha-catalog
and go-modbus together); the owner took the recommendation in seven of eight
and chose otherwise in row 16. Rows 9–10 stand family-wide; rows 11–14 concern
go-ha-catalog, row 15 go-modbus. The security rows they answer are held
(`held/phase-0-verify.md`) and are named here by ID only.

| # | Subject | Decision |
| --- | --- | --- |
| 9 | Dependabot auto-merge (CR-P0-sup-25, -26, -36; MB-P0-sup-20, -21) | **One sweep across the family**: gate on the pull request's author, auto-merge only listed update types, never auto-merge `github-actions` in a repository whose workflows hold a PAT or App key (go-ha-catalog), exclude the family libraries from auto-merge in go-hamapping |
| 10 | Repository settings (CR-P0-sup-27; MB-P0-sup-22, -23, -24) | **All**: tag ruleset for `v*`, immutable releases, `enforce_admins`, SHA pinning required, required checks pinned to app 15368; each as an exact `gh api` call, run after the owner approves it |
| 11 | Gate before a catalog release (CR-P0-sup-21, -gen-20, -gen-22) | **Environment on the tag job**: regeneration pull requests keep auto-merging behind a path allow-list (`data/`, `hacatalog.go`, `gen_vocab.go`); the tag job waits in an environment `release` for the owner's approval |
| 12 | Identity of the catalog automation (CR-P0-sup-28) | **A GitHub App** installed on go-ha-catalog only (contents and pull requests write), short-lived tokens per run; `RELEASE_PAT` is retired once the App runs |
| 13 | The regeneration job (CR-P0-sup-20, -24) | **Two jobs, caches off**: an extract job without secrets (`contents: read`) uploading `data/*.json` only; a publish job with the App token and the path allow-list; the Go cache off in every workflow that holds a write token |
| 14 | The stalled 2026.11 regeneration (CR-P0-sup-01, CR-P0-data-50) | **Model, then catch up**: phase 1 G models core's "`components` or `child_devices`" rule and adjusts `TestDeviceBundleSchema`; the catch-up to 2026.11.x runs only behind row 11's gate |
| 15 | go-modbus API and docs | **All four recommendations**: MB-P0-peer-20 README corrected, behaviour accepted; MB-P0-conc-21 `Connect` dials outside the lock; MB-P0-api-20 unit ID 0 documented, go-mtec2mqtt gets a `MODBUS_SLAVE` default in the consumer wave; MB-P0-err-01 a cancelled or expired context yields an error matching `context.Canceled` / `context.DeadlineExceeded`, `Close` during a call yields `ErrNotConnected` |
| 16 | Scope of the phase-0 fix wave | **Everything in phase 0** (owner chose this over "code and docs now, settings later"): every confirmed row of both repositories, the catalog's pipeline rework (rows 11–13), and row 9's Dependabot sweep in go-mqtt, go-hamqtt and go-hamapping in this phase; one pull request per repository; the settings of row 10 and the App of row 12 need the owner's hand |
| 17 | Who may release the catalog (CR-P1-sup-01) | **A second, release-only GitHub App**: its key only in environment `release`; a tag ruleset lets only that App and the owner create `v*` tags; the regeneration App loses tag rights |
| 18 | Scope of the 2026.11 model (decision 14, CR-P1 G design) | **Full design** (owner chose this over the verifier's trimmed cut): `device_discovery_required_one_of` checked against core's own validator, `bundle_device_info_schema`, the child-device schema, `entity_platforms`, the identifiers/connections rule; `TestDeviceBundleSchema` asserts the rule; then the catch-up to 2026.11.3 behind row 11's gate |
| 19 | Allowed actions (CR-P1-sup-23) | **Allow-list in all five libraries**: GitHub-owned actions plus the actions in use, each as an exact `gh api` call run after the owner approves it |
| 20 | Scope of the phase-1 fix wave | **Everything**: every confirmed medium, low and actionable note of both repositories, including data and API breaks (decision 4); notes without an action are accepted with a reason |

## Reading for go-mqtt

How rows 1–20 bind this repository (the coordinator's reading, not a new
decision).

| Rows | Here |
| --- | --- |
| 1 | The five phases of go-ha2fabric (`README.md`, "Phases") |
| 2 | Third in the order; go-hamqtt's review reads against this repository's new tag |
| 3 | One tag at the end, `v1.9.0` or `v2.0.0` (open question 1); then the lift wave, go-hamqtt first |
| 4, 8 | go-mqtt may cut a `sukramj.dev/go-mqtt/v2` module for an API break; if it does, v1 is frozen at its last tag, gets no further release, and its README points to v2; every one of the eight consumers moves to v2 in the lift wave |
| 5 | The go-fabric-server audit waits for all five libraries |
| 6 | The caller and its `TCPConfig` trusted; the broker, the network and every publisher on a subscribed topic not |
| 7 | As written; this repository's `CLAUDE.md` is stricter (`CLAUDE.md:476-479`, `:508-510`, `:590`; `README.md`, "Method per phase") |
| 9, 16 | Done here: the Dependabot gate merged as #40 (baseline `d250ed2`); phase 0 reads it, it does not redo it |
| 10, 19 | Applied here in the family sweep (required checks, `enforce_admins`, `release tags` ruleset, SHA pinning, actions allow-list, immutable releases; measured 2026-11-29, `README.md`, "Facts the cut rests on"); phase 0 reads them back as evidence |
| 11–15, 17, 18 | go-ha-catalog and go-modbus only; no counterpart here (no App, no PAT, no regeneration, no environment) |
| 20 | Scope of those repositories' phase-1 wave; the scope of each fix wave here is put to the owner at its phase |

## Lessons carried in

From the go-ha-catalog and go-modbus runs (`go-modbus/notes/review/2026-11-28/phase-1-register.md`,
`phase-1-premerge.md`; the go-ha-catalog phase-0 and phase-1 registers).
Each applies to every fix wave here.

| Lesson | Here |
| --- | --- |
| Python's YAML loader accepts duplicate keys; a workflow edit is linted with yamllint's `key-duplicates` | Run on every workflow change; no yamllint in CI at the baseline (`ci.yml:39-121`) |
| Windows checks out text with CRLF; a test that compares committed bytes needs `.gitattributes` or a line-ending-neutral comparison | No `.gitattributes` at the baseline; the fuzz corpus and `e2e/testdata` are the committed bytes to check |
| A test helper that reads state after starting the goroutine it races with flakes on Windows | The class of the phase-0 flake (`review_round4_test.go:1341`, `:1376`); phase 0 sweeps the root tests for it |
| `actions/setup-python` needs a minor version the runner image has, not a patch | No Python here; applies only if a cross-check against another implementation is added |
| A sub-agent must not run the full gate or a repo-wide lint | Also this repository's rule (`CLAUDE.md:508-510`); the coordinator runs the gates in phase 0 too |
| Held wording stays out of commit subjects, `CHANGELOG.md` and docs until the fix merges | `MIGRATION.md` included |
| Release only from a commit on `main`; concurrency per event; `timeout-minutes`; `go-version-file` | go-modbus MB-P1-sup-52, -53, -56; read here in phase 0 and 3 |

## 2026-11-29, go-mqtt

Rows 21–23 below answer the plan's open questions 1–3 (wizard, 2026-11-29).

Owner decisions on the go-mqtt plan's open questions, 2026-11-29 (wizard):

| # | Subject | Decision |
| --- | --- | --- |
| 21 | When the `/v2` cut is decided | **By findings, once in phase 4**: phases 0–3 record API breaks as findings; phase 4 decides whether they justify `/v2` and cuts it once; `sukramj.dev/go-mqtt/v2?go-get=1` must resolve before any v2 tag |
| 22 | A high finding reachable from the broker | **Decision 3 holds**: one tag at the end of go-mqtt's review; held items stay held until then |
| 23 | How far the review reads the consumers | **Call sites as evidence**: reviewers read how the consumers call go-mqtt to judge API findings; a defect in a consumer becomes an issue in that repository, not a fix here |

## 2026-11-29, go-mqtt phase 0

Two wizards after the phase-0 verification (`held/phase-0-verify.md`); the
owner took the recommendation in all seven. The security rows they answer
are held and named here by ID only.

| # | Subject | Decision |
| --- | --- | --- |
| 24 | MQ-P0-bound-20 | **Version-specific**: the verifier's recommendation for 3.1.1 and for 5.0 (DISCONNECT 0x95 before the teardown on 5.0); an additive `protocol` error type; coordinator |
| 25 | MQ-P0-data-23 | **Recover per handler call**, log `mqtt.handler_panic` with the stack and without the topic, acknowledge as usual, continue |
| 26 | MQ-P0-bound-21 | **A fixed internal limit**, excess dropped and counted, never a teardown with 0x81; no `TCPConfig` field |
| 27 | MQ-P0-leak-18, -api-20 | **Redact now** (no break); "reject userinfo in `BrokerURL`" goes to the `/v2` ledger for phase 4 (decision 21) |
| 28 | Hold status of MQ-P0-leak-18 | **Held** until its fix merges; the published threat model leaves it out until then |
| 29 | MQ-P0-test-50 | `fuzz-smoke` runs the in-process targets only; the two socket targets run in `make fuzz` |
| 30 | Scope of the phase-0 fix wave | **Everything in phase 0**: every confirmed row, except peer-03 and err-07 (after phase 1 S and G read them) and the docs rows (phase 3), as the verifier grouped them; settings as exact `gh api` calls after the owner approves them |

## 2026-11-29, go-mqtt phase 1

Two wizards after the phase-1 verification (`held/phase-1-verify.md`); the
owner took the recommendation in all five. The held row is named by ID only.

| # | Subject | Decision |
| --- | --- | --- |
| 31 | MQ-P1-bound-105 (held) | **Bound and recover**: the verifier's option (a); coordinator; wording commit-safe until it merges |
| 32 | MQ-P1-api-100 | **`ErrNotConnected` neutral in v1** (behaviour fix, `CHANGELOG.md` line, note in the break ledger), `ErrConnectionLost` still counted, an additive `Breaker.Reset()` |
| 33 | MQ-P1-api-101 | **Only 0x80, 0x83, 0x97 count**; 0x87, 0x90, 0x91, 0x99 neutral; the same v1 behaviour line as row 32 |
| 34 | MQ-P1-sess-50 | **The first connect of a `TCPClient` always starts clean** (Clean Start 1); later reconnects honour `CleanStart=false`; documented that a process restart does not resume |
| 35 | Scope of the phase-1 fix wave | **Every confirmed row in groups A–G** of `held/phase-1-verify.md` section 4; the phase-2/3 and `/v2` rows stay where that section puts them |

## 2026-11-29, go-mqtt phase 2

One wizard after the phase-2 verification (`held/phase-2-verify.md`); the
owner took the recommendation in all four. Held rows are named by ID only.

| # | Subject | Decision |
| --- | --- | --- |
| 36 | MQ-P2-peer-50 (held) | **Decision 22 holds**: fixed in the phase-2 pull request, held until it merges, released with the one tag at the end of the review; no patch release beforehand |
| 37 | Scope of the MQ-P2-peer-50 fix | **The topic is included**: the verifier's fix with its three conditions, reason code 0x80 for every case; coordinator |
| 38 | MQ-P2-peer-03 | **Decision 31's stall rule amended**: a stall is judged only while the read loop makes progress and no handler runs; coordinator |
| 39 | Scope of the phase-2 fix wave | **Every confirmed row in groups A–E** of `held/phase-2-verify.md`; the phase-3 rows stay in phase 3; nothing to the `/v2` ledger |

## 2026-11-29, go-mqtt phase 3

One wizard after the phase-3 verification (`phase-3-verify.md`); the owner
took the recommendation in all four.

| # | Subject | Decision |
| --- | --- | --- |
| 40 | MQ-P3-peer-104 | **Follow §3.3.4 in v1**: DISCONNECT 0x94 for alias 0 or above the maximum, 0x82 for an alias with no mapping; the pinning test flips, `CLAUDE.md` and `CHANGELOG.md` follow; coordinator |
| 41 | MQ-P3-doc-51, -doc-50 | **Now, in the phase-3 fix wave**: a `### Security` section in the Unreleased part of `CHANGELOG.md` (with the verifier's two corrections), `SECURITY.md` (supported: latest release only; no response-time promise) and a README "Security" section; supersedes the phase-0 behaviour-only wording rule for Unreleased |
| 42 | MQ-P3-api-17 | **Docs now, refusal to the `/v2` ledger**: the per-option 3.1.1 behaviour goes into the godoc (doc-57's text); refusing `WithNoLocal` and the other 5.0-only options on 3.1.1 is a phase-4 ledger row |
| 43 | Additive API of phase 3 (api-16, api-17's `ProtocolVersion()` accessor, peer-19) | **Phase 4's API pass**, together with api-18 and the `/v2` ledger, so the surface is decided once |

## 2026-11-29, go-mqtt phase 4

Two wizards after the run-1 verification (`phase-4-run1-verify.md`); the owner
took the recommendation in all five. The held row is named by ID only.

| # | Subject | Decision |
| --- | --- | --- |
| 44 | MQ-P4-api-140, MQ-P4-bound-180 (held) | **Stall fix + doc + opt-in**: bound-180 fixed (the stall verdict becomes a property of the quota, not of one waiter); the `Breaker` doc says a deadline is neutral too; additive `BreakerConfig.SlowPublish` counts a deadline cut only after a measured wait; `context.Canceled` stays neutral; coordinator |
| 45 | Additive API (decision 43: api-16, api-17 accessor, peer-19, peer-172, api-18) | **The full set**: `PublishSize` + `PacketTooLargeError`, `TCPClient.ProtocolVersion()`, `ConnectResult.SessionExpirySeconds`, `protocol.ErrTopicAliasInvalid`, `AckPacket.Encode`; coordinator |
| 46 | Version (decision 21, open question 1) | **v1.9.0**; the api-17 refusal of 5.0-only subscribe options on 3.1.1 stays on the ledger for a later `/v2` (doc + warning log now); `SessionStore` and `V3ConnackError` deprecated in v1 (0 consumer references), the lift wave migrates; the `/v2` path through the vanity host is proven |
| 47 | MQ-P0-api-20, MQ-P4-api-143 | **Refused in v1**: `ErrBadBrokerURL` for userinfo or an empty host, `CHANGELOG.md` behaviour line; lift note for go-homeconnect2mqtt's operator URL |
| 48 | Scope of the phase-4 run-1 fix wave | **Every confirmed row with a small fix**, notes included; coordinator for API/session/wire/credentials, ≤1 implementer for tests and probes; the rest accepted with a reason; then run 2 |

One wizard after the run-2 verification (`phase-4-run2-verify.md`); the
owner took the recommendation in all four. Phase 4 converged on run 2 (no
new confirmed high or medium).

| # | Subject | Decision |
| --- | --- | --- |
| 49 | Scope of the run-2 fixes | **Every confirmed row** of run 2 in the phase-4 pull request; MQ-P4-conf-203 and MQ-P4-wire-104 accepted with a reason |
| 50 | MQ-P4-bound-201 | **The verifier's shape**: a stall is judged only while the read loop waits between frames with nothing buffered and has completed a frame since the quota's last progress, compared on the byte counter; decision 38 amended; coordinator |
| 51 | Run 3 | **Narrow**: one reviewer and a verifier over the run-2 fix delta (flow-control code changes) |
| 52 | MQ-P4-conc-241 | **Comment corrected**; `Start` on a connected client keeps failing |

One wizard after the run-3 verification (`phase-4-run3-verify.md`); the
owner took the recommendation in all three. Run 3 yields no new high or
medium; phase 4 is done.

| # | Subject | Decision |
| --- | --- | --- |
| 53 | MQ-P4-bound-301, MQ-P4-bound-380 | **Accepted and documented**: the `AckTimeout` doc and `CHANGELOG.md` name the limit (a broker that keeps a packet half-sent, or never leaves the read buffer empty, is not judged); the alternatives bring back MQ-P4-bound-201 or MQ-P1-bound-105; no run 4 |
| 54 | MQ-P4-sess-302 | **Shape A**: the failed-write cleanup takes the guard of the current link when it owns the quota generation; coordinator |
| 55 | MQ-P4-conc-304 | **`CHANGELOG.md` wording only**; phase 4 closes |
