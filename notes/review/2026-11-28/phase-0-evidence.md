# Phase 0 — mechanical evidence (go-mqtt)

- **Code:** baseline `d250ed2`; guards run by the coordinator on branch
  `review/p0` at HEAD `9cd7c43` (two notes-only commits on top). The new
  fuzz file `fuzz_client_test.go` and the `Makefile` change are in the
  working tree, uncommitted (list at the end); the coordinator's gates ran
  before they existed and must run again with them (`make check`,
  `make fuzz-smoke`).
- **Toolchain:** go1.27.4 linux/amd64 (`go.mod` go 1.27.4), gofumpt v0.11.0
  and golangci-lint v2.14.0 (the `Makefile` / `ci.yml` pins).
- **Date:** 2026-11-29. Coordinator gates 12:50:04–12:53:27; this agent's
  probes and fuzz runs 12:56–13:20.
- **Machine:** 5 cores, 19 GB, Linux 7.0.0. Every command of this agent
  was pinned to two cores (`GOMAXPROCS=2`, `-p 2`, fuzz `-parallel 2`);
  a threat-model agent read the worktree in parallel.

## Guards

From the coordinator's summary (`scratchpad/gates/summary.txt`), HEAD
`9cd7c43`, sequential.

| Guard | Result | Duration | Summary |
| --- | --- | --- | --- |
| `make check` | ok | 46 s | vet clean; gofumpt clean; golangci-lint **0 issues**; race tests: root 4.7 s, `e2e` 1.1 s (skips without brokers), `protocol` 1.4 s |
| `make cover-check` | ok | 16 s | root 93.8 %, `protocol` 98.8 % (floor 90) |
| `make test-cover` | ok | 7 s | `coverage.out` (atomic), total 92.3 % of statements incl. `e2e/gencert` |
| `make fuzz-smoke` (baseline recipe) | ok | 61 s | five `./protocol` targets, 10 s each, 180 k–269 k execs |
| `make vuln` | ok | 4 s | govulncheck: **No vulnerabilities found** |
| `GOARCH=386 CGO_ENABLED=0 go test ./...` | ok | 8 s | three packages ok |
| `make e2e-up test-e2e e2e-down` | ok | 29 s | `e2e` 5.1 s against mosquitto and EMQX in Docker |
| stress `-race -count=50 -cpu 1` (the two flaky tests, `GOMAXPROCS=1`) | ok | 12 s | no failure on Linux |
| stress `-race -count=50 -cpu 1,2` | ok | 20 s | no failure on Linux |

Own runs: `TestOnStateChangeChainUnderConcurrency` with `GOMAXPROCS=1` and
`=2`, `-count=300` each, and `-race -cpu 1,2 -count=100`: all ok on Linux.
The flake does not reproduce here as written; it reproduces when the
clock behaves as on Windows (MQ-P0-test-01).

## Fuzz targets

### New: `fuzz_client_test.go` (root package)

Four targets drive the client's state machine with bytes a broker
controls. A session is seeded as if established: Receive Maximum 8, five
outbound QoS>0 exchanges in flight (ids 1–2 QoS 1, 3–4 QoS 2, 5 past
PUBREC), a SUBSCRIBE (6) and an UNSUBSCRIBE (7) waiter, a plain `#`
subscription and one stamped with Subscription Identifier 7, Topic Alias
Maximum 4. The first fuzz byte picks MQTT 5.0 or 3.1.1. Seeds are real
frames (encoded by `protocol` where it has an encoder, hand-assembled
CONNACK/SUBACK/UNSUBACK/PINGRESP/DISCONNECT/AUTH otherwise).

| Target | Drives | Invariants | 60 s, `-parallel 2` |
| --- | --- | --- | --- |
| `FuzzClientReadLoop` | production `readLoop` over a bare link reading the stream to EOF | no panic; the link is torn down, no longer current, no waiter left; alias table ≤ 4 entries | **367 576 execs** (6.7 k/s), 115 new interesting, PASS |
| `FuzzClientFrameSequence` | `ReadFrame` → `ValidateFlags` → `handleFrame`, frame by frame | after every frame: `handleFrame`'s return agrees with the link's stop state; alias table bounded and non-empty; **send quota + in-flight entries == Receive Maximum** (no permit created or lost by any ack, PUBREC, PUBCOMP, unknown id or duplicate); teardown complete on exit | **385 183 execs** (6.4 k/s), 129 new interesting, PASS |
| `FuzzClientBrokerStream` | real `TCPClient` on the mock broker over TCP, stream injected verbatim with `InjectRawFrame` after CONNACK, then `Disconnect` | read and keep-alive goroutines of the link end within 5 s; alias table bounded; not connected afterwards | **41 207 execs** (716/s), 76 new interesting, PASS |
| `FuzzClientConnack` | a raw TCP listener reads the CONNECT and answers with the stream (CONNACK and whatever follows), then closes | a failed `Connect` leaves no link; a successful one has a non-zero Receive Maximum; the link's goroutines end after `Disconnect` | **19 940 execs** (188/s), 53 new interesting, PASS |

No crasher, so nothing under `testdata/fuzz/`. The interesting inputs stay
in the local Go fuzz cache. The quota invariant bit once while the harness
was written: a 3.1.1 session sizes the quota from `MaxInflight`, not 8,
and the check reported `65530 + 5 != 8` until the harness set it; that
shows the check catches an accounting skew. Seed coverage of `pump.go`
alone: `handleFrame`, `handleAck`, `handleSuback`, `handleUnsuback`,
`handleServerDisconnect` 100 %, `handlePublish` 94.4 %.

### `Makefile` (written, MQ-P0-test-05)

`fuzz-smoke` and `fuzz` now call one recipe, `fuzz-run`, that walks every
package from `go list ./...`, runs each `Fuzz` target for `FUZZ_FOR`,
stops at the first failure (`set -e`), and fails on an empty target list.
Checked: `make fuzz-run GO=true` (no packages) exits 2 with
"fuzz: no Fuzz targets found"; `make fuzz-run FUZZ_FOR=1x` walked all
nine targets (four root, five `protocol`) and passed. Not run as
`make fuzz-smoke` (coordinator's gate).

## Error-path coverage

From the coordinator's `coverage.out` (baseline, atomic). Uncovered
blocks in production files that touch the peer's read path, the CONNECT
exchange or the credentials (`test_mock_broker.go` and `e2e/gencert`
left out):

| Where | Branch | Weight |
| --- | --- | --- |
| `pump.go:145-153` | **an inbound QoS 1 PUBLISH: dispatch and PUBACK** — no root test delivers one | MQ-P0-test-06 |
| `pump.go:178-180` | PUBLISH with an empty topic and an unknown alias (0x94) | MQ-P0-test-06 |
| `pump.go:321-322` | PUBREC error code with no waiter (resumed session) | low |
| `pump.go:433-435` | ack write failure while the link is still up (logged only) | low |
| `pump.go:448-450`, `:456` | `storeContains` fallback for a `SessionStore` without `Contains`; an `All` error reads as "absent" | MQ-P0-err-08 |
| `pump.go:527-529` | PUBLISH without identifiers dropped because every candidate is stamped | low; pinned elsewhere by review rounds per `CLAUDE.md`, not by a root test in this profile |
| `pump.go:612-613` | PINGREQ write failure on a live link | low |
| `adapter_tcp.go:424-426` | CONNECT flush failure | low |
| `adapter_tcp.go:451-452`, `:1125-1126`, `:1128-1129` | `validateConnackLimits` refusal; documented as unreachable (`:1115-1118`) | MQ-P0-err-10 |
| `adapter_tcp.go:471-473` | CONNACK arrives after the caller's context ended | low |
| `adapter_tcp.go:630-632`, `:637`, `:648-650` | session replay: store load error, stored PUBLISH without packet, PUBREL write failure | low |
| `adapter_tcp.go:721-726` | resubscribe after reconnect failed or **rejected by the broker** (logged only) | MQ-P0-err-07 |
| `adapter_tcp.go:776-777`, `:781-783` | `writeFrame` on a nil link, encode error | low |
| `adapter_tcp.go:996-1000` | subscription rollback restoring a replaced handler | low |
| `publish.go:354-355` | `requestAck` with packet identifiers exhausted | low |
| `protocol/publish.go:282-283` | `DecodeAck` property error branch | low (fuzzed by `protocol` targets) |

`tls_config.go` and the CONNECT credential encoding have no uncovered
block in this profile.

## Probes

Scratch tests, deleted after the run (no file left):

1. **Coarse clock.** The body of `TestOnStateChangeChainUnderConcurrency`
   with `RecoveryTimeout: 16ms` (the Windows timer tick) instead of 1 ns:
   10/10 runs at `GOMAXPROCS=1` and `=2` observed **exactly 1
   transition**; the eight workers finished their 1 600 publishes in
   0.23–5.9 ms, the toggle loop took 22–48 ms.
2. **Virtual clock.** The original body unchanged inside
   `synctest.Test`: 5/5 runs observed **exactly 1 transition**.
3. **Early acknowledgement.** A `SessionStore` wrapper that sleeps 50 ms
   after `Save` of a `StoredPublish` (widening `publish.go:123` → `:129`),
   then the flow test's own pattern (poll the store, inject a PUBACK for
   the id found): 3/3 runs the Publish returned
   `context deadline exceeded` although its PUBACK had arrived.
4. See MQ-P0-leak-18 under "Held rows, published with the fix".

CI logs fetched once to the scratchpad and grepped: run 46228920174
attempt 1, `test (windows-latest)`:
`review_round4_test.go:1376: only 1 transitions observed` (0.03 s); run
40558505996, `test (macos-latest)`:
`adapter_integration_test.go:396: only 4/5 publishes completed before the
deadline` (3.12 s; the line held that message in October, the drain
loop's deadline of 3 s ran out).

## Findings

| ID | Severity | Status |
| --- | --- | --- |
| MQ-P0-test-01 | medium | open |
| MQ-P0-test-02 | medium | open |
| MQ-P0-peer-03 | low | open |
| MQ-P0-test-04 | low | open |
| MQ-P0-test-05 | medium | fix in the working tree |
| MQ-P0-test-06 | medium | partly closed in the working tree |
| MQ-P0-err-07 | low | open |
| MQ-P0-err-08 | note | open |
| MQ-P0-err-09 | low | open |
| MQ-P0-err-10 | note | open |
| MQ-P0-sup-11 | low | open |
| MQ-P0-sup-12 | low | open |
| MQ-P0-sup-13 | low | open |
| MQ-P0-sup-14 | low | open |
| MQ-P0-sup-15 | low | open |
| MQ-P0-sup-16 | note | open |
| MQ-P0-sup-17 | low | open |
| MQ-P0-leak-18 | low | open (held until the fix) |
| MQ-P0-bound-19 | low | open (held until the fix) |

### MQ-P0-test-01 — the breaker chain test assumes the clock moves while the workers run

- **Where:** `review_round4_test.go:1341-1390` (assertion `:1375-1376`),
  driving `breaker.go:201` (`time.Since(b.openedAt) < b.cfg.RecoveryTimeout`).
- **Claim:** The eight workers do 200 publishes each against a publisher
  that returns at once; they are not tied to the toggle loop
  (`:1367-1370`, `time.Sleep(time.Millisecond)` as synchronisation). After
  the first failure opens the circuit, a probe needs the monotonic clock
  to advance past `RecoveryTimeout` (1 ns). On Windows Go reads monotonic
  time from the interrupt time (`runtime/sys_windows_amd64.s:200-201`,
  `_INTERRUPT_TIME`), which advances per timer tick (15.6 ms by default),
  so `time.Since` reads 0 for the whole run; every remaining publish is a
  fast reject and the workers finish inside one tick. Exactly one
  transition (closed → open) is then observed.
- **Measured:** the CI failures (three on `test (windows-latest)`, a
  required check); probes 1 and 2 reproduce exactly 1 transition
  deterministically. Even on Linux the workers finish in < 6 ms, before
  the second toggle, so the test exercises one fail window, not twenty.
- **Inferred:** the Windows clock granularity on the hosted runner (not
  measured there).
- **Proposed fix (test only):** run the test in a `synctest.Test` bubble
  (as `breaker_test.go:126` ff. already do) in rounds: per round the
  toggler sets the flag, releases the workers through a channel, waits
  for them on a `WaitGroup`, then `time.Sleep(RecoveryTimeout)` (virtual,
  so the open state expires deterministically). The chain assertion keeps
  its concurrency inside each round; `len(seen) ≥ 2` becomes deterministic.
- **Standing guard:** the bubble itself (probe 2 shows the current body
  fails it every time); plus the sweep rule of MQ-P0-test-04.

### MQ-P0-test-02 — the flow-control test acks an exchange before its waiter exists

- **Where:** `adapter_integration_test.go:333-398`, the drain loop
  `:375-392`; production order `publish.go:123` (`store.Save`) before
  `:129` (`registerWaiter`); `pump.go:289-300` (`completeOutbound`).
- **Claim:** The test acks every id it finds in `c.store.All()` and
  remembers it in `acked`. An entry is visible from `:123`; the waiter
  only from `:129`. A PUBACK injected in between completes the exchange
  (entry deleted, id and permit released) with no waiter to signal; the
  Publish then registers, writes and waits until its 4 s context ends.
  The id is not in the store any more and is never acked again: "4/5".
- **Measured:** probe 3 reproduces it 3/3 with the window widened; CI run
  40558505996.
- **Proposed fix (test):** ack what the broker received, not what the
  client stored: give `mockPublished` the packet identifier
  (`test_mock_broker.go:61-68`, `recordPublished` `:1088`) and drive the
  drain loop from `b.Published()`. Also align the budgets (publish
  context 4 s started before a 1 s poll, 100 ms stability check and a 3 s
  drain).
- **Standing guard:** the probe-3 store wrapper as a regression test (an
  ack injected from the broker's view must complete even with a slow
  `Save`).

### MQ-P0-peer-03 — an acknowledgement ahead of the waiter is consumed silently

- **Where:** `publish.go:123-130`, `:166-170`; `pump.go:289-300`.
- **Claim:** The same window from the broker's side: a PUBACK (or PUBREC
  error) for an identifier the client has stored but not yet registered
  completes the exchange without its waiter, and the Publish reports a
  timeout or context error for a message the broker acknowledged. If the
  PUBLISH write then fails, `:166-170` releases the identifier and the
  permit a second time (the read loop released them already); the
  surplus permit lives until `teardownLink` fails the quota and the next
  `applySession` resets it.
- **Measured:** the timeout (probe 3). **Inferred:** the double release
  (read, not run); a conforming broker cannot ack a PUBLISH it has not
  received, so only a broker that predicts the rotating identifier
  (`session.go:203-215`) reaches it.
- **Proposed fix:** register the waiter before `Save`, and let
  `completeOutbound` signal a registered waiter; phase 1 S reads the
  ordering against the lock order (`adapter_tcp.go:239-258`).

### MQ-P0-test-04 — the same class elsewhere in the root tests (sweep, not fixed)

A helper reads state after starting the goroutine it races with, a fixed
sleep stands in for synchronisation, or a timing bound asserts. Positive
assertions after a sleep can go red on a slow runner; negative ones only
lose strength.

| Where | Why |
| --- | --- |
| `adapter_integration_test.go:209-232` | polls the store for the entry, then resets the TCP connection: a reset between `publish.go:123` and `:129` fails the write instead of the waiter, the entry is deleted, and `:231-232` (`len(msgs) != 1`) goes red |
| `mockbroker_raw_test.go:172-180` | same window before injecting a malformed PUBACK; the Publish then returns the write error, not `ErrConnectionLost` |
| `ack_edges_test.go:458-466` | `Sleep(100ms)` "until the SUBSCRIBE goes out", then a reset: a slow start makes the Subscribe fail fast with `ErrNotConnected`, not `ErrConnectionLost` |
| `ack_edges_test.go:402`, `:431` | sleep before cancel; a late start still yields `context.Canceled` (weakened, not red) |
| `review_round4_test.go:1001-1006` | samples `outstandingPings` 10 ms after a write, "well inside" a 50 ms tick: a stall past the next tick reads 1 |
| `review_round4_test.go:938-944` | positive "control sent a ping" after `Sleep(10*interval)` |
| `review_round4_test.go:1030` | `killOnAllStore` sleeps 150 ms so the reset reaches the socket before the replay write |
| `review_round4_test.go:764`, `mockbroker_raw_test.go:253` | DISCONNECT count read 100–150 ms after teardown; a positive expectation (`wantDisconnects` 1) depends on the broker having read it |
| `mockbroker_raw_test.go:36` (`assertStillConnected`) | 150 ms grace as proof the frame was processed; negative, weak |
| `review_round3_test.go:299` | sleep "until Connect reaches the CONNACK wait"; a cancel before it is the other path of the same test |
| `review_round3_test.go:532`, `qos_test.go:284`, `adapter_integration_test.go:253`, `internal_whitebox_test.go:134`, `lifecycle_test.go:126`, `:224`, `review_round4_test.go:443`, `:1176` | negatives after a fixed window; vacuous when the runner is slow |
| `review_round4_test.go:167` | upper bound on connect count in 300 ms; robust under load (fewer connects) |
| `ack_edges_test.go:466`, `adapter_integration_test.go:229` | elapsed < 1 s after a reset; generous, keep |
| `helpers_test.go:215` | sleep before cancel; either path returns `context.Canceled` |

**Proposed:** the coordinator's stress run as a CI job across the three
OSes (`-race -count=20 -cpu 1,2 -run` over these tests); positive waits as
`lcPoll` on an observable event; time-dependent tests into `synctest`
where they use no sockets.

### MQ-P0-test-05 — the fuzz gate reads one package and can pass while failing

- **Where:** `Makefile:99-111` (baseline); `ci.yml:93-94`;
  `CLAUDE.md` ("10s per ./protocol Fuzz target").
- **Claim:** The recipes list targets in `./protocol` only, pass on an
  empty list, and a `for` loop exits with the last target's status, so a
  failing target other than the last one does not fail the gate.
- **Measured:** the new recipe's empty-list failure and its walk over both
  packages (above). **Inferred:** the masking (shell semantics).
- **Fix (working tree):** `fuzz-run` as described; `ci.yml:93` step name
  and `CLAUDE.md`'s two lines still say `./protocol` (docs, phase 3).

### MQ-P0-test-06 — no standing test drove the client's read path with hostile bytes; inbound QoS 1 untested

- **Where:** `pump.go:145-153`, `:178-180` (uncovered at the baseline);
  README "Facts": five targets, all in `protocol`.
- **Claim:** At the baseline no root test delivers an inbound QoS 1
  PUBLISH (dispatch and PUBACK), and none sends an unknown topic alias.
- **Measured:** `coverage.out`; the seeds of the new targets cover both
  (12 and 3 hits).
- **Fix:** the four targets (working tree) close the fuzz half; a named
  regression test for inbound QoS 1 and the unknown alias still belongs
  in phase 3's test unit.

### MQ-P0-err-07 — a resubscribe the broker rejects after a reconnect is only logged

- **Where:** `adapter_tcp.go:667-728` (`replaySubscriptions`,
  `awaitResubscribe`), rejection branch `:724-726` uncovered.
- **Claim:** After a reconnect, a SUBACK failure code for a replayed
  filter is a warn log; the subscription stays registered, `IsConnected`
  is true, and the caller is never told its handler will receive nothing.
- **Inferred** (read; branch never executed).
- **Proposed:** surface it (a callback, an error on `ConnectionLost`-like
  channel, or a reconnect) — an API decision for phase 1 G.

### MQ-P0-err-08 — a failing `SessionStore.All` reads as "no such exchange"

- **Where:** `pump.go:443-457`, uncovered `:448-450`, `:456`.
- **Claim:** For a store without `Contains`, an `All` error makes every
  ack "unknown", re-dispatches a duplicate inbound QoS 2 PUBLISH and
  answers a known PUBREL with 0x92. The shipped `memStore` has `Contains`
  (`session.go:151`), so this needs a custom store (an extension point).
- **Inferred.** **Proposed:** treat the error as fatal for the link or
  document it on `SessionStore`.

### MQ-P0-err-09 — errors without a sentinel; no guard

- **Where:** `adapter_tcp.go:436` (a first frame that is not CONNACK:
  no `%w`, so `errors.Is(err, protocol.ErrProtocolViolation)` is false
  while the Session-Present refusal at `:463-464` wraps it);
  `lifecycle.go:165`, `:219` (inline `errors.New`).
- **Measured:** grep; no AST guard in the repository (carried go-modbus
  MB-P1-test-55 is **open** here).
- **Proposed:** wrap `ErrProtocolViolation` at `:436`; sentinels for the
  two lifecycle errors; the go-modbus guard (`TestEveryErrorfWrapsASentinel`
  shape) adapted.

### MQ-P0-err-10 — the CONNACK limit refusal is never executed

- **Where:** `adapter_tcp.go:1119-1131`, `:447-452`; comment `:1115-1118`.
- **Claim:** Both branches are documented as unreachable through
  `Connect` because the property decoder rejects the values first; the
  coverage profile confirms 0 hits, and `FuzzClientConnack` seeds with a
  zero Receive Maximum and a zero Maximum Packet Size did not reach them.
- **Proposed:** a direct unit test of `validateConnackLimits`, or remove
  the branches; phase 1 S decides.

### MQ-P0-sup-11 — release on any tag, write token, no check of `main`

- **Where:** `release-on-tag.yml:3-6` (`tags: '**'`), `:8-9`
  (`contents: write` workflow-wide); ruleset `release tags` (id 28322319)
  covers `refs/tags/v*` only (creation, update, deletion,
  non-fast-forward), bypass: repository role 5 (admin), `always`.
- **Claim:** A tag outside `v*` is not covered by the ruleset and still
  triggers a release; no step checks that the tagged commit is on
  `main`. Carried go-modbus MB-P1-sup-56: **open**.
- **Proposed:** `tags: ['v*']`, an ancestry check
  (`git merge-base --is-ancestor "$GITHUB_SHA" origin/main`), permissions
  per job.

### MQ-P0-sup-12 — the release uses a third-party action

- **Where:** `release-on-tag.yml:71-80`
  (`softprops/action-gh-release@8a0cd65…`, `# v3`); allow-list
  `patterns_allowed: ["dependabot/fetch-metadata@*",
  "softprops/action-gh-release@*"]`.
- **Claim:** go-ha-catalog moved to `gh release create`; here it is
  **open**. With `gh`, the allow-list drops the pattern.
- **Proposed:** `gh release create "$TAG_NAME" --notes-file RELEASE_NOTES.md
  --verify-tag`; then remove the allow-list entry (owner, `gh api`).

### MQ-P0-sup-13 — concurrency cancels runs on `main`; no job timeouts

- **Where:** `ci.yml:21-23`, `codeql.yml:20-22`
  (`group: <wf>-${{ github.ref }}`, `cancel-in-progress: true`);
  `grep timeout-minutes .github/workflows/*` → none.
- **Claim:** A second push to `main` cancels the first push's run, so a
  merged commit can end without a result; a hung job runs to the 6 h
  default. Carried MB-P1-sup-52: **open**.
- **Proposed:** group by event and ref, cancel only for `pull_request`;
  `timeout-minutes` per job.

### MQ-P0-sup-14 — the Go version is set twice outside `go.mod`

- **Where:** `ci.yml:26`, `codeql.yml:25` (`GO_VERSION: "1.27.4"`),
  `go.mod:3`.
- **Claim:** Three places to bump in step. Carried MB-P1-sup-53: **open**.
- **Proposed:** `go-version-file: go.mod`.

### MQ-P0-sup-15 — Dependabot `reviewers`, no `CODEOWNERS`

- **Where:** `dependabot.yml:11-12`, `:32-33`; no `CODEOWNERS` file in
  `.github/`, root or `docs/`.
- **Claim:** Carried MB-P1-sup-55: **open**.
- **Proposed:** `.github/CODEOWNERS` with `* @SukramJ`, drop
  `reviewers`.

### MQ-P0-sup-16 — the Go cache in the job with a write scope

- **Where:** `codeql.yml:16-18` (`security-events: write`), `:36`
  (`cache: true`).
- **Claim:** Carried CR-P1-sup-03 (Go cache off in jobs holding a write
  token): `ci.yml` is read-only, `release-on-tag.yml` and
  `dependabot-auto-merge.yml` have no `setup-go`; the CodeQL job is the
  one job with a write scope and the cache on. Note: the scope is SARIF
  upload, not contents.
- **Proposed:** `cache: false` in `codeql.yml`, or accept with reason.

### MQ-P0-sup-17 — read-back of settings; two gates local only

- **Measured (`gh api`, GET, 2026-11-29):** branch protection on `main`:
  required checks `lint`, `test (ubuntu-latest)`, `test (macos-latest)`,
  `test (windows-latest)`, `fuzz-smoke`, `e2e`, `codeql (go)`, each
  pinned to app 15368, strict; `enforce_admins` on; pull-request reviews
  required with **0 approvals**, stale reviews dismissed; conversation
  resolution on; force pushes and deletions off; linear history and
  signatures off. Ruleset `release tags` active (above). Actions:
  `allowed_actions: selected`, `sha_pinning_required: true`, GitHub-owned
  allowed, two patterns; default workflow token `read`, may not approve
  pull requests. Immutable releases on. Repository: squash only,
  auto-merge allowed, branch deleted on merge; secret scanning and push
  protection on, Dependabot security updates on.
  Auto-merge workflow (#40): `pull_request_target`, gate on author and
  actor `dependabot[bot]` (`:22-24`), patch/minor of `go_modules` and
  `github_actions` only (`:31-35`), family names refused (`:37-42`),
  values passed through `env`, no checkout — matches decision 9.
- **Claim:** `cover-check` and `vuln` have no CI job (`ci.yml:39-121`)
  while `CLAUDE.md` ("Development Commands") says they all run in CI;
  the `fuzz-smoke` required check reads one package until
  MQ-P0-test-05 lands; the required Windows check is the flaky one
  (MQ-P0-test-01).
- **Proposed:** `cover-check` and `vuln` jobs, then required; the doc
  line corrected.

## Carried in — outcome at this baseline

| Item | Outcome |
| --- | --- |
| go-modbus MB-P1-sup-50 (fuzz gate fails on an empty list) | open at baseline (`Makefile:99-111`); fixed in the working tree, MQ-P0-test-05 |
| MB-P1-sup-52 (concurrency per event, `timeout-minutes`) | open, MQ-P0-sup-13 |
| MB-P1-sup-53 (`go-version-file`) | open, MQ-P0-sup-14 |
| MB-P1-sup-55 (`CODEOWNERS` instead of `reviewers`) | open, MQ-P0-sup-15 |
| MB-P1-sup-56 (release only from `main`) | open, MQ-P0-sup-11 |
| MB-P1-test-55 (sentinel-error guard) | open, MQ-P0-err-09 |
| go-ha-catalog CR-P1-sup-03 (Go cache with a write token) | one job (CodeQL), MQ-P0-sup-16 |
| `softprops/action-gh-release` → `gh` | open, MQ-P0-sup-12 |

## Files

Working tree of `review/p0`, uncommitted:

- `fuzz_client_test.go` (new; four targets, no production change)
- `Makefile` (`fuzz-run`, `fuzz-smoke`, `fuzz` only)
- `notes/review/2026-11-28/phase-0-evidence.md` (this file)
- `held/phase-0-evidence-held.md` (untracked, excluded)

Scratchpad (`p0ev/`): the two CI logs, the four 60 s fuzz logs, the seed
coverage profile, one further probe (MQ-P0-leak-18).

## Held rows, published with the fix

Held while their fixes were open; published with the phase 0 pull request
that fixes them. Baseline `d250ed2`, HEAD `9cd7c43`, 2026-11-29. Commit
subjects, `CHANGELOG.md` and `MIGRATION.md` describe the fix by behaviour.

### MQ-P0-leak-18 — the broker URL, password included, lands in a connect error and the reconnect log

- **Severity:** low.
- **Where:** `adapter_tcp.go:380-383`
  (`fmt.Errorf("mqtt/tcp: bad broker url: %w", err)` around
  `url.Parse(c.cfg.BrokerURL)`); logged by `lifecycle.go:327`
  (`mqtt.reconnect`) and `:448` (`mqtt.connect_retry`) as `err.Error()`.
- **Claim:** `url.Parse` returns `*url.Error` whose text quotes the raw
  URL (`net/url/url.go:403-404`). A `BrokerURL` with user information
  that fails to parse (a bad port, a bad escape) puts the password
  verbatim into the error the caller receives and into the warn logs.
  The success path logs `u.Redacted()` (`adapter_tcp.go:531`); the client
  otherwise ignores URL user information (credentials come from
  `TCPConfig.Username`/`Password`, `:56-60`, `:1036-1037`), so a URL with
  a password is already a caller mistake the client does not report.
- **Measured:** `url.Parse("tcp://user:s3cret@broker:port")` →
  `parse "tcp://user:s3cret@broker:port": invalid port ":port" after host`
  (scratchpad `p0ev/urlprobe.go`).
- **Reach:** caller configuration only (trusted, decision 6); not
  reachable by a broker or publisher. Held because it is a secret in a
  log line.
- **Proposed fix:** never wrap the `url.Parse` error text: return a
  sentinel-wrapped error that names the problem without the URL (or
  rebuild the message from `(*url.Error).Err` only); refuse a
  `BrokerURL` that carries user information instead of ignoring it.
  Guard: a test with a password in an unparsable URL asserting the error
  text and the captured log do not contain it.

### MQ-P0-bound-19 — broker-filled state sized by the caller's limits, not by what the client advertised

- **Severity:** low.
- **Where:** inbound alias table `pump.go:166-185` (`l.aliases[alias] =
  pub.Topic`, `:183`), bounded by `TCPConfig.TopicAliasMaximum`
  (`adapter_tcp.go:81-84`, up to 65 535); inbound QoS 2 dedup entries
  `pump.go:191-216` (`StoredInboundID` saved at `:209`), released only
  by PUBREL (`:227-245`).
- **Claim:** (1) Each alias may hold a topic up to the string limit of
  65 535 bytes, so a broker can make one link retain up to
  `TopicAliasMaximum × 64 KiB` (about 4 GiB at the maximum setting, 0
  by default: aliasing is off unless the caller enables it); every
  alias rewrite also keeps the previous string until collection. (2) The
  client advertises `TCPConfig.ReceiveMaximum` (`adapter_tcp.go:1049-1052`)
  but does not count inbound QoS 2 exchanges against it: a broker that
  never sends PUBREL can leave up to 65 535 dedup entries in the store
  for the life of the session (small entries; a few MiB in `memStore`,
  unbounded cost in a persistent `SessionStore`).
- **Inferred** (read, not measured). Whether exceeding the advertised
  Receive Maximum obliges the client to disconnect (0x93) is a
  specification question for phase 1 S / phase 2 X1 with the pinned
  text; no citation is made here.
- **Proposed fix:** document the alias memory bound on
  `TopicAliasMaximum` or cap the total bytes held per link; count
  unreleased inbound QoS 2 identifiers and, past the advertised Receive
  Maximum, close with 0x93 if the specification text confirms it.
  Guard: a fuzz invariant in `FuzzClientFrameSequence` on the number of
  `StoredInboundID` entries once the cap exists.
