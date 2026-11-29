# Phase 0 fix wave — implementer log (go-mqtt)

Implementer: one Opus agent, 2026-11-29, branch `review/p0` from `d1db59b`,
2 cores pinned. Probes ran in scratch copies of `HEAD` (`git archive`)
because the coordinator edited production files in the same worktree.

| Row | Commit | Evidence |
| --- | --- | --- |
| MQ-P0-test-01 | `c8e0b0e` | Test in a `synctest` bubble, 20 rounds (toggle, 8 workers × 25, `wg.Wait`, virtual `Sleep(RecoveryTimeout)`); assertion raised to `len(seen) ≥ rounds`. Bite: the old body in a bubble (clock still, as on Windows) red 5/5 "only 1 transitions observed"; new green. `-race -count=50 -cpu 1,2` green |
| MQ-P0-test-02 | `aee34c7` | `mockPublished.PacketID`; the drain acks each PUBLISH in `b.Published()` once, by index; budgets aligned (publish ctx 10 s > poll 2 s + 0.1 s + drain 5 s). Standing guard `TestFlowControlDrainsWithSlowSave` (Save sleeps 50 ms after storing). Bite: old store-driven drain with the slow Save red 3/3 "only 2/5 publishes completed"; new green. `-count=50 -cpu 1,2` green |
| MQ-P0-test-04 | `e6d8a50` | Fixed: `adapter_integration_test.go` clean-start reset and `mockbroker_raw_test.go` malformed PUBACK poll `b.Published()` instead of the store; `silentBroker` records packet types, `ack_edges_test.go` waits for the SUBSCRIBE/UNSUBSCRIBE instead of `Sleep(100ms)` (also `:402`, `:431`); `review_round3_test.go` waits for the CONNECT; `TestPingCounterIsIncrementedBeforeTheWrite` in `synctest` with `synctest.Wait` (bite: Add moved after the write → red "outstandingPings = 1"); keep-alive control polls its ping; `TestProtocolErrorDisconnectByVersion` polls a positive count; `assertStillConnected` proves processing by a QoS 1 round trip instead of a 150 ms grace |
| MQ-P0-test-04, not fixed | — | `review_round4_test.go:1030` (`killOnAllStore`): `InjectTCPReset` closes synchronously and the 256 KiB replay exceeds the socket buffer, so the sleep is margin, not the mechanism. Negatives after a fixed window (`review_round3_test.go:532`, `qos_test.go:284`, `adapter_integration_test.go:253`, `internal_whitebox_test.go:134`, `lifecycle_test.go:126`, `:224`, `review_round4_test.go:443`, `:1176`, the v3.1.1 half of `:764`): a stall weakens them but cannot turn them red; a real fix needs a production "frame processed" hook. `review_round4_test.go:167`, `ack_edges_test.go:466`, `adapter_integration_test.go:229`, `helpers_test.go:215`: the evidence already says keep |
| MQ-P0-test-06 | `a557e34` | New `inbound_qos1_test.go`: v5 + v3.1.1 inbound QoS 1 dispatched at QoS 1, no PUBACK while the handler blocks, exactly one Success PUBACK after; unknown alias → DISCONNECT 0x94, no dispatch, no PUBACK (mock records the last DISCONNECT reason). Bites: ack before dispatch → red; `protocolError` removed → red |
| MQ-P0-test-50 (decision 29) | `fa04e95` | `FUZZ_EXCLUDE` in `fuzz-run`; `fuzz-smoke` excludes `FuzzClientBrokerStream FuzzClientConnack`, `make fuzz` clears it. Checked with `FUZZ_FOR=1x`: 7 ran, 2 skipped; all nine excluded → "no Fuzz targets ran", exit 2 |
| MQ-P0-test-20 | `ed845dc` | Images by index digest (`docker buildx imagetools inspect`, 2026-11-29); ports on `127.0.0.1`; both containers `--user "$(id -u):$(id -g)"`, key and passwd 0600 (no root-owned passwd). `make e2e-up` + `./e2e` against it: 17 PASS, 0 SKIP (TLS and auth listeners up) |
| MQ-P0-sup-13, -14, -17 | `46ce01b` | `ci.yml`: group per event, cancel only for `pull_request`; `timeout-minutes` on every job; `go-version-file: go.mod`; new jobs `cover-check`, `vuln` (govulncheck v1.8.0 as the Makefile); fuzz step name |
| MQ-P0-sup-13, -14, -16, -20 | `4a4a1b2` | `codeql.yml` same concurrency/timeout/go.mod; `cache: false`; `.github/codeql/codeql-config.yml` excludes `go/clear-text-logging` (alert #2 = `handleServerDisconnect` reason name at `d250ed2`, #1 dismissed as false positive) |
| MQ-P0-sup-15 | `2c8798e` | `.github/CODEOWNERS` `* @SukramJ` (as go-modbus); `reviewers` dropped from `dependabot.yml` |
| MQ-P0-sup-24 | `a2077a5` | `github.repository == 'SukramJ/go-mqtt'` in the auto-merge `if:` |

Workflow files: `yamllint -d '{rules: {key-duplicates: enable}}'` clean;
no new action, existing SHA pins only.

Acceptance on `HEAD` (`a2077a5`, scratch copy): `go vet ./...` clean;
`GOMAXPROCS=2 go test -race -p 2 -count=1 ./...` ok (root, e2e, protocol).

Owner calls (`gh api`): add `cover-check` and `vuln` to the required checks
of `main` (app 15368) once a run has reported them; dismiss alert #2. The
CodeQL filter of 4a4a1b2 was taken out again by the coordinator (58e0b2c):
a repository-wide exclude of go/clear-text-logging would hide a real
leak too; the flagged line logs the reason code as a number instead.
Whether CodeQL accepts that is known after the first run.
