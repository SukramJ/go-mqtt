# Phase 1, unit S: the read path and the connection

- **Unit:** S. Files: `pump.go`, `adapter_tcp.go` (dial, CONNECT/CONNACK, session
  establishment and replay, `writeFrame`, waiters, teardown, resubscribe), `tls_config.go`;
  credentials and peer data in logs and errors.
- **HEAD:** `7d8d646` (branch `review/p1`).
- **Read whole:** `pump.go` (869), `adapter_tcp.go` (1396), `tls_config.go` (116).
  **Read for context:** `publish.go` (428, the publish/ack paths), `session.go:150-391`
  (memStore, idAllocator, quota), `client.go:95-178`, `options.go:150-220`,
  `protocol/connect.go:25-205`, `protocol/reason.go:110-150`, `errors.go:40-50`,
  `CLAUDE.md:295-315`. **Tests read for what they pin:** `review_round5_test.go`,
  `inbound_qos1_test.go`, `connect_errors_test.go`, `dial_tls_test.go`, `mockbroker_raw_test.go:1-120`,
  `adapter_integration_test.go:28-150`, the test name lists of `review_round1-4`, `ack_edges_test.go`,
  `fuzz_client_test.go`, `tls_config*_test.go`.
- **Specifications:** the pinned `mqtt-v5.0-os.txt` and `mqtt-v3.1.1-os.txt` (line numbers below
  are lines of those text files).
- **Probes** (`scratchpad/p1/S-probe/`, `s_probe_test.go`, `s_probe2_test.go`, run with
  `GOMAXPROCS=1 go test -p 1 -count=1 -run TestSProbe .`):
  `TestSProbePubackCompletesQoS2` (red, measured), `TestSProbeDisconnectFromHandler` (red,
  measured), `TestSProbeReplayTooLargeKeepsPermit` (red, measured),
  `TestSProbeSessionPresentWithoutState` (red, measured), `TestSProbeValidateConnackLimits`
  (green; the proposed err-10 test).

## Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P1-sess-50 | low | open | Session Present = 1 is accepted when the client holds no session state ([MQTT-3.2.2-4]) |
| MQ-P1-sess-51 | low | open | Session replay ignores the new CONNACK's limits: an oversized stored PUBLISH stays forever and holds a permit; a lowered Maximum QoS / Retain Available turns replay into a reconnect loop |
| MQ-P1-peer-52 | low | open | The acknowledgement type is not matched to the stored QoS: a PUBACK completes a QoS 2 Publish as success |
| MQ-P1-conc-53 | low | open | `Disconnect` from inside a message handler with a context that does not end never returns and holds `connMu` |
| MQ-P1-peer-54 | low | open | CONNACK Wildcard / Subscription Identifier / Shared Subscription Available are neither read nor checked; the resubscribe replay can loop on a broker DISCONNECT |
| MQ-P1-peer-55 | note | open | The ping interval comes from the unclamped `KeepAlive`, the CONNECT carries the clamped one |
| MQ-P1-sess-56 | note | open | Empty ClientID: 3.1.1 with Clean Session 0 is not refused locally ([MQTT-3.1.3-7]); on 5.0 a resumable session never resumes (Assigned Client Identifier not reused) |
| MQ-P1-conc-57 | note | open | On TLS, teardown's `conn.Close` (close_notify, up to 5 s) runs before waiters and quota are failed |
| MQ-P1-bound-58 | note | open | No lower bound on the broker's Maximum Packet Size: 1-3 bytes make PINGREQ / acks unsendable |
| MQ-P1-doc-59 | note | open | The lock-order paragraph (`adapter_tcp.go:299-317`) does not match the acquisitions |
| MQ-P1-doc-60 | note | open | The Clean Start / Session Present comment cites the wrong statement for 3.1.1 |
| MQ-P1-err-61 | note | open | `tls_config.go:108`: a CERTIFICATE block that does not parse does not wrap `ErrInvalidCAFile` |

Counts: high 0, medium 0, low 5, note 7. Held: none (see "Held check" at the end).

## Findings

### MQ-P1-sess-50 — Session Present = 1 accepted without local session state

- **Where:** `adapter_tcp.go:525-538` (the only Session Present check, gated on
  `c.cfg.CleanStart`); `adapter_tcp.go:652-663` (`applySession`: on 5.0 with
  `SessionExpirySeconds == 0` it discards local state whatever Session Present says);
  `adapter_tcp.go:409` (`newMemStore()`: a new `TCPClient` starts with no state).
- **Claim:** The client refuses Session Present = 1 only for Clean Start = 1. It accepts it
  (a) on the first connect of a client whose store is empty (default `memStore`, every process
  start) with Clean Start = 0, and (b) on 5.0 with Clean Start = 0 and Session Expiry 0, where
  `applySession` has just discarded the local state.
- **Reference:** v5 §3.2.2.1.1, `mqtt-v5.0-os.txt:3062-3065`: "If the Client does not have
  Session State and receives Session Present set to 1 it MUST close the Network Connection
  [MQTT-3.2.2-4]. If it wishes to restart with a new Session the Client can reconnect using Clean
  Start set to 1." 3.1.1 leaves it to the client (`mqtt-v3.1.1-os.txt:2010-2016`).
- **Failure path:** a process with `CleanStart=false`, `SessionExpirySeconds>0` dies with an
  outbound QoS 2 exchange between PUBREC and PUBREL (broker holds the identifier, say 1). The new
  process starts identifiers at 1 (`session.go:203-215`), the broker reports Session Present = 1,
  the client proceeds; its next QoS 2 PUBLISH with identifier 1 is, for the broker, a
  retransmission before PUBREL ([MQTT-4.3.3-9]/[MQTT-4.3.3-10], `mqtt-v5.0-os.txt:6420-6429`):
  answered with PUBREC, not delivered onward. The client completes PUBREL/PUBCOMP and `Publish`
  returns nil for a message nobody receives. The same collision exists for (b).
- **Measured:** the acceptance (`TestSProbeSessionPresentWithoutState`: expiry 3600 and 0,
  `Connect` returns nil, `SessionPresent=true`). **Inferred:** the silent loss (the mock broker
  does not model the receiver-side QoS 2 state).
- **Reach:** all eight consumers set `CleanStart: true` (e.g. `go-unifi2mqtt/cmd/unifi2mqtt/main.go:291`,
  `openccu-loom/cmd/openccu-loom/daemon_north.go:538`), so none is reached today; the resumable
  session is a documented feature (`TCPConfig.SessionExpirySeconds`, `adapter_tcp.go:68-71`).
- **Proposed fix (owner call, trade-off):** track "this client holds session state" (false at
  construction for the built-in `memStore`, false after a reset in `applySession`, true after a
  connect that kept the session); refuse Session Present = 1 when false via `refuseConnack`
  (0x82 on 5.0) with an error wrapping `protocol.ErrProtocolViolation`. Strict conformance costs
  the queued-while-offline messages of a restarted process; the alternative is to keep accepting
  and document the identifier-collision risk, or to seed the identifier cursor randomly after a
  restart to make the collision improbable. A custom persistent `SessionStore` is "has state".
- **Guard:** `TestSProbeSessionPresentWithoutState` turned into a regression test (Connect must
  fail wrapping `ErrProtocolViolation`; the mock records DISCONNECT 0x82).
- **Break:** no (behaviour change for a resumable configuration; `CHANGELOG.md`).
- **Needs coordinator:** yes (session contract, owner trade-off).

### MQ-P1-sess-51 — Session replay ignores the new session's CONNACK limits

- **Where:** `adapter_tcp.go:700-731` (`replaySession`): a `writeFrame` error is logged
  (`:714-717`) and the entry stays; `adapter_tcp.go:676-690` (`inflightPermits` counts it on
  every connect); `adapter_tcp.go:857-859` (`ErrPacketTooLarge` before the wire, no teardown).
- **Claim:** The replay writes the stored PUBLISH regardless of what the new CONNACK allows.
  (1) A stored PUBLISH larger than the new Maximum Packet Size is never sent, never discarded,
  keeps its identifier and one send-quota permit, and is retried and warned about on every
  connect. (2) A stored QoS 2 PUBLISH after the broker lowered Maximum QoS, or a stored retained
  PUBLISH after Retain Available = 0, is sent anyway; a conforming broker answers with
  DISCONNECT 0x9B / 0x9A (`mqtt-v5.0-os.txt:3242-3246`, §3.2.2.3.5), the entry survives
  (`teardownLink` keeps the store, `adapter_tcp.go:884-889`), and the next reconnect replays it
  again: a reconnect loop. `Publish` checks both limits for new messages (`publish.go:66-73`);
  the replay does not.
- **Reference:** [MQTT-3.2.2-15] Client MUST NOT send packets above the server's Maximum Packet
  Size (`mqtt-v5.0-os.txt:3292`); [MQTT-3.2.2-11] Maximum QoS (`:3240-3242`); [MQTT-3.2.2-14]
  retain. [MQTT-4.4.0-1] (`:6439-6444`) requires the resend, so the two MUSTs collide; the
  server-side rule for a packet too large to send is "discard it … and behave as if it had
  completed sending" ([MQTT-3.1.2-25], `:2477-2479`), the natural client analogue.
- **Measured:** (1) `TestSProbeReplayTooLargeKeepsPermit`: a 400-byte QoS 1 PUBLISH left
  unacknowledged, broker resumes with Receive Maximum 10 and Maximum Packet Size 200; after
  three reconnects the store still holds the entry, `quota.avail` is 9 of 10, the broker never
  received it again, `mqtt.tcp.replay_publish … packet exceeds maximum packet size` each time.
  **Inferred:** (2) the loop (the mock does not enforce Maximum QoS).
- **Reach:** resumable sessions only (no consumer, see sess-50); a broker whose limits change
  between sessions (configuration change, failover in a cluster).
- **Proposed fix:** in `replaySession`, before the write, compare the stored packet with the new
  `ConnectResult`: if it exceeds Maximum Packet Size (`ErrPacketTooLarge`), QoS > Maximum QoS, or
  Retain with Retain Available = 0, delete the entry, free the identifier and do not count the
  permit (it is not yet credited: `applySession` already subtracted it, so subtract one less, or
  release it against the new quota generation), and warn once with the packet id. Pass the
  `ConnectResult` into `replaySession`.
- **Guard:** the probe as regression test (after the first reconnect: store empty, `quota.avail`
  = Receive Maximum); a mock CONNACK with Maximum QoS 1 and a stored QoS 2 entry: no PUBLISH with
  QoS 2 on the wire.
- **Break:** no. **Needs coordinator:** yes (session contract, `SessionStore` semantics of a
  dropped entry).

### MQ-P1-peer-52 — a PUBACK completes a QoS 2 Publish as success

- **Where:** `pump.go:424-425` → `completeOutbound(…, StoredPublish, …)` (`pump.go:451-463`)
  checks only that a `StoredPublish` exists, not its QoS; the waiter class collapses PUBACK,
  PUBREC-error and PUBCOMP (`adapter_tcp.go:203-210`). Mirror case: a PUBREC for a QoS 1
  PUBLISH is taken by `handlePubrec` (`pump.go:470-495`), which stores a PUBREL and sends it.
- **Claim:** A broker that answers a QoS 2 PUBLISH with PUBACK has the exchange completed:
  stored entry deleted, identifier and permit freed, `Publish` returns nil. The QoS 2
  handshake (PUBREC/PUBREL/PUBCOMP) never ran.
- **Reference:** v5 §4.3.3 / 3.1.1 §4.3.3: the QoS 2 sender completes on PUBCOMP after
  PUBREC/PUBREL ([MQTT-4.3.3-3]..[MQTT-4.3.3-5], `mqtt-v5.0-os.txt:6393-6405`); a PUBACK for a
  QoS 2 identifier is a Protocol Error (§4.13).
- **Measured:** `TestSProbePubackCompletesQoS2`: PUBREC dropped by the mock, PUBACK injected for
  the identifier, `Publish(QoS2)` returns nil, store empty, link still up.
- **Reach:** only a non-conforming broker (or a MITM on tcp://, which can do worse). Not held: a
  broker that lies in its acknowledgements gains nothing it could not get by dropping the
  message; the defect is that the client reports exactly-once success for a QoS 1 handshake.
- **Proposed fix:** record the QoS in the waiter (or in `StoredMessage`, which already carries
  `Publish.QoS`) and treat PUBACK for a QoS 2 entry and PUBREC for a QoS 1 entry as a Protocol
  Error (`protocolError(l, ProtocolErrorReason)`); a store without the fast path needs a lookup
  of the stored packet's QoS, so a `kind` per QoS (`StoredPublish` vs a QoS-aware check through
  `containsStore`) is the cheaper form.
- **Guard:** the probe as regression test (Publish returns an error, the mock records DISCONNECT
  0x82), and its PUBREC-for-QoS-1 twin.
- **Break:** no (an internal waiter class). **Needs coordinator:** no (read path only), unless
  the fix extends `StoredKind`/`containsStore` (then yes, `SessionStore` contract).

### MQ-P1-conc-53 — `Disconnect` from a handler hangs and holds `connMu`

- **Where:** `adapter_tcp.go:808-829`: `Disconnect` holds `connMu` (`:809-810`) and waits for
  `l.wg` (`:821-827`), which includes the read loop (`adapter_tcp.go:595-597`); a handler runs on
  that read loop (`pump.go:376-381`, `client.go:120-128`).
- **Claim:** A handler that calls `c.Disconnect(ctx)` with a context that does not end (e.g. a
  "shutdown" command topic and `context.Background()`) waits for its own goroutine: it never
  returns, the read loop never exits, and `connMu` stays held, so every later `Connect` (any
  goroutine, any context) blocks on the mutex without honouring its context.
- **Reference:** `Disconnect` doc (`adapter_tcp.go:801-807`: "waits — bounded by ctx"); the
  `MessageHandler` contract says "must not block on … locks" but does not name the client's own
  lifecycle calls.
- **Measured:** `TestSProbeDisconnectFromHandler`: no return within 2 s; a concurrent
  `Connect` with a 500 ms context still blocked after 1 s.
- **Proposed fix (smallest):** release `connMu` before the wait (teardown is done; the link
  pointer is already nil, so a following `Connect` is safe), and document in `MessageHandler`
  and `Disconnect` that a handler must not call `Disconnect` with an unbounded context (the
  wait cannot complete from the read loop). Optionally detect the case: `l.handlerSince != 0`
  and the call comes from the dispatch path (a goroutine-local marker set in `dispatchOn`) →
  skip the wait.
- **Guard:** the probe (a `Connect` with a short context returns `context.DeadlineExceeded` or
  succeeds instead of blocking; with the doc-only fix the test asserts the documented bound).
- **Break:** no. **Needs coordinator:** yes (lifecycle contract, `Lifecycle` calls
  `Disconnect`).

### MQ-P1-peer-54 — CONNACK feature-availability flags ignored; resubscribe replay can loop

- **Where:** `adapter_tcp.go:1208-1246` (`buildConnectResult` reads none of 0x28, 0x29, 0x2A);
  `options.go:160-209` (`ConnectResult` has no fields for them); `adapter_tcp.go:740-777`
  (`replaySubscriptions` resends every filter with its identifier, `:764`).
- **Claim:** A subscription registered while the broker supported identifiers (or wildcards,
  or shared subscriptions) is replayed unchanged to a broker that now advertises 0. The broker's
  answer is a DISCONNECT (0xA1 / 0xA2 / 0x9E), the subscription stays registered, and the next
  reconnect replays it again: a reconnect loop with only `mqtt.tcp.server_disconnect` in the log.
  A first `Subscribe` against such a broker costs the whole link instead of a local error.
- **Reference:** v5 §3.2.2.3.11-13 (`mqtt-v5.0-os.txt:3354-3398`): "If the Server receives a
  SUBSCRIBE packet containing Subscription Identifier and it does not support Subscription
  Identifiers, this is a Protocol Error … DISCONNECT with Reason Code of 0xA1"; same for wildcards
  (0xA2) and shared subscriptions (0x9E).
- **Inferred** (read; the mock sets the flags, `test_mock_broker.go:692-704`, but does not act
  on them).
- **Proposed fix:** additive `ConnectResult` fields `WildcardSubAvailable`,
  `SubscriptionIDAvailable`, `SharedSubAvailable` (default true); `Subscribe` refuses locally
  (G's file) and `replaySubscriptions` skips (with one warn) or strips the identifier for a
  subscription the new session cannot carry.
- **Guard:** mock CONNACK with 0x29 = 0 after a subscription with `WithSubscriptionID`: the
  replay sends no identifier (or no SUBSCRIBE) and the link stays up.
- **Break:** no (additive fields). **Needs coordinator:** yes (public `ConnectResult`; shares
  `Subscribe` with G).

### MQ-P1-peer-55 — ping interval from the unclamped keep-alive

- **Where:** `adapter_tcp.go:1139-1145` clamps the CONNECT Keep Alive to 65535 s;
  `adapter_tcp.go:1270-1274` derives the ping interval from `c.cfg.KeepAlive` unclamped.
- **Claim:** For `KeepAlive` above 196 605 s (about 54.6 h) the client pings less often than
  1.5 × 65 535 s, so the broker closes the link ([MQTT-3.1.2-22], `mqtt-v5.0-os.txt:2346-2353`)
  and the client reconnects in a cycle. Caller configuration only; note.
- **Inferred.** **Proposed fix:** clamp `cfg.KeepAlive` to 65535 s in `NewTCPClient` (where the
  floor is applied, `adapter_tcp.go:389-391`). **Guard:** unit test of `effectivePingInterval`
  with `KeepAlive: 100*time.Hour`. **Break:** no. **Needs coordinator:** no.

### MQ-P1-sess-56 — empty ClientID with a persistent session

- **Where:** `adapter_tcp.go:1104-1112` (`ClientID` sent as configured); `adapter_tcp.go:1220`
  (`AssignedClientID` stored in the result only).
- **Claim:** (1) On 3.1.1 an empty `ClientID` with `CleanStart=false` violates [MQTT-3.1.3-7]
  (`mqtt-v3.1.1-os.txt:1813-1814`); the broker refuses (return code 2) on every attempt, a
  reconnect loop where a local check would fail fast like the will-topic check
  (`adapter_tcp.go:459-470`). (2) On 5.0 an empty `ClientID` with `CleanStart=false` and a
  Session Expiry gets a new Assigned Client Identifier on every reconnect, so the session never
  resumes and each abandoned broker session lingers for the expiry.
- **Inferred.** **Proposed fix:** (1) refuse locally with `ErrProtocolViolation`; (2) reuse
  the Assigned Client Identifier for later connects of the same `TCPClient`, or document that a
  resumable session needs a fixed `ClientID`. **Break:** no. **Needs coordinator:** yes (connect
  contract).

### MQ-P1-conc-57 — TLS teardown delays waiter release by up to 5 s

- **Where:** `adapter_tcp.go:899-929`: inside `closeOnce`, `l.conn.Close()` (`:903`) runs before
  `failAllWaiters`/`quota.fail` (`:919-920`). For a `*tls.Conn` with no write in flight, `Close`
  sends close_notify under a 5 s write deadline (`$GOROOT/src/crypto/tls/conn.go:1444-1449`,
  `:1470-1481`, Go 1.27.4).
- **Claim:** On a TLS link whose peer stopped reading (the half-open case the watchdog exists
  for), the teardown blocks up to 5 s in `Close`; every parked `Publish`/`Subscribe` and every
  quota waiter is released that much later, and concurrent `teardownLink` callers wait on the
  `sync.Once`. Bounded; note.
- **Inferred** (read of the Go source). **Proposed fix:** close the stop channel, then
  `failAllWaiters`/`quota.fail`/`link.Store(nil)` (order kept), then `conn.Close()` last; the
  comment's invariant (poison before clearing the pointer) is unchanged.
  **Guard:** hard to make deterministic; a TLS mock whose peer stops reading and a waiter that
  must fail within 1 s. **Break:** no. **Needs coordinator:** no.

### MQ-P1-bound-58 — no lower bound on the broker's Maximum Packet Size

- **Where:** `adapter_tcp.go:1192-1205` rejects only 0; `writeFrame` returns `ErrPacketTooLarge`
  pre-wire (`:857-859`); `sendAckReason` logs it and goes on (`pump.go:611-617`);
  `keepAliveLoop` tears down on any ping write error (`pump.go` keep-alive, `writeFrame` error
  branch).
- **Claim:** A CONNACK Maximum Packet Size of 1 makes every PINGREQ unsendable (teardown each
  ping interval, reconnect cycle); 2-3 make every 5.0 PUBACK/PUBREC (4 bytes) unsendable, so
  inbound QoS 1/2 is never acknowledged while the link stays up. The specification sets no
  minimum, so this is a conforming-but-useless broker or a hostile one; note.
- **Inferred.** **Proposed fix:** refuse a CONNACK whose Maximum Packet Size is below the
  client's largest fixed-size control packet (a 5.0 DISCONNECT with reason, 4 bytes) as
  `refuseConnack` does for 0, or document. **Break:** no. **Needs coordinator:** no.

### MQ-P1-doc-59 — the lock-order paragraph does not match the code

- **Where:** `adapter_tcp.go:299-317`; acquisitions traced (below).
- **Claim:** (1) "no lock is ever held across a blocking channel receive or a socket write" is
  false by design for two locks: `link.sendMu` is held across the socket write
  (`adapter_tcp.go:851-875`), and `connMu` across the dial, the CONNACK read, the replay writes
  (`:445-600`) and `Disconnect`'s DISCONNECT write and wait (`:809-829`). (2) The chain
  `connMu → quota.mu → ids.mu → store.mu → waitersMu → link.sendMu` reads as a nesting order,
  but apart from `connMu` no lock nests: each is released before the next is taken, and
  `applySession` takes them in reverse (`store.mu` → `ids.mu` → `store.mu` → `quota.mu`,
  `:652-663`) without harm. (3) Two lock-like holders are missing: `link.closeOnce` (a
  `sync.Once` holds its mutex while `teardownLink`'s body runs and takes `waitersMu`, then
  `quota.mu`, and blocks in `conn.Close`, see conc-57) and the `memStore` mutex behind
  `store.mu`; and `subsMu` is said to be independent, which holds.
- **Trace (every acquisition at HEAD):** `connMu` → Connect (`:445`), Disconnect (`:809`), never
  elsewhere (grep). Under `connMu`: `store.mu`, `ids.mu`, `quota.mu` (applySession, sequential),
  `subsMu` (replaySubscriptions `:741-744`, released before `ids`), `waitersMu`
  (`registerWaiter`), `sendMu` (`writeFrame`), `closeOnce` → `waitersMu`, `quota.mu`
  (teardown). Publish path (`publish.go:95-130`): `quota.mu`, `ids.mu`, `store.mu`, `waitersMu`,
  `sendMu`, each released before the next. Read loop: `store.mu` (`storeContains`/Delete/Save),
  `ids.mu`, `quota.mu`, `waitersMu` (`signalWaiter` releases before logging and sending,
  `adapter_tcp.go:979-1000`), `sendMu`, `subsMu` (dispatch, released before handlers,
  `pump.go:690-764`). Keep-alive: `sendMu`, then `closeOnce`. `failAllWaiters` sends
  non-blocking on buffered channels under `waitersMu` (`:1005-1015`). No cycle exists; no
  deadlock found.
- **Proposed fix:** rewrite the paragraph: `connMu` is the only nesting lock (outermost, held
  across dial, CONNACK, replay and Disconnect's write/wait); `closeOnce`'s body takes
  `waitersMu` then `quota.mu`; every other lock is a leaf never held while another is
  acquired; `sendMu` is held across the socket write, bounded by the AckTimeout deadline.
  **Break:** no. **Needs coordinator:** no (phase 3 docs may take it).

### MQ-P1-doc-60 — Clean Start / Session Present citation

- **Where:** `adapter_tcp.go:526-534`: "[MQTT-3.2.2-4] (MQTT 3.1.1 §3.2.2.2): a CONNECT carrying
  Clean Start / Clean Session = 1 obliges the broker to answer with Session Present = 0 … the
  client MUST close the connection."
- **Claim:** In 3.1.1, [MQTT-3.2.2-4] is "If a server sends a CONNACK packet containing a
  non-zero return code it MUST set Session Present to 0" (`mqtt-v3.1.1-os.txt:2017-2018`); the
  Clean Session rule is [MQTT-3.2.2-1] (`:1999`), and 3.1.1 lets the client "choose whether to
  proceed with the Session or to disconnect" (`:2010-2016`). In 5.0 the server rule is
  [MQTT-3.2.2-2] (`mqtt-v5.0-os.txt:3051-3054`) and the client MUST close is [MQTT-3.2.2-4]
  (`:3062-3065`), which fits. The behaviour (close on both dialects) is defensible; the
  citation is not. (P's file `protocol/connect.go:166` cites "[MQTT-3.2.2-4] (v5)" for the
  refused-CONNACK rule, which is v5 [MQTT-3.2.2-6], `mqtt-v5.0-os.txt:3072-3074`: for P / cite.)
- **Proposed fix:** "[MQTT-3.2.2-2] / [MQTT-3.2.2-4] (5.0); 3.1.1 [MQTT-3.2.2-1], where closing
  is the client's choice (§3.2.2.2)". **Break:** no. **Needs coordinator:** no (phase 3 cite).

### MQ-P1-err-61 — a CA block that does not parse does not wrap `ErrInvalidCAFile`

- **Where:** `tls_config.go:106-109` (`fmt.Errorf("mqtt: tls: CA file %s: PEM block %d: %w", …,
  err)` wraps the x509 error only); `errors.go:45-48` documents `ErrInvalidCAFile` for "a CA
  file that holds no certificate, or a PEM block that is not one"; `:104` and `:113` wrap it.
- **Claim:** A caller testing `errors.Is(err, ErrInvalidCAFile)` misses the corrupt-certificate
  case, the most likely CA-file mistake after a wrong path. The unreadable-file case (`:92`) is
  defensibly separate (`fs.ErrNotExist` is reachable). Note.
- **Proposed fix:** `fmt.Errorf("%w %s: PEM block %d: %w", ErrInvalidCAFile, path, n, err)`.
  **Guard:** a case in `tls_config_ca_test.go` with a CERTIFICATE block of garbage bytes.
  **Break:** no (additive wrap). **Needs coordinator:** yes (`tls_config.go`).

## Read and found sound

- **CONNACK handling:** non-CONNACK first frame wraps `ErrProtocolViolation`
  (`adapter_tcp.go:505-508`); reason ≥ 0x80 → `*ReasonError` with the escaped Reason String
  (`:513-516`, data-20); 3.1.1 return codes 1-5 mapped, others `UnspecifiedError`
  (`protocol/connect.go:176-186`); Session Present with a refusal is malformed (decoder);
  Clean Start + Session Present = 1 refused with 0x82 on 5.0 and a plain close on 3.1.1
  (`:525-538`, `refuseConnack` `:614-621`); the negotiated result is stored only after the
  replay succeeded (`:578-592`).
- **Receive Maximum (outbound):** quota seeded with Receive Maximum minus the in-flight replay
  set (`:652-690`), generation-checked releases (`session.go:332-339`, `:234-242`); 3.1.1 uses
  `MaxInflight`. **Inbound:** QoS 2 exchanges begun on this link counted per link, 0x93 above
  the advertised maximum (`pump.go:315-372`, flow-60).
- **Maximum Packet Size:** advertised in CONNECT (`:1124-1126`), enforced on read
  (`ReadFrame` cap), 0x95 on 5.0, 3.1.1 skip path (decision 24) reads past and acks with the
  dedup record, `isStopping` before the Save (read-61), outstanding pings reset; outbound limit
  enforced pre-wire in `writeFrame` (`:857-859`).
- **Server Keep Alive:** used even below the floor, 0 switches pings off
  (`:1263-1275`); with pings off, half-open detection falls back to the OS TCP keep-alive that
  `net.Dialer{}` enables by default (15 s idle / 15 s interval / 9 probes, `$GOROOT/src/net/dial.go:18-27`).
- **Watchdog:** counts before the write, two unanswered pings, names a blocked handler; writes
  bounded by the AckTimeout deadline so a non-reading peer cannot hold `sendMu`.
- **Topic aliases:** 0 / above our maximum / unknown → 0x94 (`pump.go:290-308`); the table is
  per link (`[MQTT-3.3.2-7]` scope) and bounded by the caller's `TopicAliasMaximum`.
- **Inbound QoS:** QoS 1 dispatched then PUBACK, not on a dead link; QoS 2 method A with the
  store record, re-PUBREC on duplicate, PUBREL with no record → PUBCOMP 0x92; malformed
  PUBLISH/acks/SUBACK/UNSUBACK → 0x81 teardown; unknown acks rate-limited.
- **Subscription identifiers:** stamped copies only to matching identified subscriptions whose
  filter matches; unstamped copies only to unstamped subscriptions (data-22).
- **Ack matching:** by identifier and class (a SUBACK cannot complete a Publish), stale
  frames on a torn-down link dropped (`pump.go:56-71`), releases against the link's
  generations.
- **Broker DISCONNECT / AUTH:** DISCONNECT at any time → teardown, reason logged as a number;
  AUTH → 0x82 (no enhanced auth sent); CONNECT/CONNACK/SUBSCRIBE/PINGREQ from the broker → 0x82.
- **Teardown and waiters:** exactly once (`closeOnce`), poison before clearing the pointer,
  waiters failed, quota failed, lost signal only when not graceful; a never-published replay
  link only closes its socket; `awaitResubscribe` exits on `l.stop` and frees its identifier.
- **Goroutines and timers per link:** read loop, keep-alive loop and one `awaitResubscribe`
  per replayed filter, all in `l.wg`; ticker and `waitAck` timer stopped; `context.AfterFunc`
  stopped. The detached `l.wg.Wait` goroutine of a `Disconnect` whose ctx expired lives as long
  as a blocked handler (conc-20, carried to phase 2 X3).
- **TLS:** default config TLS 1.2 floor and system roots; caller config cloned, empty
  `ServerName` filled from the URL host (IP literals included), verification-off and
  plaintext-with-TLS-config and plaintext-password warnings without values; `ErrInsecureWithCA`;
  `RootCAs` replaces the system roots only when a CA file is given; non-certificate PEM blocks
  rejected without echoing their content; client certificates pass through `Clone`.
- **Credentials in logs/errors:** CONNECT encode errors name lengths or rules, never values
  (`protocol/wire.go:281-310`); `connected` logs `u.Redacted()`; `TCPConfig`/`*TCPClient`
  `String`/`GoString`/`LogValue` redact Password, URL userinfo and CONNECT User Property values;
  `Will` and `TLSConfig` print as pointers; `brokerURLError` redacts (leak-18).
- **Lock order:** traced in doc-59; no nesting except `connMu` and the `closeOnce` body, no
  cycle.

## Carried rows from phase 0

### MQ-P0-peer-03 (low) — confirmed, reach narrowed; ordering given

- **Re-read at HEAD:** `publish.go:116-130` (Acquire → `Save` `:123` → `registerWaiter` `:129`
  → `writeFrame` `:130`), failure block `:131-178` (releases at `:171-173`), `completeOutbound`
  `pump.go:451-463` (Delete, `ReleaseAt`, `releaseAt`, then `signalWaiter`).
- **Window 1 (Save → registerWaiter):** a PUBACK for the stored identifier deletes the entry,
  frees identifier and permit, finds no waiter (debug only); the waiter registered afterwards
  is never resolved and `Publish` times out for an acknowledged message (phase-0 probe 3).
  Only a broker that acknowledges what it has not received reaches it; identifiers are
  sequential (`session.go:207-208`), so it can predict them.
- **Double release on a failed write:** confirmed by reading, but its effect is smaller than
  phase 0 assumed. A wire-level failure tears the link down inside `writeFrame`
  (`adapter_tcp.go:876-877` → `quota.fail` `:920`) before `publish.go:171-173` run, so the
  surplus permit lands on a failed quota that the next `quota.reset` overwrites absolutely
  (`session.go:359-366`): no over-credit survives. Only the pre-wire `ErrPacketTooLarge` return
  (no teardown, `adapter_tcp.go:857-859`) keeps a +1 credit until the next reconnect. The
  identifier half is a no-op unless the 65 535-wide cursor wrapped in between.
- **Lock-order verdict for "register before Save":** safe. Proposed ordering:
  `quota.acquire` → `ids.Acquire` → `registerWaiter(id, ackClassPublish)` → `store.Save` →
  `writeFrame`. Each lock is released before the next is taken (doc-59), so the swap creates no
  nesting and no cycle; the lock-order paragraph's sequence sentence ("saves to the store,
  registers a waiter") changes with it.
  - With the waiter first, an acknowledgement that arrives before `Save` finds no stored entry
    and takes the `ack_unknown_id` branch (`pump.go:452-455`) without touching anything; the
    waiter then resolves through the broker's real acknowledgement. Do **not** let
    `completeOutbound` signal a waiter whose entry is absent (phase 0's second half): that would
    complete an exchange whose `Save` is still to come and leave an orphan stored entry that
    replays and holds a permit.
  - `Save` failure: `removeWaiter(id, ch)` **before** `ids.ReleaseAt` (the reason given at
    `publish.go:359-366` for `requestAck`).
  - Write failure: gate the release block on the entry still being present —
    `if c.quota.generation() == quotaGen && c.storeContains(id, StoredPublish) { Delete; ReleaseAt; releaseAt }`.
    `completeOutbound`/`handlePubrec` delete before they release, so a missing entry means the
    read loop owns (or already did) the release. A residual window remains between the two
    `storeContains` checks (same class as the accepted residual at `publish.go:150-163`; the
    `SessionStore` contract has no compare-and-delete).
- **Guard:** with `gatedStore` (`review_round4_test.go:311`) hold `Save`, inject PUBACK for the
  predicted identifier, release `Save`; the broker's own PUBACK follows: `Publish` must return
  nil (red today: AckTimeout). For the gate: a forced pre-wire `ErrPacketTooLarge` after an
  injected ack → `quota.avail` unchanged.
- **Break:** no. **Needs coordinator:** yes (flow-control accounting is a `CLAUDE.md` behaviour
  contract).

### MQ-P0-err-10 (note) — direct unit test proposed and run

- `validateConnackLimits` (`adapter_tcp.go:1192-1205`) is still unreachable through `Connect`
  (the decoder rejects 0 for both properties). The proposed test is
  `TestSProbeValidateConnackLimits` (`S-probe/s_probe_test.go`): 5.0 with no properties → nil;
  Receive Maximum 0 → error; Maximum Packet Size 0 → error; both 1 → nil; 3.1.1 with Receive
  Maximum 0 → nil (ignored); every error `errors.Is(…, protocol.ErrProtocolViolation)`.
  **Measured:** passes at HEAD. Bite: replacing either `== 0` with `== 1` turns its case red.
  Place it next to `review_round1_test.go:99` (the comment that names the function).
  If bound-58 is taken, the same test grows the lower-bound cases.

## Held check

No finding here is held: each either needs a caller configuration (sess-50, sess-51, sess-56,
peer-55, conc-53) or a broker behaviour (peer-52, peer-54, bound-58) that gives a hostile
broker nothing beyond what refusing or dropping traffic already gives it. MQ-P0-peer-21 is not
touched.
