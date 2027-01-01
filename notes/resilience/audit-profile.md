# Resilience profile

What a resilience audit of this module starts from. It is the input of the
owner's `resilience-audit` method, which several repositories share and which
is kept outside this one. The page describes structure, promises and
decisions. It never names an open finding.

go-mqtt is a library without a process. "State" is what it keeps in memory or
asks the host and the broker to keep; "events" are what it promises the host to
survive. "Not stated" means that neither the documentation nor the code answers
the question. Read at v1.10.0.

## What a user would lose

A Home Assistant user meets this module through a bridge. If it fails, every
device of that bridge shows as unavailable or stays on an old value, and
commands from Home Assistant do not arrive. Nothing is lost on disk: the module
writes no file. A QoS 1 or 2 message that is not yet acknowledged when the
process ends is lost.

## State

| State | Where it is kept | Written when | Can it be recreated | Version mark | Code |
| --- | --- | --- | --- | --- | --- |
| Unacknowledged QoS 1/2 messages, PUBRELs, inbound QoS 2 ids | memory of one `TCPClient` | before the message is written to the wire; deleted at the last acknowledgement | no; kept over a reconnect, gone with the process | none, never leaves the process | `memStore`, `SessionStore` in `session.go` |
| Packet ids and send quota | memory | on every QoS 1/2 publish; set up again on connect | yes, from the store | none | `applySession` in `adapter_tcp.go` |
| Subscriptions with handler, options, identifier | memory | on `Subscribe` and `Unsubscribe` | kept over a reconnect; the host subscribes again after a process start | none | `subscription`, `replaySubscriptions` in `adapter_tcp.go` |
| Client id assigned by the broker | memory | on connect | by the next connect | none | `assignedID` in `adapter_tcp.go` |
| Session of the client | broker | with `CleanStart` false and, on MQTT 5.0, `SessionExpirySeconds` above 0 | yes, empty | belongs to the broker | `TCPConfig` in `adapter_tcp.go` |
| Last will | broker, for one connection | on every connect | yes, from the configuration | none | `TCPConfig`, `Will` |

The `SessionStore` contract: `Save` keeps the sequence of a key that exists,
`Delete` of an absent key does nothing, `All` returns rising sequence order,
calls are safe side by side and return promptly. The type is exported, but no
configuration accepts one; it is marked deprecated since v1.9.0.

## Supported upgrades

| From | To | Way back | Where it is promised |
| --- | --- | --- | --- |
| Stored state: none written by any release, so there is nothing to convert | any | nothing to convert | not stated as a promise; `session.go` exists since v1.0.0 and keeps memory only |
| v0.x | v1.0: breaking API, MQTT 5.0 becomes the default, `CleanSession` becomes `CleanStart`, `Subscribe` waits for the SUBACK | not stated | `MIGRATION.md` |
| v1.x | later v1.x: SemVer | not stated | `CLAUDE.md`, "Consumers and Compatibility" |
| module path `github.com/SukramJ/go-mqtt` (before v1.8.0) | `sukramj.dev/go-mqtt` (since v1.8.0) | not stated | `CHANGELOG.md` |

Changes of behaviour inside v1 that matter on an upgrade: since v1.9.0 the first
connect of every `TCPClient` is a clean start; since v1.10.0 `MaxInflight` also
counts on MQTT 5.0. The oldest version from which an upgrade is supported: not
stated. `SECURITY.md` gives fixes only to the latest release.

## Decided by the owner

Decided on 2027-01-01. Where a table on this page says "not stated" on one of these
points, the documentation does not state it yet and this decision counts.

- **Upgrade:** from every release. Versions may be skipped. A step by hand is allowed
  where the documentation names it, for example a renamed option.
- **Way back:** only with a copy made before the update. An older release must not
  silently damage newer data. Ways back that are already documented stay valid.
- **Power cut, full disk, missing peer:** what was confirmed stays, files stay
  readable, and the service goes on without a person or a restart. A library
  must make this possible for its host.

## Dependencies

| Needs | If it is gone at start | If it goes while running | Code |
| --- | --- | --- | --- |
| MQTT broker | `Lifecycle.Start` returns the error of its one attempt; `ConnectWithRetry` tries again with 1 s to 30 s between attempts, also after a refusal | publishes return `ErrConnectionLost` or `ErrNotConnected` at once; the loop reconnects with 1 s to 30 s and jitter, or at once after a connection of at least `FlapWindow` (10 s) | `lifecycle.go` |
| Network and DNS | as above; `DialTimeout` 10 s covers dial, TLS and CONNACK | missing answers to two pings end the connection; the host name is looked up again at each dial | `keepAliveLoop` in `adapter_tcp.go` |
| CA file of the broker | `NewClientTLSConfigWithCA` returns an error | the file is read once; a new CA needs a new configuration | `NewClientTLSConfigWithCA` |
| Broker that is up but does not acknowledge | not applicable | `AckTimeout` 20 s per wait; a stalled send quota closes the link; `Breaker` refuses publishes after 5 failures and probes after 30 s | `publish.go`, `breaker.go` |

## Promises

| Event | What the documentation promises | Where |
| --- | --- | --- |
| Connection lost | the client reconnects, sends stored messages first, in order and within the new Receive Maximum, then subscribes again with the same options | `README.md`; `Lifecycle` and `TCPClient` docs |
| A subscription is refused after a reconnect | reported to `OnResubscribeError`; it stays registered and is tried again on the same connection, 1 s to 5 min apart, and at the next reconnect | `TCPConfig.OnResubscribeError` |
| Broker lost the session | the stored messages and ids are reset, subscriptions are made again | `SessionStore` doc |
| Process restart | the old broker session is not resumed | `README.md`, `TCPConfig.CleanStart` |
| Publish while offline | fails at once; there is no offline queue | `CLAUDE.md`, non-goals |
| Publish cut by a drop | the caller gets `ErrConnectionLost`; a stored message can still be sent later, so a repeat by the caller can arrive twice | `Publish` doc |
| Abrupt end of the process | the broker publishes the will | `README.md`, Last Will and Testament; `Disconnect` doc |
| Clean stop | DISCONNECT is sent, so no will; the host publishes its own offline state first | `Disconnect` doc |
| Circuit breaker after a drop | the host calls `Breaker.Reset` from `Lifecycle.OnConnect` | `README.md`, `Breaker` doc |
| A handler panics | it is caught and logged, the message is acknowledged | `MessageHandler` doc, `callHandler` |
| A handler or a lifecycle callback blocks | handlers run in the read loop and callbacks in the reconnect loop; both must return promptly, and a callback must not call `Stop` | `MessageHandler`, `Lifecycle` docs |
| Months of running | not stated | |

## Growth

| What grows with time or use | Limit | Code |
| --- | --- | --- |
| Messages in flight | the broker's Receive Maximum, `MaxInflight`, and 65535 packet ids (`ErrPacketIDExhausted`) | `quotaSize`, `idAllocator` |
| Inbound packet | `MaximumPacketSize`, default 1 MiB | `TCPConfig` |
| Inbound QoS 2 ids | the client's Receive Maximum when set | `pump.go` |
| Topic aliases | `TopicAliasMaximum` | `TCPConfig` |
| Subscriptions | not stated; as many as the host makes | `adapter_tcp.go` |
| Log lines caused by the peer | the first 10, then every 1000th | `warnPeerNoise` |
| Goroutines waiting for a replayed SUBACK | two per subscription, until the SUBACK or the end of the connection; at most 9 when the broker never answers | `replaySubscriptions`, `restoreOnLink` |

## Checks that already run

| Check | Covers | Does not cover |
| --- | --- | --- |
| `test` job: `TestLifecycleFlappingBrokerIsDamped`, `TestLifecycleStableConnectionReconnectsImmediately` | the delays between reconnects, with a fake connection and partly a fake clock | a real broker; `ConnectWithRetry` |
| `test` job: `TestUnansweredResubscribeIsReported`, `TestBlockedHandlerDoesNotPoisonNextSession` | a silent or late SUBACK; a handler that blocks over a connection loss, with a scripted broker | a handler that never returns |
| `e2e` job: `TestLifecycleReconnectAndResubscribe`, `TestLifecycleLastWillOnAbruptDrop` | reconnect, subscription and will when a proxy cuts the connection to a real Mosquitto | a restart of the broker; a broker that lost its data |
| `e2e` job: `TestSessionResumptionQueuedMessage`, `TestSessionQoS2FlightAcrossSever` | a resumed session and a QoS 2 message in flight, same client object | a new process; a broker restart |
| `fuzz-smoke` job | short fuzz runs of the decoders | connection handling |
| `lint`, `cover-check`, `vuln` jobs | static checks, coverage gate, known vulnerabilities | behaviour in an outage |

No check was found that runs for hours or counts goroutines or memory over many
reconnects.

## Accepted by decision

| Limit | Where it is recorded |
| --- | --- |
| No session store on disk and no offline queue | `CLAUDE.md`, non-goals |
| A stored message that is sent again carries its full message expiry | `Publish` doc |
| Handlers run in the read loop | `MessageHandler` doc, `notes/security/audit-profile.md` |
| A copy without the identifier of an identified subscription is dropped | `dispatch` in `pump.go`, `notes/security/audit-profile.md` |

## Slices

| # | Slice (event, process) | Files | Catalogue topics | Last audit |
| --- | --- | --- | --- | --- |
| 1 | The broker or the network goes and comes back, once or for months, bridge process | `lifecycle.go`, `adapter_tcp.go`, `session.go`, `publish.go`, `pump.go`, `breaker.go` | E, F, H, I, L | 2027-01-01, 18e4e64 |
| 2 | Start and stop, and a handler or callback that blocks, bridge process | `lifecycle.go`, `adapter_tcp.go`, `pump.go`, `client.go` | D, G, I | 2027-01-01, 18e4e64 |
