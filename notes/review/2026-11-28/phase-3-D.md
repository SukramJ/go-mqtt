# go-mqtt review, phase 3, unit D (docs and supply)

- **Unit:** D, docs and supply chain. Reviewer: one Opus agent, 2026-11-29, read-only.
- **HEAD:** `f109b2d` (phase-2 merge #44), branch `review/p3`. Every `file:line` is at this HEAD.
- **Read:** `README.md` (329 lines), `CHANGELOG.md` Unreleased in full (`:6-265`) plus the
  1.7.0/1.8.0 headings, `MIGRATION.md` (186), `CLAUDE.md` (639), `AI_POLICY.md` (82);
  `SECURITY.md` does not exist. `protocol/doc.go`, `protocol/errors.go`, `go doc -all .`
  (1 132 lines) and `go doc -all ./protocol` (761 lines), checked against the code they
  describe (`adapter_tcp.go`, `pump.go`, `publish.go`, `session.go`, `lifecycle.go`,
  `breaker.go`, `options.go`, `client.go`, `errors.go`, `protocol/{subscribe,publish,connect,
  control,reason,properties}.go`). Supply: the four workflows, `dependabot.yml`,
  `CODEOWNERS`, `.githooks/pre-commit`, `.golangci.yaml`, `Makefile`, `.claude/settings.json`,
  `.claude/agents/*.md`. Consumers' `go.mod` and `CleanStart` call sites (evidence only).
- **Measured:** repository settings by `gh api` GET (branch protection, rulesets, Actions
  permissions and allow-list, workflow token default, private vulnerability reporting,
  immutable releases, security and analysis, open alerts, environments, secrets, hooks,
  collaborators); last runs on `main`; `yamllint` over `.github/` (no `key-duplicates`
  errors). Probe tests in
  `/tmp/claude-1000/-home-markus-Dokumente-GitHub/be776e20-824b-4c7e-96d5-115783da77b6/scratchpad/p3/D-probe/zz_probe_D_test.go`
  (`GOMAXPROCS=1 go test -p 1 -count=1 -run TestProbeD -v .`, both green, they log what they
  measure):
  - `TestProbeDSubscriptionIDOnV311IsRefused`: on a v3.1.1 link `Subscribe(..., WithSubscriptionID(7))`
    returns `mqtt: protocol violation: subscription identifiers require MQTT 5.0`.
  - `TestProbeDV5AgainstV311OnlyBroker`: a v5 client answered with a 3.1.1 CONNACK refusing
    protocol level 5 (`20 02 00 01`) gets `mqtt: malformed packet: truncated byte`, not a
    `*ReasonError`.
- Not judged here: specification citations (unit C), test quality (unit A).

## Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P3-doc-50 | low | open | No README "Security" section and no `SECURITY.md` (carried doc-20, data-21) |
| MQ-P3-doc-51 | low | open | `CHANGELOG.md` Unreleased has no "Security" section; the security fixes of phases 0–2 read as behaviour changes with no impact stated (incl. the peer-50 line) |
| MQ-P3-doc-52 | low | open | `protocol/doc.go:63-75` still describes the pre-phase-0 property bound (carried MQ-P1-doc-01) |
| MQ-P3-doc-53 | note | open | The lock-order paragraph on `TCPClient` does not match the code (carried MQ-P1-doc-59) |
| MQ-P3-doc-54 | low | open | `Publish` does not say that an error after the write leaves the outcome open (carried MQ-P1-doc-104) |
| MQ-P3-doc-55 | low | open | `ReasonError` example does not compile; the doc omits Connect, Unsubscribe, 3.1.1 (carried MQ-P1-doc-112) |
| MQ-P3-doc-56 | low | open | `protocol/errors.go` says every decode failure wraps `ErrMalformedPacket`; an unsupported `Version` yields `ErrProtocolViolation` from every decoder (carried implementer note) |
| MQ-P3-doc-57 | low | open | `WithSubscriptionID` / `SubscribeOption` docs say the option has no effect on 3.1.1; it is refused (measured) |
| MQ-P3-doc-58 | low | open | `MessageHandler` does not say the `*Message` is shared by every handler and must be read-only (carried MQ-P2-data-50) |
| MQ-P3-doc-59 | note | open | `Message.PayloadFormatUTF8` reads as a property of the payload; it is the publisher's claim (carried MQ-P2-data-52) |
| MQ-P3-doc-60 | note | open | README says mixing stamped and unstamped subscriptions is supported; against EMQX 5.8.6 it misroutes (carried MQ-P2-data-150) |
| MQ-P3-doc-61 | note | open | `AckTimeout` does not say when the stall close happens and when it never does (carried MQ-P2-peer-06, -peer-168) |
| MQ-P3-doc-62 | note | open | "Replay in order" is the order of `Save`, not of the wire (carried MQ-P2-sess-108); README omits decision 34 |
| MQ-P3-doc-63 | note | open | `OnStateChange` does not say what a panic does (carried MQ-P2-conc-111) |
| MQ-P3-doc-64 | note | open | `OnResubscribeError` reports arrive concurrently and unordered (carried MQ-P2-conc-113) |
| MQ-P3-doc-65 | note | open | Breaker docs do not say one drop under load opens the circuit (carried MQ-P2-api-112) |
| MQ-P3-doc-66 | note | open | `SessionStore` doc: no "must not block"; `pump.go:537` calls a pluggable store "explicitly supported" while none can be plugged in (carried MQ-P2-conc-169) |
| MQ-P3-doc-67 | note | open | `TCPConfig`: alias-table memory bound, `MaximumPacketSize` on 3.1.1, `KeepAlive` ceiling undocumented (carried MQ-P0-bound-19) |
| MQ-P3-doc-68 | low | open | `CLAUDE.md` stale against HEAD: fuzz scope (carried MQ-P0-test-05 rest), CI jobs, auto-merge, release trigger, replay ctx, consumer pins, rounds |
| MQ-P3-doc-69 | low | open | `MIGRATION.md`: v5-vs-3.1.1 broker claim false (measured), old module path, "topic-alias state" |
| MQ-P3-doc-70 | low | open | `Lifecycle.Start` and `ConnectWithRetry` docs misstate their return contract |
| MQ-P3-doc-71 | note | open | Doc links to unexported identifiers; `ConnectionNotifier` ignores `FlapWindow` |
| MQ-P3-doc-72 | note | open | `AI_POLICY.md` names templates that do not exist and an incomplete gate list |
| MQ-P3-sup-50 | note | open | Workflow hygiene: auto-merge job without `timeout-minutes`; codeql comment names a nonexistent `build` job; misplaced yamllint `disable-line` |
| MQ-P3-sup-51 | note | open | `pre-commit` re-stages whole files after formatting (partially staged hunks get committed); `go build` comment wrong |
| MQ-P3-sup-52 | note | open | `make test` uses `-timeout=60s`, CI `120s`; `CLAUDE.md` documents the 60 s |

Counts: high 0, medium 0, low 11, note 15 (26). Held: none.

## Findings

### MQ-P3-doc-50 — no security statement (low)

- **Where:** `README.md` (no section between `:225` and `:316`); no `SECURITY.md`
  (`ls`). Private vulnerability reporting is on (`gh api repos/SukramJ/go-mqtt/private-vulnerability-reporting`
  → `{"enabled":true}`), but nothing in the repository points to it.
- **Claim:** a consumer cannot find the trust model (decision 6), that `tcp://` sends the
  password and messages in clear, what a publisher controls in a `Message`, how large an
  inbound packet can be per dialect, or how to report a vulnerability. The per-field facts
  exist (`client.go:59-67`, `adapter_tcp.go:1841-1847`, `pump.go:88-133`) but nowhere in one
  place a reader looks first.
- **Proposed fix (exact text).** README, new section after "Wiring helpers":

  ```markdown
  ## Security

  **Trust model.** The code that configures the client — `TCPConfig`, the
  handlers and callbacks — is trusted. The broker, the network on a `tcp://`
  link and every client that can publish to a topic you subscribe to are not:
  every byte the client reads is treated as untrusted input, and its decoders
  are bounds-checked and fuzzed.

  - **`tcp://` is plaintext.** The password and every message cross the
    network readable and alterable. Use `tls://` beyond a trusted host. The
    client logs `mqtt.tcp.plaintext_credentials` when it sends a password over
    `tcp://`, and `mqtt.tcp.tls_verification_disabled` when certificate
    verification is off. Userinfo in `BrokerURL` is not used to log in; set
    `Username` and `Password`.
  - **Handlers receive publisher data.** Every `Message` field is set by the
    publisher or the broker. Strings are well-formed UTF-8 without U+0000 but
    may hold control characters; `Payload` is arbitrary bytes;
    `PayloadFormatUTF8` is the publisher's claim, not a check. Validate before
    acting, and log fields through a structured logger, never verbatim. On
    MQTT 5.0 a message whose topic or string properties break the encoding
    rules is refused (PUBACK/PUBREC 0x80) and reaches no handler; on MQTT
    3.1.1 it ends the connection.
  - **Size limits.** `MaximumPacketSize` (1 MiB when zero) caps every inbound
    packet before memory is allocated for it. On MQTT 5.0 the client
    advertises it, and a larger packet ends the connection (DISCONNECT 0x95).
    MQTT 3.1.1 cannot advertise a limit: a larger PUBLISH is read past,
    acknowledged and dropped (`mqtt.tcp.oversized_publish_dropped`); any other
    larger packet ends the connection. A property block keeps at most 1024
    User Properties and 1024 Subscription Identifiers. The topic-alias table
    holds at most `TopicAliasMaximum` topics per connection.
  - **Credentials stay out of logs and errors.** `TCPConfig` and `TCPClient`
    format with the password, the `BrokerURL` userinfo and the CONNECT User
    Property values redacted; a `BrokerURL` that does not parse is reported
    without its userinfo.

  Report a vulnerability privately, see [SECURITY.md](./SECURITY.md).
  ```

  `SECURITY.md` (new):

  ```markdown
  # Security policy

  ## Supported versions

  Only the latest release of `sukramj.dev/go-mqtt` receives fixes.

  ## Reporting a vulnerability

  Report it privately through GitHub's private vulnerability reporting:
  <https://github.com/SukramJ/go-mqtt/security/advisories/new>. Do not open a
  public issue. Include the version, the protocol version (3.1.1 or 5.0), and
  the bytes or steps that reproduce it.

  ## Scope

  In scope: anything a broker, the network on a `tcp://` link, or a publisher
  on a subscribed topic can do to a client — a crash, a hang, unbounded
  memory or CPU, a wrong delivery, a leaked credential. Out of scope: the
  consequences of a caller's own configuration (`tcp://` with a password,
  `InsecureSkipVerify`), which the client logs but allows. The trust model is
  in the README's "Security" section.
  ```

  The supported-versions line follows decisions 3 and 8; a response-time promise is the
  owner's to add or leave out.
- **Guard:** none (doc). **Break:** no. **Coordinator:** yes (a security statement and
  credentials text).

### MQ-P3-doc-51 — the Unreleased section hides its security fixes (low)

- **Where:** `CHANGELOG.md:6-265`. Earlier releases use a `### Security` heading
  (`CHANGELOG.md:291`); Unreleased has only Added and Changed.
- **Claim:** the release notes are the body of the GitHub Release (`release-on-tag.yml:59-94`)
  and the only advisory the eight consumers get (decision 22: one tag, no patch release).
  Every fix that closed a broker- or publisher-reachable path is listed, but as a behaviour
  change with no statement of who could trigger it or what it did, so a consumer cannot judge
  the upgrade's urgency. Each now public (`phase-2-register.md:24-28`):
  - MQ-P2-peer-50 (high): `:62-67` "no longer closes the connection with 0x81" does not say
    that any publisher on a subscribed topic could end the client's connection, again on every
    redelivery or retained replay.
  - MQ-P1-bound-105 (high): `:73-80` does not say a broker that withheld acknowledgements
    blocked every QoS 1/2 `Publish` without bound.
  - MQ-P0-bound-20 (medium): `:182-190` (3.1.1 oversized PUBLISH) does not say a publisher
    could end the connection, a retained one on every reconnect.
  - MQ-P0-bound-21: `:19-24` does not say a 1 MiB PUBLISH could cost tens of MB.
  - MQ-P0-data-23: `:198-202` does not say a handler panic on peer data ended the process.
  - MQ-P2-bound-01: `:97-99`; MQ-P0-leak-18/-20, -leak-21: `:30-33`, `:220-224`;
    MQ-P0-data-20: `:217-219`.
- **Proposed fix (exact text):** keep the Changed lines, add before `### Changed`:

  ```markdown
  ### Security

  These fixes close paths a broker, the network on a `tcp://` link or a
  publisher on a subscribed topic could use against the client; the lines
  under "Changed" give the new behaviour.

  - Any publisher on a subscribed topic could make an MQTT 5.0 client close
    its connection by publishing a topic or string property that is not
    well-formed UTF-8 (repeated on every redelivery, and on every reconnect
    for a retained message). Now only that message is refused.
  - On MQTT 3.1.1 a publisher could end the connection with a PUBLISH above
    `MaximumPacketSize` (a retained one on every reconnect). Now it is read
    past and dropped.
  - A broker that withheld acknowledgements blocked every QoS 1/2 `Publish`
    for as long as its ctx allowed. Now the wait for a send permit ends after
    `AckTimeout`.
  - A PUBLISH with many User Properties or Subscription Identifiers cost
    memory far above its size. Now at most 1024 of each are kept.
  - A handler that panicked on peer data ended the process. Now the panic is
    recovered and logged.
  - A large frame arriving slowly could trip the keep-alive watchdog and end
    a healthy connection.
  - The password could reach logs: through `%v` of a `TCPConfig`, and through
    the error for a `BrokerURL` with userinfo that does not parse. A broker's
    Reason String reached `ReasonError.Error()` unescaped and unbounded.
  ```

- **Guard:** none (doc). **Break:** no. **Coordinator:** yes (security wording; Fable-read per
  `CLAUDE.md` "Which model does which work" if that rule is in force).

### MQ-P3-doc-52 — `doc.go` describes the pre-phase-0 property bound (low)

- **Where:** `protocol/doc.go:63-75`; the code: `protocol/properties.go:61-79`,
  `:605`, `:707` (`MaxRepeatedProperties = 1024`, `Dropped`).
- **Claim:** "bounded only by the frame-size cap, not by a count limit … 6-7 MB of live heap"
  is false since MQ-P0-bound-21; a reader sizing `MaximumPacketSize` from it is told the wrong
  bound and not told that values are dropped. Carried MQ-P1-doc-01 confirmed.
- **Proposed fix (exact text), replacing `:63-75`:**

  ```go
  //   - Repeatable properties are capped per kind: a decoded property block
  //     keeps at most [MaxRepeatedProperties] User Properties (0x26) and as
  //     many Subscription Identifiers (0x0B); further values are still
  //     validated, then counted in [Properties.Dropped] and not kept, and the
  //     packet is accepted. The specification sets no count limit, so the
  //     cap, not the frame size, bounds the memory a hostile property block
  //     can cost; the [ReadFrame] limit (TCPConfig.MaximumPacketSize in the
  //     client) still bounds the bytes read.
  ```

- **Guard:** none. **Break:** no. **Coordinator:** no.

### MQ-P3-doc-53 — the lock-order paragraph does not match the code (note)

- **Where:** `adapter_tcp.go:373-393`; mirrored in `CLAUDE.md:117-123`.
- **Claim:** (1) "no lock is ever held across … a socket write" is false by design:
  `link.sendMu` is held across `Write`+`Flush` (`adapter_tcp.go:1215-1260`), and `connMu`
  across the dial, the CONNACK read and the replay writes (`:570-709`) and across
  `Disconnect`'s DISCONNECT write and `teardownLink` (`:1143-1162`). (2) The arrow chain reads
  as one nesting order, but only `connMu` and `link.settleMu` nest; under `settleMu` the read
  loop takes `store.mu` → `waitersMu` → `ids.mu` → `quota.mu` (`pump.go:544-564`), the reverse
  of the chain, harmless because none of them nests. (3) The publish path is "quota, id, store,
  waiter" in the text; the code registers the waiter before the store (`publish.go:136-152`).
  (4) `closeOnce` is missing: `teardownLink`'s body takes `settleMu`, then `waitersMu`, then
  `quota.mu`, and closes the socket last (`adapter_tcp.go:1330-1355`). No cycle exists (MQ-P1-doc-59
  trace re-walked at HEAD with `settleMu` added). Carried MQ-P1-doc-59 confirmed.
- **Proposed fix (exact text), replacing `adapter_tcp.go:373-393` (from "Lock ordering." to
  "stop channel."):**

  ```go
  // Lock ordering. Two locks nest; every other lock is a leaf, released
  // before the next one is taken.
  //
  // connMu is outermost and held across blocking work by design: it
  // serialises Connect and Disconnect end to end — the dial, the CONNACK
  // read, the session replay writes, Disconnect's DISCONNECT write and the
  // teardown — so two concurrent Connect calls can never establish two live
  // links sharing one session state. Disconnect waits for the loops after
  // releasing it. It is never taken by the read or keep-alive loops or the
  // publish path.
  //
  // link.settleMu is held by the read loop while it settles an outbound
  // exchange (store.mu, then waitersMu, ids.mu and quota.mu, one after the
  // other) and by teardownLink only around closing the link's stop channel.
  // A store call therefore delays a teardown — and a Disconnect, under
  // connMu — for as long as it runs.
  //
  // link.sendMu is held across one frame's Write and Flush, bounded by the
  // AckTimeout write deadline and an earlier ctx deadline; nothing else is
  // taken while it is held. teardownLink runs once per link (closeOnce):
  // settleMu, then waitersMu, then quota.mu, and the socket is closed last.
  // The publish path takes quota.mu, ids.mu, waitersMu, store.mu and sendMu
  // in that order, each released before the next. subsMu is released before
  // handlers run; liveMu is taken under connMu or alone.
  ```

  `CLAUDE.md:117-123` then reads: "(see the lock-order comment on `TCPClient` before touching
  any lock: `connMu` and `link.settleMu` are the only nesting locks; `connMu` is outermost and
  held across the dial, the CONNACK, the replay and Disconnect's write; Disconnect waits for the
  loops after releasing it)."
- **Guard:** none. **Break:** no. **Coordinator:** no.

### MQ-P3-doc-54 — a failed Publish may still be delivered (low)

- **Where:** `publish.go:18-27`, `client.go:148-151`; behaviour `publish.go:100-125`,
  `:150-175`; `adapter_tcp.go:1350-1351` (teardown fails parked permit waiters with
  `ErrConnectionLost`).
- **Claim:** after the PUBLISH was written, `ErrAckTimeout`, `ErrConnectionLost` and the ctx's
  error leave the message stored, in flight at the broker, and resent as DUP on a resumed
  session; a caller that retries publishes it twice. The same three errors are also returned
  before anything was written (permit wait, `quota.fail`), so the caller cannot tell the two
  apart. Carried MQ-P1-doc-104 confirmed.
- **Proposed fix (exact text), appended to the `TCPClient.Publish` doc after "AckTimeout.":**

  ```go
  // An error does not always mean the message was not delivered. ErrAckTimeout,
  // ErrConnectionLost and the ctx's error can come after the PUBLISH was
  // written: the broker may have it and deliver it, and a QoS 1/2 message
  // stays stored and is resent (DUP) when a later connect of this client
  // resumes the session. Retrying after one of these can deliver the message
  // twice. The other errors — validation errors (protocol.ErrProtocolViolation,
  // protocol.ErrStringTooLong), ErrNotConnected, ErrPacketTooLarge,
  // ErrPacketIDExhausted and a *ReasonError — mean the broker did not take the
  // message.
  ```

  And on `Publisher.Publish` (`client.go:148-151`) one sentence: "An error after the message
  was sent can leave its delivery open; see [TCPClient.Publish]."
- **Guard:** none. **Break:** no. **Coordinator:** yes (states protocol behaviour).

### MQ-P3-doc-55 — the ReasonError example does not compile (low)

- **Where:** `errors.go:75-81`. `NotAuthorized` exists only as `protocol.NotAuthorized`
  (`protocol/reason.go:43`). `*ReasonError` is also returned by `Connect` for a refusing
  CONNACK (`adapter_tcp.go:641-643`, also on 3.1.1, where `DecodeConnack` maps the return code,
  `protocol/connect.go:192-203`), by `Unsubscribe` (`publish.go:437`) and handed to
  `OnResubscribeError` (`adapter_tcp.go:1103`); the doc names Publish and Subscribe only and
  calls the code "MQTT 5.0". Carried MQ-P1-doc-112 and the phase-0 note confirmed.
- **Proposed fix (exact text), replacing `errors.go:75-81`:**

  ```go
  // ReasonError reports a broker's refusal of a packet the client sent, with
  // the MQTT 5.0 reason code (§2.4). Connect returns it for a refusing
  // CONNACK, Publish for a PUBACK/PUBREC with a code >= 0x80, Subscribe and
  // Unsubscribe for a failure code in the SUBACK/UNSUBACK, and
  // [TCPConfig.OnResubscribeError] receives it for a rejected restore. On
  // MQTT 3.1.1 the CONNACK return code and the SUBACK failure 0x80 appear as
  // their MQTT 5.0 equivalents. Match it with [errors.As]; the code constants
  // are in the protocol package:
  //
  //	var re *mqtt.ReasonError
  //	if errors.As(err, &re) && re.Code == protocol.NotAuthorized { ... }
  ```

- **Guard:** an `Example` test would make the example compile-checked (unit A's call).
  **Break:** no. **Coordinator:** no (doc); yes if reason-code constants get re-exported.

### MQ-P3-doc-56 — the codec's error contract omits the Version case (low)

- **Where:** `protocol/errors.go:11-19`; `DecodeSuback` `protocol/subscribe.go:168-199`,
  `DecodeUnsuback` `:280-328`; the same `default:` branch in `DecodeConnack`
  (`protocol/connect.go:218`), `DecodePublish` (`protocol/publish.go:170`), `DecodeAck`
  (`:326`), `DecodeDisconnect`/`DecodeAuth` (`protocol/control.go:99`).
- **Claim:** "All decode-side failures wrap ErrMalformedPacket" and "Every decoder returns a
  value wrapping this sentinel" are false for a `Version` other than V311/V50: every decoder
  returns `ErrProtocolViolation` (the caller's error, correctly). `DecodeSuback`'s and
  `DecodeUnsuback`'s own docs say "Any … yields an error wrapping [ErrMalformedPacket]" and do
  not mention the Version case (`DecodePublish`'s does, `:102-104`). Also: `DecodeSuback`
  reads the packet identifier before checking the version, so an unsupported version with a
  short body yields `ErrMalformedPacket` instead. Carried implementer note confirmed.
- **Proposed fix (exact text), `protocol/errors.go:11-14`:**

  ```go
  // Sentinel errors returned by the codec. A decode failure caused by the
  // bytes wraps [ErrMalformedPacket] (or [ErrFrameTooLarge]); an encode-side
  // input violation wraps [ErrProtocolViolation] or [ErrStringTooLong]. A
  // [Version] other than [V311] or [V50], passed to any encoder or decoder,
  // yields [ErrProtocolViolation]. Callers match them with [errors.Is].
  ```

  `:18-19`: "Every decoder returns a value wrapping this sentinel for bytes it cannot decode;
  decoders never panic on arbitrary input." `DecodeSuback`/`DecodeUnsuback` docs: append "An
  unsupported version yields [ErrProtocolViolation]."
- **Guard:** none. **Break:** no. **Coordinator:** no.

### MQ-P3-doc-57 — WithSubscriptionID says "no effect" on 3.1.1; it is refused (low)

- **Where:** `options.go:146-150` ("MQTT 3.1.1 carries no property block, so this option has
  no effect there"); `options.go:91-93` (`SubscribeOption`: "Options have no effect on an MQTT
  3.1.1 link"); the code `publish.go:303-319` refuses it with `ErrProtocolViolation`, and also
  refuses it when the broker advertised Subscription Identifiers unavailable
  (`options.go:235`, `publish.go:292-295`). README `:127-132`, `:221-223` and `CLAUDE.md`
  say "refused"; only the godoc contradicts them.
- **Measured:** `TestProbeDSubscriptionIDOnV311IsRefused` (D-probe): `mqtt: protocol
  violation: subscription identifiers require MQTT 5.0`.
- **Failure path:** a caller who writes a dual-dialect subscribe from the godoc gets a
  `Subscribe` error on every 3.1.1 deployment.
- **Proposed fix (exact text).** `options.go:146-150`:

  ```go
  // The value must be in 1..268435455; zero means "no identifier" and is the
  // default. Subscribe refuses the option, with an error wrapping
  // protocol.ErrProtocolViolation, for a value out of range, on an MQTT 3.1.1
  // link (which carries no property block, so re-matching is all it has), and
  // when the broker advertised Subscription Identifiers as unavailable. It is
  // refused rather than dropped because a caller who believes its deliveries
  // are attributable while the client re-matches topics has the failure this
  // option exists to prevent, invisibly.
  ```

  `options.go:91-93`: "… Options other than [WithSubscriptionID] have no effect on an MQTT
  3.1.1 link (that dialect carries only QoS in the options byte); [WithSubscriptionID] is
  refused there."
- **Guard:** the probe as a regression test asserting the sentinel. **Break:** no.
  **Coordinator:** yes (public contract text).

### MQ-P3-doc-58 — handlers share one mutable `*Message` (low)

- **Where:** `client.go:136-137`; `pump.go:795-830` builds one handler list and calls each with
  the same `msg` (`callHandler`, `pump.go:880-899`). Carried MQ-P2-data-50 (measured red in
  phase 2, `TestProbeX2HandlersDoNotShareMutations`) confirmed by reading at HEAD.
- **Proposed fix (exact text, the coordinator's to adopt or change), replacing
  `client.go:136-137`:**

  ```go
  // Every handler a message reaches is called with the same *Message, one
  // after the other: treat it and its slices as read-only. A handler that
  // changes a field changes it for the handlers called after it; copy the
  // Message (and any slice you change) first. The *Message and its slices
  // belong to the client for the duration of the call only; a handler that
  // keeps them past return must copy them.
  ```

  Also `client.go:139-141`: "logs `mqtt.handler_panic` (with the stack for the first ten
  panics of a client)" — `pump.go:888-895`.
- **Guard:** none (doc). **Break:** no. **Coordinator:** yes (decision: C wording).

### MQ-P3-doc-59 — `PayloadFormatUTF8` is a claim (note)

- **Where:** `client.go:96-99`; `pump.go` `toMessage` copies the indicator unchecked. Carried
  MQ-P2-data-52 confirmed.
- **Proposed fix (exact text):**

  ```go
  // PayloadFormatUTF8 reports the MQTT 5.0 Payload Format Indicator
  // property (0x01): true when the publisher declared the payload a UTF-8
  // string. It is the publisher's declaration, passed on by the broker; the
  // client does not check the payload against it, so a handler must not
  // assume Payload is well-formed UTF-8 when it is true.
  ```

- **Break:** no. **Coordinator:** no.

### MQ-P3-doc-60 — "mixing stamped and unstamped subscriptions is supported" (note)

- **Where:** `README.md:209-212`; `pump.go:798-813`. Phase 2 measured EMQX 5.8.6 copying a
  publisher's Subscription Identifier onto the copy for an unidentified subscription
  (`TestVBrokerSubIDMixedSubscriptions`, `phase-2-verify.md:223-235`): the identified handler
  runs twice, the unidentified one never. Carried MQ-P2-data-150 confirmed.
- **Proposed fix (exact text), replacing `README.md:209-212` ("Mixing … names."):**

  ```markdown
  Mixing stamped and unstamped subscriptions on one client works against a
  broker that stamps as the specification requires: an identifier-less
  message goes only to the unstamped ones, a stamped one only to the
  subscription it names. It is not robust against a broker that forwards a
  publisher's own Subscription Identifier on the copy it sends for an
  unstamped subscription (measured with EMQX 5.8.6): that copy then reaches
  the stamped subscription the identifier names, twice, and the unstamped one
  never. Where overlapping filters must be attributable, stamp all of them.
  ```

- **Break:** no. **Coordinator:** yes (a statement of what a broker does).

### MQ-P3-doc-61 — when the stall close happens, and when never (note)

- **Where:** `adapter_tcp.go:114-117` (`AckTimeout`), `errors.go:34-41`; behaviour
  `publish.go:100-122`, `session.go:385`. Carried MQ-P2-peer-06 and MQ-P2-peer-168 confirmed:
  any permit returned during the wait clears "stalled"; a wait with no bytes read is never a
  stall (decision 38), so with Server Keep Alive 0, or a ping interval ≥ AckTimeout (KeepAlive
  60 s against AckTimeout 20 s), a silent broker is never judged; a broker that acknowledges
  just enough keeps the withheld permits for the connection's lifetime.
- **Proposed fix (exact text), replacing `adapter_tcp.go:114-116`:**

  ```go
  // AckTimeout bounds each Publish/Subscribe/Unsubscribe acknowledgement
  // wait, and the wait of a QoS 1/2 Publish for a send permit (default
  // 20s; zero or negative selects the default). When no permit at all came
  // back during a whole permit wait, data from the broker was read during it
  // and no message handler is running, the client closes the connection so
  // the reconnect starts with a fresh quota (mqtt.tcp.send_quota_stalled).
  // A broker that sends nothing during the wait, or that acknowledges some
  // messages and withholds others, is not judged this way: the withheld
  // messages keep their permits until the connection ends, and Publish
  // returns ErrAckTimeout.
  ```

- **Break:** no. **Coordinator:** yes (flow-control contract).

### MQ-P3-doc-62 — "replay in order" and the first connect (note)

- **Where:** `session.go:81-84` (`All`: "the order they must be replayed"), `README.md:28`
  ("replay in order"); `publish.go:151` (`Save` assigns `Seq` before `writeFrameCtx` takes
  `sendMu`, `:159`). Carried MQ-P2-sess-108 confirmed: two concurrent publishers can be saved
  A, B and written B, A; the replay sends A, B. README `:28` also omits decision 34 (the first
  connect of a `TCPClient` always starts clean; `adapter_tcp.go:75-84`).
- **Proposed fix (exact text).** `session.go:81-83`:

  ```go
  // All returns every stored entry ordered by ascending Seq — i.e. in
  // the order entries were first saved, which is the replay order on a
  // resumed session. For one publishing goroutine that is the order the
  // PUBLISHes went out; for concurrent publishers it can differ from the
  // wire order.
  ```

  README `:28`: "| Session resumption | `CleanStart=false` + Session Expiry, on the reconnects
  of one `TCPClient` (its first connect always starts clean, so a process restart does not
  resume); unacknowledged QoS>0 state and inbound QoS 2 dedup state are replayed in the order
  they were stored, paced by the new Receive Maximum |"
- **Break:** no. **Coordinator:** yes (session contract).

### MQ-P3-doc-63 — OnStateChange and a panic (note)

- **Where:** `breaker.go:63-82`; `breaker.go:364-425` (queue, `draining`). Carried
  MQ-P2-conc-111 confirmed.
- **Proposed fix (exact text), appended to the `OnStateChange` doc:**

  ```go
  // A panic in the callback unwinds into the Publish or Reset that was
  // delivering it, and the transitions queued behind it are delivered only
  // with the next transition; recover inside the callback.
  ```

- **Break:** no. **Coordinator:** no.

### MQ-P3-doc-64 — OnResubscribeError reports in no order (note)

- **Where:** `adapter_tcp.go:137-147`; `adapter_tcp.go:1112-1113` (`go cb(filter, err)` per
  report). Carried MQ-P2-conc-113 confirmed.
- **Proposed fix (exact text), replacing "It runs on a goroutine of its own and may call any
  method of the client." (`:146`):**

  ```go
  // Each report runs on a goroutine of its own, so reports — of one reconnect
  // and of successive ones — arrive concurrently and in no defined order; a
  // callback that keeps "the last error per filter" must order them itself.
  // It may call any method of the client.
  ```

- **Break:** no. **Coordinator:** no.

### MQ-P3-doc-65 — one drop under load opens the circuit (note)

- **Where:** `breaker.go:95-114`, `README.md:248-259`; behaviour `breaker.go:441-445`,
  `adapter_tcp.go:1350-1351`. Carried MQ-P2-api-112 (measured in phase 2,
  `TestX3BreakerOneDropOpensTheCircuit`) confirmed.
- **Proposed fix (exact text), after the "Countable failures" list in `breaker.go` and after
  `README.md:259`:**

  ```markdown
  A connection drop fails every QoS 1/2 publish in flight with
  `ErrConnectionLost` at once, and each counts: with `FailureThreshold` or more
  publishes in flight, one drop opens the circuit even when the reconnect
  follows at once. Call `Breaker.Reset` from `Lifecycle.OnConnect` to close it
  after a reconnect.
  ```

- **Break:** no. **Coordinator:** no (behaviour unchanged, decision 32).

### MQ-P3-doc-66 — SessionStore: blocking and pluggability (note)

- **Where:** `session.go:66-71`; `adapter_tcp.go:415`, `:514` (the store is always
  `newMemStore()`; no `TCPConfig` field takes one); `pump.go:537-538` ("a persistent
  [SessionStore] is an explicitly supported extension point"); `pump.go:544-564` (store calls
  under `settleMu`), `adapter_tcp.go:1330-1334` (teardown takes `settleMu`). Carried
  MQ-P2-conc-169 confirmed as latent: no caller can install a store today, so a blocking store
  cannot occur; the contract for the later hook is unwritten, and `pump.go:537` states a
  capability the API does not offer.
- **Proposed fix (exact text), appended to the `SessionStore` doc (`session.go:66-70`):**

  ```go
  // A TCPClient uses its own in-memory store; no configuration accepts
  // another yet. The methods must return promptly: the read loop calls them
  // while it holds the lock a teardown takes, so a slow store delays
  // Disconnect and every reconnect.
  ```

  `pump.go:537-538`: "A store call can block (the [SessionStore] interface leaves room for a
  persistent store), and …".
- **Break:** no. **Coordinator:** no.

### MQ-P3-doc-67 — TCPConfig: bounds the field docs do not state (note)

- **Where:** `adapter_tcp.go:97-100` (`TopicAliasMaximum`), `:93-96` (`MaximumPacketSize`),
  `:105-108` (`KeepAlive`); behaviour: `link.aliases` holds one topic (≤ 65 535 bytes) per
  alias up to the maximum; `pump.go:96-133` (3.1.1 oversized PUBLISH dropped);
  `adapter_tcp.go:491-498` (KeepAlive clamped to 65 535 s). Carried MQ-P0-bound-19 (doc rest)
  confirmed.
- **Proposed fix (exact text):**

  ```go
  // TopicAliasMaximum is the highest inbound topic alias the client
  // accepts, advertised to the broker (MQTT 5.0 0x22). Zero disables
  // inbound topic aliasing. The client keeps one topic name of up to
  // 65535 bytes per alias for the life of a connection, so the value
  // bounds that table at TopicAliasMaximum × 64 KiB (4 GiB at 65535);
  // choose the smallest value the broker needs.
  ```

  ```go
  // MaximumPacketSize is the largest inbound packet the client accepts and
  // the read-frame cap (zero selects 1 MiB). On MQTT 5.0 it is advertised in
  // CONNECT and a larger packet ends the connection (DISCONNECT 0x95). MQTT
  // 3.1.1 cannot advertise it: a larger PUBLISH is read past, acknowledged
  // and dropped, any other larger packet ends the connection.
  ```

  `KeepAlive`: "… values below the 30s floor are raised to it, values above 65535s lowered to
  it. …"
- **Break:** no. **Coordinator:** yes for `MaximumPacketSize` (wire behaviour text).

### MQ-P3-doc-68 — CLAUDE.md is stale against HEAD (low)

- **Where and replacement:**
  - `CLAUDE.md:264-265` (carried MQ-P0-test-05 rest): `make fuzz-smoke    # 10s per
    in-process Fuzz target of every package (CI smoke gate; the two socket targets run only in
    make fuzz)` and `make fuzz          # FUZZTIME per Fuzz target of every package (default
    5m; local/periodic)` — `Makefile:99-135`. Same in `README.md:297-298`: "10s per in-process
    Fuzz target" / "FUZZTIME per Fuzz target of every package".
  - `CLAUDE.md:79`, `:288-291`: the targets are seven in `protocol` (`fuzz_test.go`,
    `limits_test.go:155` `FuzzMatchTopicWalk`) and four in the root (`fuzz_client_test.go:195-290`);
    say "native Go fuzz targets in `protocol/fuzz_test.go`, `protocol/limits_test.go` and
    `fuzz_client_test.go` (the client read loop over hostile frames)".
  - `CLAUDE.md:132`: "Connect's session replay runs under the dial ctx (DialTimeout)" → "Connect's
    session replay runs under Connect's ctx, each frame within AckTimeout" (`adapter_tcp.go:706-709`;
    MQ-P2-bound-160 changed it).
  - `CLAUDE.md:306`: "currently rounds 1-4" → "rounds 1-7".
  - `CLAUDE.md:362-372`: CI runs six jobs: `lint`, `test` (matrix), `cover-check`, `vuln`,
    `fuzz-smoke` (in-process targets of every package), `e2e`; `dependabot-auto-merge.yml`
    auto-merges patch and minor Dependabot updates except family modules
    (`dependabot-auto-merge.yml:32-45`); `release-on-tag.yml` runs for `v*` tags only and only for
    a commit on `main` (`:4-7`, `:38-43`), creating the release with `gh`.
  - `CLAUDE.md:276-279`: `make fuzz` does not run in CI (only `fuzz-smoke`); `vuln` does.
  - `CLAUDE.md:84`: the hook also formats, vets, builds, lints and tests staged packages
    (`.githooks/pre-commit:5-17`).
  - `CLAUDE.md:404-408`: all eight consumers pin v1.8.0 (`consumers/*/go.mod`).
- **Claim:** `CLAUDE.md` is the agents' contract; three of these (fuzz scope, replay ctx, CI
  gates) are behaviour statements an agent acts on.
- **Guard:** none. **Break:** no. **Coordinator:** no.

### MQ-P3-doc-69 — MIGRATION.md claims (low)

- **Where:** `MIGRATION.md:134-138`, `:10-11`, `:170-173`.
- **Claim 1 (measured):** "connecting v5-default against a broker that rejects protocol level 5
  surfaces a `*ReasonError` (or a CONNACK decode error) … naming the problem, so the fix …
  is discoverable from the error". A broker answering with the 3.1.1 CONNACK 0x01 yields
  `mqtt: malformed packet: truncated byte` (`TestProbeDV5AgainstV311OnlyBroker`;
  `adapter_tcp.go:636-639` returns the decode error without context), which names neither the
  version nor the fix. Many 3.1.1 brokers close without a CONNACK at all.
- **Claim 2:** `:10-11` "`go get -u github.com/SukramJ/go-mqtt@v1`" — the path is
  `sukramj.dev/go-mqtt` since 1.8.0 (`CHANGELOG.md:270-272`, `go.mod:1`).
- **Claim 3:** `:170-173` lists "topic-alias state" among replayed per-filter options; a
  subscription carries none (`publish.go:296-301`; aliases are per link,
  `adapter_tcp.go:681`).
- **Proposed fix (exact text).** `:134-138`:

  ```markdown
  There is no silent downgrade. A broker that does not speak MQTT 5.0
  refuses the connection, closes it, or answers in the 3.1.1 format, which
  the v5 client reads as a malformed CONNACK (`protocol.ErrMalformedPacket`);
  `Connect`/`Lifecycle.Start` fail either way. If a broker fails like this,
  set `ProtocolV311`.
  ```

  `:10-11`: "The module path did not change in v1.0 (`github.com/SukramJ/go-mqtt`, no `/v2`
  suffix); since v1.8.0 it is `sukramj.dev/go-mqtt`." `:171-172`: "(No Local, Retain As
  Published, Retain Handling and the Subscription Identifier on a v5 link)".
  Optional code fix (coordinator, wire): on V50 recognise a 2-byte CONNACK body whose code is
  0x01 and return `*ReasonError{Code: UnsupportedProtocolVersion}` wrapped with "read connack".
- **Break:** no. **Coordinator:** no for the text; yes for the optional code fix.

### MQ-P3-doc-70 — Start and ConnectWithRetry return contracts (low)

- **Where:** `lifecycle.go:175-178` ("returns once the first connect has succeeded (or ctx was
  cancelled)") against `lifecycle.go:238-245` (the first attempt's error is returned at once);
  `lifecycle.go:493-494` ("calls s.Start until it succeeds, ctx is done, or cfg.MaxAttempts is
  exhausted") against `lifecycle.go:485-491` (`permanentStartError` gives up at once).
- **Failure path:** a caller reading `Start` expects it to block until connected and treats a
  returned error as cancellation.
- **Proposed fix (exact text).** `Start`: "Start boots the reconnect loop with one synchronous
  connect attempt and returns its result: nil once connected, or that attempt's error (the
  loop is then not running; see [ConnectWithRetry] to keep trying). Subsequent drops reconnect
  in the background." `ConnectWithRetry` first sentence: "ConnectWithRetry calls s.Start until
  it succeeds, ctx is done, cfg.MaxAttempts is exhausted, or Start fails with an error retrying
  cannot heal ([ErrLifecycleStarted], [ErrLifecycleStopped], [ErrBadBrokerURL],
  [ErrInvalidConfig]), which it returns at once."
- **Break:** no. **Coordinator:** no.

### MQ-P3-doc-71 — doc links to unexported names; ConnectionNotifier and FlapWindow (note)

- **Where:** `lifecycle.go:28-29` (`[ConnectionLost]`, `[Lifecycle.loop]`),
  `tls_config.go:27` (`[TCPClient.dial]`), `protocol/subscribe.go:171-172`, `:284`
  (`[subackReasonV311]`, `[unsubackReasonV50]`), `MatchTopic` doc ("see splitShared"),
  `protocol/properties.go` (`[propertySpec]`). Doc links to unexported identifiers render as
  plain text on pkg.go.dev and point a reader at code they cannot call. `lifecycle.go:29-31`
  says a drop "triggers an immediate reconnect attempt"; a drop within `FlapWindow` backs off
  (`LifecycleConfig.FlapWindow`).
- **Proposed fix:** name the exported method (`[ConnectionNotifier.ConnectionLost]`) and drop
  the brackets from unexported names ("the reconnect loop", "the dial"); add "(after a
  connection that lasted at least FlapWindow; a faster drop backs off)". `tls_config.go` is the
  coordinator's.
- **Break:** no. **Coordinator:** yes for `tls_config.go` only.

### MQ-P3-doc-72 — AI_POLICY.md (note)

- **Where:** `AI_POLICY.md:28` ("issue and pull request templates" — `.github/` has none);
  `:66-69` (gates: `make check` plus fuzz-smoke and e2e; CI also requires `cover-check`, `vuln`
  and `codeql (go)`, branch protection read below).
- **Proposed fix:** `:28` drop the sentence or add the templates; `:68-69` "… plus the
  `cover-check`, `vuln`, `fuzz-smoke`, `e2e` and CodeQL checks in CI."
- **Break:** no. **Coordinator:** no.

### MQ-P3-sup-50 — workflow hygiene (note)

- **Where:** `dependabot-auto-merge.yml:19-27` (no `timeout-minutes`, no `concurrency`; every
  other job has one, `ci.yml:12` states the rule); `codeql.yml:44-46` ("the same assumption the
  `build` CI job already relies on" — no `build` job exists); `release-on-tag.yml:2`
  (`# yamllint disable-line rule:truthy` sits above a comment, so `yamllint` still warns at
  `:4`; `ci.yml:16`, `codeql.yml:8` carry no such comment). Measured: `yamllint` over
  `.github/` → three `truthy` warnings, no `key-duplicates` error.
- **Proposed fix:** `timeout-minutes: 5` on the auto-merge job; codeql comment "… autobuild
  runs the module's `go build`"; move the disable comment onto the `on:` line or drop it (no
  yamllint in CI). Lesson "yamllint key-duplicates on every workflow change" stays.
- **Break:** no. **Coordinator:** yes (workflow with a write token: the auto-merge job).

### MQ-P3-sup-51 — pre-commit re-stages whole files (note)

- **Where:** `.githooks/pre-commit:110-126` formats the working-tree file and runs
  `git add -- "$f"`; `:145` "go build (ensures the tree compiles, including test packages)".
- **Claim:** a file staged in part (`git add -p`) is formatted in the working tree and staged
  whole, so the unstaged hunks enter the commit silently. `go build ./...` does not compile
  test files (`go vet` at `:137` does).
- **Proposed fix:** when `git diff --quiet -- "$f"` reports unstaged changes, do not
  re-stage: fail with "partially staged and not formatted: run make fmt"; `:145` comment
  "(non-test packages; go vet above compiles the tests)".
- **Break:** no. **Coordinator:** no.

### MQ-P3-sup-52 — make test and CI disagree on the timeout (note)

- **Where:** `Makefile:58` (`-timeout=60s`, documented at `CLAUDE.md:254`) against `ci.yml:88`
  (`-timeout=120s`).
- **Claim:** the local gate is stricter, so a slow suite passes CI and fails `make check`; the
  "pipeline's guards before the pull request" rule (`CLAUDE.md`, Token use) assumes they match.
- **Proposed fix:** one value in both (CI `make test`, or both 120 s and `CLAUDE.md:254`).
- **Break:** no. **Coordinator:** no.

## Read and found sound

- **CHANGELOG Unreleased against phases 0–2:** every fixed row of `phase-0/1/2-register.md`
  with a behaviour change has its line; each log key named exists at HEAD (`publish_refused`
  `pump.go:329`, `properties_dropped` `:281` with `dropped`, `unknown_subscription_id_dropped`
  `:857`, `send_quota_stalled` `publish.go:114`, `previous_loops_running`
  `adapter_tcp.go:746`, `resubscribe_unsupported` `:1042`, `replay_dropped` `:1002`,
  `ack_qos_mismatch` `pump.go:490`, `reserved_packet_type` `:220`, `packet_too_large` `:113`,
  `malformed_frame` `:78`/`:120`, `receive_maximum_exceeded` `:390`,
  `oversized_publish_dropped` `:179`, `late_ack` debug `adapter_tcp.go:1431`,
  `server_disconnect` `pump.go:672`, `plaintext_credentials` `adapter_tcp.go:1845`,
  `tls_verification_disabled` `:1879`). The PUBACK/PUBREC 0x80 refusal and the QoS 2
  retransmission rule (`pump.go:321-345`), the rate limit (`pump.go:941-947`), the KeepAlive
  clamp, the `ConnectWithRetry` permanent errors, `Disconnect`'s ctx error, the replay under
  Connect's ctx, the MaximumQoS / RetainAvailable local refusal (`publish.go:69-72`) match.
  No held wording remains (all rows public, `phase-2-register.md:24-28`). Cosmetic: a blank
  line at `CHANGELOG.md:185` splits the Changed list.
- **README** feature table, usage examples (signatures compile against `go doc`), TLS section,
  Subscription identifiers section apart from doc-60 (log keys `stamped_publish_topic_mismatch`
  `pump.go:862`, `unstamped_publish_dropped` with `stamped_subscriptions` `:849-850`), Breaker
  classification (`breaker.go:95-114`), Wiring helpers.
- **Root godoc:** `Message` peer-data paragraph (strings checked on both dialects:
  `protocol/publish.go:115-135`, `PublishContentError` on V50, plain error on V311);
  `MessageHandler` blocking/serialisation/panic contract; `Disconnect`, `ConnectResult`,
  `Unsubscribe` docs; `TCPConfig.CleanStart` (decision 34), `DialTimeout`, `TLSConfig`,
  redaction (`String`/`LogValue`); `ErrAckTimeout`; `OnConnect`/`OnDisconnect`.
- **protocol godoc:** `PublishContentError`, `FrameTooLargeError`, `ReadFrame`, `MatchTopic`,
  `ValidateTopicFilter`, `V3ConnackError`.
- **Repository settings (`gh api`, GET):** branch protection on `main` requires exactly nine
  checks, all app 15368, strict: `lint`, `test (ubuntu-latest)`, `test (macos-latest)`,
  `test (windows-latest)`, `fuzz-smoke`, `e2e`, `codeql (go)`, `cover-check`, `vuln` — each a
  job of `ci.yml`/`codeql.yml`; `enforce_admins` on; PR required (0 approvals, stale dismissal);
  conversation resolution; no force push, no deletion. Ruleset 28322319 "release tags" on
  `refs/tags/v*` (creation, update, deletion, non-fast-forward; admin bypass). Actions:
  `allowed_actions: selected`, GitHub-owned plus `dependabot/fetch-metadata@*` only
  (`softprops` gone with the move to `gh`), `sha_pinning_required: true`; default token
  `read`, Actions cannot approve PRs. Private vulnerability reporting on; immutable releases on;
  secret scanning and push protection on; Dependabot security updates on. Open alerts: code
  scanning 0 (MQ-P0-sup-20 resolved), Dependabot 0, secret scanning 0. No environments, no
  Actions secrets, no webhooks; one collaborator. Squash only, auto-merge on, branch delete on
  merge. Last `ci` and `codeql` runs on `main` at `f109b2d` green.
- **Workflows:** every `uses:` pinned by full SHA with a version comment; top-level
  `permissions` least (`ci.yml:22-23` read; `codeql.yml:16-18` read + `security-events`;
  `release-on-tag.yml:9` `{}` with `contents: write` on the one job;
  `dependabot-auto-merge.yml:14-16`). `pull_request_target` only in the auto-merge job: no
  checkout, repository guard plus PR author and actor `dependabot[bot]`
  (`dependabot-auto-merge.yml:23-26`), outputs passed through `env`, not interpolated into the
  script; patch/minor only, family modules excluded (decision 9). Go cache off in the codeql
  job (`codeql.yml:36-39`); the release job uses no `setup-go` and checks out with
  `persist-credentials: false`; it releases only `v*` tags whose commit is on `main`
  (`release-on-tag.yml:38-43`, `fetch-depth: 0` fetches `origin/main`; `merge-base` peels an
  annotated tag) and creates the release with the runner's `gh`, no third-party action
  holding the token. `concurrency` cancels only pull-request runs (`ci.yml:25-27`,
  `codeql.yml:22-24`); every CI and codeql job has `timeout-minutes`; `go-version-file: go.mod`
  everywhere. MQ-P0-sup-21…25 hold as fixed.
- **Dependabot:** gomod and github-actions, weekly, 7-day cooldown, grouped; no `reviewers`
  key; `CODEOWNERS` `* @SukramJ`. One module only (`find -name go.mod`), so `directory: "/"`
  covers `e2e/gencert`.
- **Makefile against CI:** every gate `CLAUDE.md` says CI runs is a CI job calling the same
  recipe or its equivalent (`lint` inline = `vet` + `fmt-check` + `lint`; `cover-check`,
  `vuln`, `fuzz-smoke`, `e2e-up`/`test-e2e`/`e2e-down` via `make`); tool versions equal in
  `ci.yml:39-41` and `Makefile:40-42`; `fuzz-run` fails on a failing target and on zero targets
  (`Makefile:114-127`); e2e images pinned by digest, ports on loopback, key and passwd 0600
  (`Makefile:156-189`; MQ-P0-test-20 holds as fixed). `.golangci.yaml` enables the linter set
  `CLAUDE.md` lists, plus gofumpt (extra rules) and goimports as formatters.
- **CRLF lesson:** no `.gitattributes`; the only committed bytes a test reads are the four fuzz
  corpus files under `protocol/testdata/fuzz/`, and `test (windows-latest)` is green at
  `f109b2d`; `e2e/testdata` is read on Linux only.
- **`.claude/`:** `settings.json` sets only `includeCoAuthoredBy: false`, no permission
  widening; the agent files' stop conditions match `CLAUDE.md` (the `./internal/x/...` example
  path is generic).
- **Consumers (evidence):** every consumer sets `CleanStart: true`, so decision 34 changes
  nothing for them; none uses `SessionStore`, `TopicAliasMaximum` or `OnResubscribeError`.

## Carried rows assigned to unit D

| Row | Disposition |
| --- | --- |
| MQ-P0-doc-20 | confirmed → MQ-P3-doc-50 (README "Security" and `SECURITY.md`, text proposed) |
| MQ-P0-data-21 (rest) | confirmed → MQ-P3-doc-50 (the handler-data paragraph of the README section); the field docs were fixed in `ee8330e` and hold (`client.go:59-67`) |
| MQ-P0-bound-19 (doc rest) | confirmed → MQ-P3-doc-67 |
| MQ-P0-test-05 (rest) | confirmed → MQ-P3-doc-68 (`CLAUDE.md:264-265`, `:362-367`; also `README.md:297-298`) |
| MQ-P1-doc-01 | confirmed → MQ-P3-doc-52 |
| MQ-P1-doc-59 | confirmed → MQ-P3-doc-53 (re-traced with `link.settleMu`) |
| MQ-P1-doc-104 | confirmed → MQ-P3-doc-54 (wider: the same errors also come pre-wire) |
| MQ-P1-doc-112 + phase-0 note | confirmed → MQ-P3-doc-55 (plus Connect/Unsubscribe/3.1.1 omissions) |
| Phase-1 implementer note (Suback/Unsuback Version) | confirmed → MQ-P3-doc-56 (all decoders, not only those two) |
| MQ-P2-peer-168 | confirmed → MQ-P3-doc-61 (with peer-06) |
| MQ-P2-conc-169 | confirmed as latent → MQ-P3-doc-66 (no store can be plugged in at HEAD) |
| MQ-P2-data-50 | confirmed → MQ-P3-doc-58 (wording proposed for the coordinator) |
| MQ-P2-data-52 | confirmed → MQ-P3-doc-59 |
| MQ-P2-data-150 | confirmed → MQ-P3-doc-60 |
| MQ-P2-peer-06 | confirmed → MQ-P3-doc-61 |
| MQ-P2-sess-108 | confirmed → MQ-P3-doc-62 |
| MQ-P2-conc-111 | confirmed → MQ-P3-doc-63 |
| MQ-P2-conc-113 | confirmed → MQ-P3-doc-64 |
| MQ-P2-api-112 | confirmed → MQ-P3-doc-65 |
| peer-50 security line in `CHANGELOG.md` | confirmed → MQ-P3-doc-51 (a `### Security` section covering it and the other public security fixes) |
