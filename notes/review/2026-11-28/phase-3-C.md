# Phase 3, unit C (cite) — specification citations

- **Unit:** C ("cite"), finding IDs MQ-P3-*-100..149. Reviewer: Opus.
- **HEAD:** `f109b2d` (branch `review/p3`). Every `file:line` below is at this HEAD.
- **Pinned texts:** `scratchpad/spec/mqtt-v5.0-os.txt` (cited as "v5 l.N"),
  `scratchpad/spec/mqtt-v3.1.1-os.txt` (cited as "v3 l.N").
- **Input:** the coordinator's `p3/cites-raw.txt` / `cites-checked.tsv` (299 citations, all exist in
  at least one pinned text). A lookup helper `p3/C-look.sh` printed each statement or section
  heading from both texts side by side.
- **What was read (counts per class):**

| Class | Citations | Read in context against both texts | Checked by match text only |
| --- | --- | --- | --- |
| Production code (root + `protocol/`, incl. `doc.go`, `errors.go`) | 184 | 184 (all; nearly every one is a reason for behaviour or a contract line) | 0 |
| Docs (`CHANGELOG.md` 31, `CLAUDE.md` 5, `README.md` 3, `e2e/testdata/mosquitto.conf` 1) | 40 | 40 | 0 |
| Tests | 75 | 40 (every doubtful one, every statement ID, every one naming a reason code) | 35 (property/section pairs in `protocol/review_round4_test.go:714-738`, `e2e` property sections, `dispatch_test.go`, `§4.8.2` lines; each section/topic pair checked against the v5 TOC) |

- **Missing citations:** a sample of protocol decisions in `pump.go` (the read-loop switch, AUTH,
  server DISCONNECT, topic-alias resolution, the PINGRESP watchdog), `adapter_tcp.go`
  (`writeFrameCtx` outbound size check, CONNACK checks) and `publish.go`.
- **Probed:** `scratchpad/p3/C-probe/zz_probe_C_test.go` (repo archive at HEAD), run with
  `GOMAXPROCS=1 go test -p 1 -count=1 -run 'TestProbeC' .` — both tests fail at HEAD as expected
  (MQ-P3-peer-104).

## Summary

| ID | Severity | Status | One line |
| --- | --- | --- | --- |
| MQ-P3-cite-100 | low | open | Session Present citations: 5.0 refusal rule is [MQTT-3.2.2-6], and 3.1.1 [MQTT-3.2.2-4] is not the clean-session rule (carried cite-02 + doc-60, unfixed) |
| MQ-P3-cite-101 | note | open | Packet identifier, UTF-8 and varint citations name the wrong statement or only the 5.0 number (carried cite-03, unfixed) |
| MQ-P3-cite-102 | low | open | "a CONNACK is forbidden after the first one ([MQTT-3.2.0-1])" — the 5.0 statement is [MQTT-3.2.0-2]; 3.1.1 has none |
| MQ-P3-cite-103 | low | open | Server Keep Alive cited as §3.2.2.3.15 (Response Information); it is §3.2.2.3.14, [MQTT-3.2.2-21] |
| MQ-P3-peer-104 | low | open | Topic-alias teardown reason codes are swapped against §3.3.4: unknown alias sends 0x94 (spec 0x82), alias 0 sends 0x81 (spec 0x94); a test pins the wrong one |
| MQ-P3-cite-105 | note | open | A PUBCOMP's 0x92 cited as §3.6.2.1 (PUBREL); PUBCOMP reason codes are §3.7.2.1 |
| MQ-P3-cite-106 | low | open | "A broker sends one copy per matching subscription (§3.3.4)" — §3.3.4 requires one copy and only permits further copies (MAY) |
| MQ-P3-cite-107 | note | open | CONNACK limits of 0 called something "the client MUST refuse"; the spec makes them a Protocol Error the client SHOULD close on (§4.13.1) |
| MQ-P3-cite-108 | note | open | "[MQTT-4.4.0-1] requires the replay ahead of any new traffic" — §4.4 requires the resend, not its position before new traffic |
| MQ-P3-cite-109 | note | open | `Message.Retain` doc (§3.3.1.3) says true means a retained replay; under `WithRetainAsPublished` a live retained publish is true too ([MQTT-3.3.1-13]) |
| MQ-P3-cite-110 | note | open | Missing citations for three protocol decisions (server AUTH → 0x82, PINGRESP watchdog, outbound size check) |
| MQ-P3-cite-111 | note | open | Version labels: 5.0-only sections or statements cited on paths that run on both dialects without the 3.1.1 counterpart |

Counts: high 0, medium 0, low 5, note 7. Held: none.

## Findings

### MQ-P3-cite-100 — the Session Present citations (carried cite-02 + doc-60)

- **Where:** `protocol/connect.go:161-164`, `:183-184`; `adapter_tcp.go:447-449`, `:651-660`;
  `CHANGELOG.md:131-132` (Unreleased); `review_round4_test.go:720-722`;
  `protocol/review_round4_test.go:841`; `protocol/truncation_test.go:113-115`;
  `protocol/fuzz_test.go:52-53`.
- **Claim:** Two different mistakes, one family.
  1. The refusal rule ("a server refusing the connection MUST set Session Present to 0") is
     [MQTT-3.2.2-4] in 3.1.1 (v3 l.2017-2018) but [MQTT-3.2.2-6] in 5.0 (v5 l.3072-3074). The
     5.0 [MQTT-3.2.2-4] is the client's duty to close on an unexpected Session Present 1
     (v5 l.3062-3065). `connect.go:162`, `:183` ("[MQTT-3.2.2-4] (v5)"),
     `protocol/review_round4_test.go:841`, `truncation_test.go:114`, `fuzz_test.go:53` use the 5.0
     ID for the 5.0 refusal rule.
  2. The clean-start rule: `adapter_tcp.go:652-660` says "[MQTT-3.2.2-4] (MQTT 3.1.1 §3.2.2.2): a
     CONNECT carrying Clean Start / Clean Session = 1 obliges the broker to answer with Session
     Present = 0 … the client MUST close the connection". In 3.1.1 the server rule is
     [MQTT-3.2.2-1] (v3 l.1996-1999) and the client "can choose whether to proceed with the
     Session or to disconnect" (v3 l.2010-2014); in 5.0 the server rule is [MQTT-3.2.2-2]
     (v5 l.3051-3054) and the client MUST close is [MQTT-3.2.2-4]. `adapter_tcp.go:448`,
     `CHANGELOG.md:132` and `review_round4_test.go:720-722` repeat "[MQTT-3.2.2-4] forbids …" for
     both dialects.
- **Behaviour:** correct and defensible (refusal on both dialects, `connect.go:190-192`,
  `adapter_tcp.go:661`). Only the citations and the "MUST" on 3.1.1 are wrong.
- **Proposed text:**
  - `protocol/connect.go:161-164`: "Session Present may only be set alongside a success reason
    code (5.0 [MQTT-3.2.2-6], §3.2.2.1.1 / 3.1.1 [MQTT-3.2.2-4], §3.2.2.2: a server refusing the
    connection MUST set Session Present to 0), so the combination is rejected on both versions."
  - `protocol/connect.go:183`: "// [MQTT-3.2.2-6] (v5) / [MQTT-3.2.2-4] (v3.1.1): a refused
    connection carries Session Present = 0."
  - `protocol/review_round4_test.go:841`: "([MQTT-3.2.2-6] v5 / [MQTT-3.2.2-4] v3.1.1)";
    `truncation_test.go:114` and `fuzz_test.go:53`: "[MQTT-3.2.2-6]" (both build 5.0 bodies).
  - `adapter_tcp.go:448`: "a broker that resumed one (5.0 [MQTT-3.2.2-4]: a client without
    session state MUST close on Session Present = 1; 3.1.1 §3.2.2.2 leaves it to the client)".
  - `adapter_tcp.go:652-660`: "5.0 [MQTT-3.2.2-2] / 3.1.1 [MQTT-3.2.2-1]: a broker accepting
    Clean Start / Clean Session = 1 MUST answer with Session Present = 0. … On 5.0 the client MUST
    then close the connection ([MQTT-3.2.2-4]); 3.1.1 lets the client choose (§3.2.2.2), and this
    client closes on both."
  - `review_round4_test.go:720-722`: "5.0 [MQTT-3.2.2-4] makes that combination one the client
    MUST close the connection over; on 3.1.1 (§3.2.2.2, [MQTT-3.2.2-1]) closing is the client's
    choice, and this client makes it".
  - `CHANGELOG.md:132` (Unreleased): "MQTT 5.0 [MQTT-3.2.2-4] forbids accepting a resumed one
    (3.1.1 §3.2.2.2 leaves it to the client; this client refuses on both)". The released line
    `CHANGELOG.md:535` (1.3.0) stays as history.
- **Measured:** reading (lines above). **Guard:** the phase-3 cite script, extended with a
  per-version table of the IDs that differ in content between the texts (3.2.2-1…-6, 3.1.3-7,
  4.3.2-2, 4.3.3-2, 2.2.1-x vs 2.3.1-x). **Break:** no. **Needs coordinator:** no (comments only).

### MQ-P3-cite-101 — packet identifier, UTF-8 and varint citations (carried cite-03)

- **Where (phase-1 lines moved):**
  - `protocol/publish.go:98` and `protocol/publish_test.go:209` cite [MQTT-2.2.1-2] for "a QoS
    1/2 PUBLISH requires a non-zero packet id"; 5.0 [MQTT-2.2.1-2] is "QoS 0 MUST NOT carry one"
    (v5 l.1567-1568). The decoder reads a server PUBLISH: 5.0 [MQTT-2.2.1-4] (v5 l.1572-1574),
    3.1.1 [MQTT-2.3.1-1] (v3 l.1152-1154).
  - `protocol/publish.go:231`, `:244` (`EncodeAck`), `:277` (`DecodeAck`) cite [MQTT-2.2.1-3]
    (the client's rule for new SUBSCRIBE/UNSUBSCRIBE/PUBLISH, v5 l.1569-1571). An ack carries the
    identifier of the PUBLISH it answers: 5.0 [MQTT-2.2.1-5] (v5 l.1582-1584), 3.1.1
    [MQTT-2.3.1-6] (v3 l.1166-1168).
  - `protocol/subscribe.go:170` (`DecodeSuback`), `:285` (`DecodeUnsuback`) cite [MQTT-2.2.1-3];
    the SUBACK/UNSUBACK rule is 5.0 [MQTT-2.2.1-6] (v5 l.1584-1586), 3.1.1 [MQTT-2.3.1-7]
    (v3 l.1168-1170).
  - `protocol/publish.go:32`, `subscribe.go:68`, `:234` (encoders) cite [MQTT-2.2.1-3] correctly
    for 5.0 and miss 3.1.1 [MQTT-2.3.1-1]; `protocol/review_round4_test.go:388` ("packet
    identifier 0 is illegal wherever one is carried ([MQTT-2.2.1-3])") names one of four rules.
  - `protocol/wire.go:288-289`, `:416-417`, `protocol/spec_guards_test.go:81-82` cite
    [MQTT-1.5.4-1/-2/-3] for both dialects; the 3.1.1 statements are [MQTT-1.5.3-1/-2/-3]
    (v3 l.698-702, l.703-705, l.713-716).
  - `protocol/wire.go:246`, `:394` apply [MQTT-1.5.5-1] (minimal varint, v5 l.1163-1164) to 3.1.1
    as well; 3.1.1 §2.2.3 (v3 l.1038ff.) has no such statement. Stricter than 3.1.1 requires;
    acceptable, but the comment should say so.
- **Proposed text:**
  - `publish.go:98` / `publish_test.go:209`: "[MQTT-2.2.1-4] (v5) / [MQTT-2.3.1-1] (v3.1.1): a
    QoS>0 PUBLISH requires a non-zero packet id".
  - `publish.go:231`, `:244`, `:277`: "([MQTT-2.2.1-5] / 3.1.1 [MQTT-2.3.1-6]: an acknowledgement
    carries the identifier of the PUBLISH it answers, which is never 0)".
  - `subscribe.go:170`, `:285`: "([MQTT-2.2.1-6] / 3.1.1 [MQTT-2.3.1-7])".
  - `publish.go:32`, `subscribe.go:68`, `:234`: "([MQTT-2.2.1-3] / 3.1.1 [MQTT-2.3.1-1])";
    `protocol/review_round4_test.go:388`: "([MQTT-2.2.1-3] to -6; 3.1.1 [MQTT-2.3.1-1], -6, -7)".
  - `wire.go:289`, `:416-417`, `spec_guards_test.go:81-82`: "[MQTT-1.5.4-1] (3.1.1
    [MQTT-1.5.3-1])", "[MQTT-1.5.4-2] (3.1.1 [MQTT-1.5.3-2])", "[MQTT-1.5.4-3] (3.1.1
    [MQTT-1.5.3-3])".
  - `wire.go:246`: "[MQTT-1.5.5-1] (MQTT 5.0) fixes exactly one encoding per value; 3.1.1 §2.2.3
    states no such rule, and this codec applies the 5.0 rule on both dialects."
- **Measured:** reading. **Guard:** cite script per-version table (see cite-100). **Break:** no.
  **Needs coordinator:** no.

### MQ-P3-cite-102 — the second-CONNACK rule

- **Where:** `pump.go:230-233`: "a CONNACK is additionally forbidden after the first one
  ([MQTT-3.2.0-1]). Receiving any of them is a §4.13 Protocol Error".
- **Claim:** 5.0 [MQTT-3.2.0-1] is "send a CONNACK with 0x00 before any packet other than AUTH"
  (v5 l.3000-3001); "MUST NOT send more than one CONNACK" is [MQTT-3.2.0-2] (v5 l.3002-3003).
  3.1.1 [MQTT-3.2.0-1] is "the first packet … MUST be a CONNACK" (v3 l.1911-1912) and 3.1.1 has no
  statement against a second one (grep: no match); there the teardown rests on [MQTT-4.8.0-1]
  (v3 l.3985-3988). The branch runs on both dialects, and §4.13 is the 5.0 section; 3.1.1's is
  §4.8.
- **Proposed text:** "… and a CONNACK is additionally forbidden after the first one (5.0
  [MQTT-3.2.0-2]; 3.1.1 has no numbered statement). Receiving any of them is a Protocol Error (5.0
  §4.13; 3.1.1 §4.8, [MQTT-4.8.0-1]), not a frame to log and read past". `CHANGELOG.md:545`
  (released 1.3.0) stays.
- **Measured:** reading. **Guard:** cite script. **Break:** no. **Needs coordinator:** no.

### MQ-P3-cite-103 — Server Keep Alive section number

- **Where:** `adapter_tcp.go:1776-1777`: "A broker Server Keep Alive wins even below the client
  floor (spec §3.2.2.3.15 MUST)".
- **Claim:** §3.2.2.3.15 is Response Information (v5 TOC l.348-349). Server Keep Alive is
  §3.2.2.3.14, and the MUST is [MQTT-3.2.2-21] (v5 l.3404-3406; also [MQTT-3.1.2-21] in §3.1.2.10,
  v5 l.2343-2345). `e2e/testdata/mosquitto.conf:17` and `e2e/v5features_test.go:180` cite
  §3.2.2.3.14 correctly.
- **Proposed text:** "(MQTT 5.0 §3.2.2.3.14, [MQTT-3.2.2-21]: the client MUST use the Server Keep
  Alive)".
- **Measured:** reading. **Guard:** cite script could check a section number against the topic
  word on the same line (here "Server Keep Alive" vs the heading "Response Information").
  **Break:** no. **Needs coordinator:** no.

### MQ-P3-peer-104 — topic-alias teardown reason codes do not follow §3.3.4

- **Where:** `pump.go:268-272` → `pump.go:357-367` (`resolveTopicAlias`: an unknown alias with an
  empty topic returns `ok=false`, and the caller sends `protocol.TopicAliasInvalid`, 0x94);
  `protocol/properties.go:205-212` / the decode of property 0x23 (a Topic Alias of 0 is an
  `ErrMalformedPacket`, so `pump.go:255-265` sends 0x81). Guard pinning the wrong code:
  `inbound_qos1_test.go:103-137` (`TestInboundUnknownTopicAliasDisconnects0x94`, from MQ-P0-test-06).
  Doc: `CLAUDE.md:168-171` ("an invalid alias closes the connection with reason `0x94`").
- **Reference:** v5 §3.3.4, "If the PUBLISH packet contains a Topic Alias, the receiver processes
  it as follows" (v5 l.4001-4022): rule 1, "A Topic Alias value of 0 or greater than the Maximum
  Topic Alias is a Protocol Error, the receiver uses DISCONNECT with Reason Code of 0x94";
  rule 3a, no mapping and "a zero length Topic Name field it is a Protocol Error and the receiver
  uses DISCONNECT with Reason Code of 0x82". §4.13.1 (v5 l.7194-7203): use 0x81/0x82 "unless a
  more specific Reason Code has been defined".
- **Claim:** The two cases are swapped. Unknown alias → 0x94 (spec 0x82); alias 0 → 0x81 (spec
  0x94). Alias above `TopicAliasMaximum` → 0x94 is right (`review_round7_premerge_test.go:127-147`).
  Found as a missing citation: `resolveTopicAlias` cites §3.3.2.3.4 only, which defines the
  property but not the receiver's reason codes. EMQX itself answers Topic Alias 0 with 0x94 at
  ingress (`phase-2-verify.md:28`).
- **Consequence:** the teardown happens either way; only the reason byte sent to the broker is
  wrong. A conformant broker sends neither case. Low.
- **Measured:** `scratchpad/p3/C-probe/zz_probe_C_test.go`:
  `TestProbeCUnknownTopicAliasDisconnects0x82` fails with "DISCONNECT reason = 0x94, want 0x82";
  `TestProbeCTopicAliasZeroDisconnects0x94` fails with "DISCONNECT reason = 0x81, want 0x94"
  (`GOMAXPROCS=1 go test -p 1 -count=1 -run 'TestProbeC' .`, 2026-11-29).
- **Proposed fix (smallest):** `resolveTopicAlias` returns the reason code with `ok=false`: 0x94
  for 0 / above maximum, 0x82 (`ProtocolErrorReason`) for an unknown alias with an empty topic. For
  alias 0: the 0x23 value check in the property decoder marks its error so `handlePublish` can
  tell it apart (for example, wrap `ErrProtocolViolation` as well as `ErrMalformedPacket` for
  that value, which keeps `errors.Is(err, ErrMalformedPacket)` true for existing callers), and
  `handlePublish` sends 0x94 for it. Comment the rule as "§3.3.4, Topic Alias rules 1 and 3a".
- **Guard:** the two probes lifted as tests; `TestInboundUnknownTopicAliasDisconnects0x94`
  renamed and flipped to 0x82; `CLAUDE.md:168-171` reworded ("0x94 for 0 or above the maximum,
  0x82 for an alias with no mapping").
- **Break:** no (wire reason byte only). **Needs coordinator:** yes (inbound decode
  classification and wire behaviour).

### MQ-P3-cite-105 — PUBCOMP reason code section

- **Where:** `pump.go:444-446` (`handleInboundPubrel`): the PUBCOMP "is answered with 0x92 Packet
  Identifier not found (§3.6.2.1)".
- **Claim:** §3.6.2.1 is the PUBREL Reason Code; the packet sent here is a PUBCOMP, §3.7.2.1
  (v5 TOC l.463-464), whose table also lists 0x92. `pump.go:610` (a PUBREL with 0x92, §3.6.2.1)
  and `review_round4_test.go:813` (PUBREL) are right.
- **Proposed text:** "answered with 0x92 Packet Identifier not found (§3.7.2.1)".
- **Measured:** reading. **Break:** no. **Needs coordinator:** no.

### MQ-P3-cite-106 — "one copy per matching subscription"

- **Where:** `options.go:129-133`, `README.md:166-167`, `dispatch_test.go:248`; released
  `CHANGELOG.md:404` (1.5.0) and `:313-315` (1.6.0) stay as history.
- **Claim:** "a broker sends one copy of a PUBLISH per matching subscription (§3.3.4)". §3.3.4
  (v5 l.3966-3972): with overlapping subscriptions "the Server MUST deliver the message to the
  Client respecting the maximum QoS of all the matching subscriptions [MQTT-3.3.4-2]. In addition,
  the Server MAY deliver further copies of the message, one for each additional matching
  subscription". One copy per subscription is what Mosquitto 2.1.2 does (measured, as the text
  says), not what §3.3.4 prescribes. The README states this as the reason the feature exists, so
  the reach is real; behaviour does not depend on it (dispatch handles both a single copy with
  all identifiers, [MQTT-3.3.4-4], and one copy per subscription, [MQTT-3.3.4-5]).
- **Proposed text (README, mirror in `options.go` and the test):** "A broker may send one copy of
  a PUBLISH *per matching subscription* (§3.3.4: one copy is required, [MQTT-3.3.4-2], further
  copies are allowed; Mosquitto 2.1.2 sends one per subscription on both dialects)."
- **Measured:** reading. **Break:** no. **Needs coordinator:** no (docs; unit D owns the
  surrounding prose).

### MQ-P3-cite-107 — "MUST refuse" for a CONNACK limit of 0

- **Where:** `adapter_tcp.go:1688-1691` ("the MQTT 5.0 CONNACK limits the spec declares a
  Protocol Error the client MUST refuse"); `adapter_tcp.go:791-793` ("a connect whose CONNACK the
  spec forbids this client from proceeding on (a §3.2.2.3 limit of 0, …)").
- **Claim:** §3.2.2.3.3 and §3.2.2.3.6 make a value of 0 a Protocol Error (no numbered
  statement). What a client does with a Protocol Error is §4.13.1: it "SHOULD close the Network
  Connection" and SHOULD send DISCONNECT (v5 l.7194-7200). MUST is overstated; the refusal is a
  sound reading of a SHOULD. (Session Present 1 after Clean Start, the other case of
  `refuseConnack`, is a MUST on 5.0, see cite-100.)
- **Proposed text:** `adapter_tcp.go:1688`: "rejects the MQTT 5.0 CONNACK limits the spec
  declares a Protocol Error — a Receive Maximum of 0 (§3.2.2.3.3) … and a Maximum Packet Size of 0
  (§3.2.2.3.6); the client SHOULD close on a Protocol Error (§4.13.1) and does." `:791`:
  "aborts a connect whose CONNACK this client will not proceed on (a §3.2.2.3 limit of 0, a
  Protocol Error, §4.13.1; or Session Present = 1 against a Clean Start, 5.0 [MQTT-3.2.2-4])".
- **Measured:** reading. **Break:** no. **Needs coordinator:** no.

### MQ-P3-cite-108 — replay "ahead of any new traffic"

- **Where:** `adapter_tcp.go:698-701` ("the spec requires unacknowledged PUBLISH/PUBREL packets to
  be re-sent ahead of any new traffic on a resumed session ([MQTT-4.4.0-1] / v5 §4.4)");
  `review_round3_test.go:158-159`.
- **Claim:** [MQTT-4.4.0-1] (v5 l.6439-6444, v3 l.3774-3777) requires the resend with the
  original identifiers on reconnect; it says nothing of its position relative to new packets.
  §4.6 orders resent PUBLISHes among themselves ([MQTT-4.6.0-1], v5 l.6492-6495). Replay first is
  this client's choice (good: it keeps per-topic order); the comment presents it as a spec rule.
- **Proposed text:** "the spec requires unacknowledged PUBLISH/PUBREL packets to be re-sent on a
  resumed session ([MQTT-4.4.0-1], both versions, in their original order, [MQTT-4.6.0-1]); this
  client sends them before any new traffic, and a concurrent Publish passes the link check the
  instant the pointer is stored." Test comment: "re-sent before any concurrently issued fresh
  PUBLISH can reach the wire (this client's ordering on top of [MQTT-4.4.0-1])". `CHANGELOG.md:609`
  (released 1.3.0) stays.
- **Measured:** reading. **Break:** no. **Needs coordinator:** no.

### MQ-P3-cite-109 — `Message.Retain` and Retain As Published

- **Where:** `client.go:77-80` ("true when the broker re-delivered this as the retained message
  for the filter on (re)subscribe rather than as a live publish"), `client.go:112-114`.
- **Claim:** True for 3.1.1 ([MQTT-3.3.1-9], v3 l.2169-2171) and for a 5.0 subscription with
  Retain As Published 0 ([MQTT-3.3.1-12], v5 l.3613-3616). With `WithRetainAsPublished`
  (`options.go:112-117`) the broker copies the publisher's flag ([MQTT-3.3.1-13], v5 l.3618-3620),
  so a live retained publish arrives with `Retain` true and a handler following the
  `MessageHandler` advice drops a live command.
- **Proposed text (`client.go:77`):** "Retain is the PUBLISH retain bit (§3.3.1.3): true when the
  broker delivered this as a retained message on (re)subscribe rather than as a live publish —
  except on a subscription with [WithRetainAsPublished], where the broker keeps the publisher's
  flag ([MQTT-3.3.1-13]) and a live retained publish is true as well." One clause on
  `WithRetainAsPublished` pointing back.
- **Measured:** reading (no probe; the mock broker's RAP forwarding is not this unit's to test).
  **Break:** no. **Needs coordinator:** no (godoc; unit D may take it).

### MQ-P3-cite-110 — missing citations (sample)

- `pump.go:224-227`: a server AUTH on 5.0 is "a protocol error here" with no reference. The rule
  is [MQTT-4.12.0-6] (v5 l.7077-7080: without an Authentication Method in the CONNECT "the Server
  MUST NOT send an AUTH packet"); this client never sends one. Proposed: "This client sends no
  Authentication Method, so a server AUTH breaks [MQTT-4.12.0-6]: a Protocol Error (§4.13.1)."
- `pump.go:20-27` (`pingTimeoutThreshold`): the watchdog's protocol basis is §3.1.2.10 (v5
  l.2350-2352, 3.1.1 §3.1.2.10): "If a Client does not receive a PINGRESP … within a reasonable
  amount of time … it SHOULD close". Proposed: add "(§3.1.2.10: the client SHOULD close after a
  reasonable time without PINGRESP; two intervals is this client's reasonable time)".
- `adapter_tcp.go:1222-1226` (`writeFrameCtx` → `ErrPacketTooLarge`): the outbound size check is
  [MQTT-3.2.2-15] (v5 l.3291-3292), cited only on the replay path (`adapter_tcp.go:970`).
  Proposed: "// [MQTT-3.2.2-15]: never send a packet above the broker's Maximum Packet Size."
- Sampled and found cited or self-evident: the read-loop switch (`pump.go:205-240`, after
  cite-102), `handleServerDisconnect` (`pump.go:661-677`, no rule needed), topic-alias resolution
  (now MQ-P3-peer-104), `publish.go:59-66` limits, the Receive Maximum checks.
- **Break:** no. **Needs coordinator:** no.

### MQ-P3-cite-111 — version labels on two-dialect paths

- `session.go:369-370` "(§4.4 forbids resending on the same connection)": the prohibition is 5.0
  [MQTT-4.4.0-1] ("MUST NOT resend messages at any other time", v5 l.6443-6444); 3.1.1 §4.4 only
  says the reconnect is the one required resend (v3 l.3777-3778). Proposed: "(5.0 §4.4 forbids
  resending on the same connection, [MQTT-4.4.0-1]; 3.1.1 makes the reconnect the only required
  resend)".
- `adapter_tcp.go:273`, `publish.go:408` (identifier held until the ack, [MQTT-2.2.1-3]): the
  3.1.1 counterpart is [MQTT-2.3.1-2] / [MQTT-2.3.1-3] (v3 l.1154-1161). Proposed:
  "([MQTT-2.2.1-3]; 3.1.1 [MQTT-2.3.1-3])".
- `options.go:170-171` `SessionPresent` "(§3.2.2.1.1)": a 3.1.1 field too, §3.2.2.2 there.
  Proposed: "(5.0 §3.2.2.1.1, 3.1.1 §3.2.2.2)".
- `adapter_tcp.go:646` "a §3.2.2.3 Protocol Error": §3.2.2.3 is "Connect Return code" in 3.1.1
  (v3 l.2019); the branch is 5.0-only. Proposed: "an MQTT 5.0 §3.2.2.3 Protocol Error".
- **Break:** no. **Needs coordinator:** no.

## Read and found sound

- **cite-50 lesson (re-check of MQ-P0-cite-50):** the fix comments and the CHANGELOG cite the
  client-side prose, not a server-binding ID: `pump.go:93-96` (§3.1.2.11.4: v5 l.2472-2475,
  "If a Client receives a packet whose size exceeds this limit … uses DISCONNECT with Reason Code
  0x95"; §4.13.1: v5 l.7194-7203), `pump.go:384-385` and `CHANGELOG.md:202` (§3.3.4: v5
  l.4060-4064, client 0x93), `CHANGELOG.md:196-198`, `review_round5_test.go:235`, `:334`.
  [MQTT-3.1.2-24], [MQTT-4.13.1-1] and [MQTT-3.3.4-9]-as-client-duty appear nowhere outside
  `notes/`. `pump.go:311` cites [MQTT-4.3.3-9] for the receiver's duty after PUBREC ≥ 0x80
  (v5 l.6421-6424), which binds the receiver, i.e. this client: correct.
- **3.1.1 oversized PUBLISH** (`pump.go:97-107`, `CHANGELOG.md:186-194`): §2.2.3 is 3.1.1
  Remaining Length (v3 l.1038); [MQTT-4.3.2-2] and [MQTT-4.3.3-2] in 3.1.1 are the receiver
  rules with "having accepted ownership" and the PUBREC-duplicate / PUBCOMP duties (v3
  l.3658-3667, l.3720-3735) — the 3.1.1 numbering, right on this 3.1.1 path (in 5.0 the same IDs
  are sender rules); [MQTT-4.8.0-2] Transient Error (v3 l.3989-3994), 3.1.1-only, right.
- **Content refusal** (`pump.go:304-311`, `protocol/errors.go:71-84`): §4.13.1 SHOULD for a
  client quoted correctly; §5.4.9.2 (v5 l.7462-7493) lists rejection with ≥ 0x80 as an option;
  §1.5.4, [MQTT-3.3.2-2] (both texts), §3.3.2.3.2 right. `protocol/publish.go:114` /
  `review_round7_content_test.go:231` cite 3.1.1 [MQTT-1.5.3-1] for the mandatory close
  (v3 l.700-702), right for the UTF-8 case (the wildcard case rests on [MQTT-4.8.0-1]; not worth a
  row).
- **3.1.1-only statements on 3.1.1 paths:** [MQTT-3.1.3-7] (`protocol/connect.go:97`,
  `adapter_tcp.go:456`, `CHANGELOG.md:140`, tests; v3 l.1813-1814 — the 5.0 ID is a server rule
  and every site labels it 3.1.1); 3.1.1 §3.1.2.9 password flag (`connect.go:49`,
  `CHANGELOG.md:823`; v3 l.1596-1604); 3.1.1 §2.2.1 type 15 (`pump.go:219`); [MQTT-3.14.4-3]
  (`pump.go:695`, `adapter_tcp.go:797`, `CHANGELOG.md:658`, `mockbroker_raw_test.go:230`; v3
  l.3523-3527, server discards the Will on DISCONNECT — cited as the server's behaviour, right).
- **Property table** (`protocol/properties.go:194-205`, `protocol/review_round4_test.go:714-738`):
  every id/section pair matches the v5 TOC (0x01 §3.3.2.3.2, 0x17 §3.1.2.11.7, 0x19 §3.1.2.11.6,
  0x21 §3.1.2.11.3/§3.2.2.3.3, 0x23 §3.3.2.3.4, 0x24 §3.2.2.3.4, 0x25 §3.2.2.3.5, 0x28/0x29/0x2A
  §3.2.2.3.11-13, 0x27 §3.1.2.11.4/§3.2.2.3.6); "Maximum QoS 0 or 1" matches §3.2.2.3.4.
- **Subscription identifiers:** §3.8.2.1.2 range 1..268 435 455 and "0 is a Protocol Error"
  (`client.go:43`, `publish.go:303`, `options.go:125`, `README.md:151`); §3.3.4 "every
  subscription it forwarded for" (`pump.go:817-822`, `README.md:173`, `CLAUDE.md:189`,
  `dispatch_test.go:423`, `:466`) matches [MQTT-3.3.4-4] and [MQTT-3.3.4-5];
  [MQTT-3.3.4-6] (client MUST NOT send one) right in `protocol/doc.go:79`, `properties.go:132`.
- **Flow control:** §4.9 (send quota not past its initial value, re-initialised per connection,
  v5 l.6844-6884) at `session.go:304`, `:334`, `publish.go:127`, `adapter_tcp.go:832-839`;
  [MQTT-3.3.4-7] client-binding; [MQTT-4.9.0-2] in `review_round7_session_test.go:24`.
- **Outbound limits:** [MQTT-3.2.2-11], -14, -15 (client-binding, v5 l.3240-3242, 3271-3273,
  3291-3292) at `publish.go:63-65`, `adapter_tcp.go:970-972`; [MQTT-3.3.2-14] Response Topic
  (v5 l.3751-3752) and §3.3.2.3.5; [MQTT-3.8.3-4] No Local on a shared subscription (v5
  l.4736-4737); `options.go:227` 0x9E/0xA1/0xA2 with §3.2.2.3.11-13.
- **Topics:** §4.7 identical in both texts for wildcard matching; §4.7.1.2 parent level;
  [MQTT-4.8.2-1]/[MQTT-4.8.2-2] split as the code splits them (v5 l.6730-6736); "MQTT-4.7.2-1"
  (`topic.go:63`) is a Server rule and is described as the rule, not as a client duty.
- **Wire:** §2.1.2/§2.2.1 packet types, §2.1.3/§2.2.2 flags, §2.1.4 total packet size,
  [MQTT-3.3.1-2] DUP at QoS 0 (both texts), §3.3.2.1, [MQTT-4.7.3-1], §3.9.3 / §3.11.3 reason
  sets (5.0 table and 3.1.1 return codes).
- **Keep alive:** §3.1.2.10 "a Keep Alive value of 0 has the effect of turning off the Keep Alive
  mechanism" (v5 l.2353-2355) at `options.go:182`, `:189`, `adapter_tcp.go:1740`, `pump.go:992`;
  §3.1.2.11.3 "absent → 65,535" (v5 l.2451-2452) at `adapter_tcp.go:44`.
- **e2e:** §3.3.2.3.3 expiry, §3.3.2.3.7 User Properties unaltered and in order, §3.3.1.3
  empty retained payload deletes, §3.2.2.3.14 in `mosquitto.conf:17`.

## Carried rows

| Row | Disposition |
| --- | --- |
| MQ-P1-cite-02 + MQ-P1-doc-60 (merged) | **confirmed → MQ-P3-cite-100**; unfixed at HEAD, lines moved (`connect.go:162`, `:183`; `adapter_tcp.go:448`, `:652`), plus three test comments and one Unreleased CHANGELOG line that copy it |
| MQ-P1-cite-03 | **confirmed → MQ-P3-cite-101**; unfixed at HEAD, lines moved; adds `spec_guards_test.go:81-82` and `review_round4_test.go:388` |
| MQ-P0-cite-50 (re-check) | **holds (fixed-already)**: the fix comments and `CHANGELOG.md` cite §3.1.2.11.4, §3.3.4 and §4.13.1 client prose and no server-binding ID; see "Read and found sound" |

Files written: this report. No held file (nothing exploitable). Probe dir:
`/tmp/claude-1000/-home-markus-Dokumente-GitHub/be776e20-824b-4c7e-96d5-115783da77b6/scratchpad/p3/C-probe/`
(`zz_probe_C_test.go`).
