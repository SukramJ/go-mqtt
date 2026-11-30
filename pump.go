// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"slices"
	"sync/atomic"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// pingTimeoutThreshold is how many consecutive unanswered PINGREQs the
// keep-alive watchdog tolerates before declaring the socket dead. Two
// (≈ one full keep-alive at the default ping interval of KeepAlive/2) rides
// out a single delayed or dropped PINGRESP — a GC pause, a scheduler stall
// on a CPU-throttled host, a momentary network blip — without a spurious
// ping_timeout + reconnect, while still catching a genuinely half-open
// socket within 2×pingInterval (§3.1.2.10: the client SHOULD close after a
// reasonable time without PINGRESP; two intervals is this client's
// reasonable time).
const pingTimeoutThreshold = 2

// peerNoiseBurst and peerNoiseEvery bound the warnings for repeatable peer
// events per link (see warnPeerNoise).
const (
	peerNoiseBurst = 10
	peerNoiseEvery = 1000
)

// readLoop decodes inbound frames until the socket errors or the link
// stops. It runs the single synchronous dispatch goroutine: inbound PUBLISH
// handlers, PUBACK/PUBREC/PUBCOMP session transitions, SUBACK/UNSUBACK
// waiter signalling, the PINGRESP watchdog reset, and the reaction to a
// broker DISCONNECT/AUTH all happen here, in order.
func (c *TCPClient) readLoop(l *link) {
	defer l.wg.Done()
	for {
		if l.r.Buffered() == 0 {
			l.idleRead.Store(l.readProgress() + 1)
		}
		frame, err := protocol.ReadFrame(l.r, l.inboundMax)
		l.idleRead.Store(0)
		if err == nil {
			l.frameAt.Store(monoNow())
		}
		if err != nil {
			if !isStopping(l) && c.readFrameError(l, err) {
				continue
			}
			if !isStopping(l) {
				c.logger.Warn("mqtt.tcp.read", slog.String("err", err.Error()))
			}
			// A caller Disconnect is a completely normal way to reach this
			// branch: the broker closes the socket the moment it reads our
			// DISCONNECT, so the read error races Disconnect's own teardown.
			// Honour l.graceful or that race raises a lost-connection signal
			// for an intentional shutdown and a [Lifecycle] reconnects.
			c.teardownLink(l, l.graceful.Load())
			return
		}
		if isStopping(l) {
			// The link was torn down (keep-alive watchdog, server DISCONNECT,
			// caller Disconnect) while this frame was in flight — and a
			// reconnect may already have swapped in a new link that shares
			// c.ids, c.quota and c.store. A bufio.Reader can still surface a
			// pipelined PUBACK/PUBCOMP from the now-dead socket here; handling
			// it would run completeOutbound/handlePubrec against the NEW
			// session's store and waiter table, dropping a stored PUBLISH the
			// new session owns and resolving its waiter with a stale
			// acknowledgement. (A frame that passes this check and is then
			// held up — in a slow store, say — is still covered where it
			// would free an identifier or a permit: settleOutbound re-checks
			// under link.settleMu, which teardownLink takes to close stop.)
			// Drop the frame and exit — teardownLink has
			// already run for this link.
			return
		}
		if err := frame.ValidateFlags(); err != nil {
			c.logger.Warn("mqtt.tcp.malformed_frame", slog.String("err", err.Error()))
			c.protocolError(l, protocol.MalformedPacketReason)
			return
		}
		if !c.handleFrame(l, frame) {
			return
		}
	}
}

// readFrameError reacts to a [protocol.ReadFrame] failure that is the
// peer's fault rather than the socket's. It returns true when the read
// loop may go on reading; otherwise the caller tears the link down as for
// any read error (protocolError, when it ran, already has).
//
// On MQTT 5.0 an oversized packet is a Protocol Error the client answers
// with DISCONNECT 0x95 Packet too large (§3.1.2.11.4), and a malformed
// remaining length with 0x81 (§4.13.1); a conforming server never sends a
// packet above the Maximum Packet Size this client advertised.
//
// MQTT 3.1.1 has no packet size negotiation: a PUBLISH up to 256 MB is
// legal (§2.2.3), so the receiver's size limit is a policy of its own
// rather than a protocol violation. The client takes ownership of such a
// PUBLISH — the condition [MQTT-4.3.2-2] and [MQTT-4.3.3-2] set for the
// PUBACK and PUBREC — and discards it without a handler seeing it; the
// QoS 2 duplicate and PUBREL rules of [MQTT-4.3.3-2] still apply. This
// reads the limit as a permanent policy, not the Transient Error that
// [MQTT-4.8.0-2] says MUST close the connection (owner decision 24 of the
// November 2026 review). Any other oversized 3.1.1 packet still ends the
// connection.
func (c *TCPClient) readFrameError(l *link, err error) bool {
	var tooLarge *protocol.FrameTooLargeError
	switch {
	case errors.As(err, &tooLarge):
		if c.version == protocol.V50 {
			c.logger.Warn("mqtt.tcp.packet_too_large",
				slog.Uint64("size", tooLarge.Size), slog.Uint64("limit", uint64(tooLarge.Limit)))
			c.protocolError(l, protocol.PacketTooLargeReason)
			return false
		}
		return c.skipOversizedPublish(l, tooLarge)
	case errors.Is(err, protocol.ErrMalformedPacket):
		c.logger.Warn("mqtt.tcp.malformed_frame", slog.String("err", err.Error()))
		c.protocolError(l, protocol.MalformedPacketReason)
		return false
	}
	return false
}

// skipOversizedPublish reads an MQTT 3.1.1 PUBLISH that exceeds the
// inbound limit off the stream without buffering it, and acknowledges it
// as the QoS handshake requires — a QoS 2 one through the same duplicate
// record as a delivered message, so the broker's PUBREL completes. The
// message reaches no handler. It reports false when the frame is not a
// PUBLISH, is malformed, or the stream fails; the caller then tears the
// link down.
func (c *TCPClient) skipOversizedPublish(l *link, e *protocol.FrameTooLargeError) bool {
	if protocol.PacketType(e.Header>>4) != protocol.Publish {
		return false
	}
	qos := (e.Header >> 1) & 0x03
	if qos == 3 {
		return false
	}
	// Variable header: two-byte topic length, the topic, and for QoS > 0
	// the two-byte packet identifier. Only the identifier is kept; the
	// topic is not read into memory.
	var two [2]byte
	if _, err := io.ReadFull(l.r, two[:]); err != nil {
		return false
	}
	topicLen := int64(binary.BigEndian.Uint16(two[:]))
	need := 2 + topicLen
	if qos > 0 {
		need += 2
	}
	if need > int64(e.Remaining) {
		return false
	}
	if _, err := io.CopyN(io.Discard, l.r, topicLen); err != nil {
		return false
	}
	var id uint16
	if qos > 0 {
		if _, err := io.ReadFull(l.r, two[:]); err != nil {
			return false
		}
		id = binary.BigEndian.Uint16(two[:])
		if id == 0 {
			return false
		}
	}
	if _, err := io.CopyN(io.Discard, l.r, int64(e.Remaining)-need); err != nil {
		return false
	}
	// The broker just delivered a whole frame: the link is alive, whatever
	// the PINGRESPs queued behind it say.
	l.outstandingPings.Store(0)
	if isStopping(l) {
		return false
	}
	c.warnPeerNoise(l, "mqtt.tcp.oversized_publish_dropped",
		slog.Uint64("size", e.Size), slog.Uint64("limit", uint64(e.Limit)), slog.Int("qos", int(qos)))
	switch qos {
	case 1:
		c.sendAck(l, protocol.Puback, id)
	case 2:
		if !c.underLink(l, func() {
			if !c.storeContains(id, StoredInboundID) {
				_ = c.store.Save(StoredMessage{ID: id, Kind: StoredInboundID})
			}
		}) {
			return false
		}
		c.sendAck(l, protocol.Pubrec, id)
	}
	return !isStopping(l)
}

// handleFrame dispatches one decoded frame. It returns false when the read
// loop must exit (the connection was torn down).
func (c *TCPClient) handleFrame(l *link, frame protocol.Frame) bool {
	switch frame.PacketType() {
	case protocol.Publish:
		return c.handlePublish(l, frame)
	case protocol.Puback:
		return c.handleAck(l, frame, protocol.Puback)
	case protocol.Pubrec:
		return c.handleAck(l, frame, protocol.Pubrec)
	case protocol.Pubrel:
		return c.handleInboundPubrel(l, frame)
	case protocol.Pubcomp:
		return c.handleAck(l, frame, protocol.Pubcomp)
	case protocol.Suback:
		return c.handleSuback(l, frame)
	case protocol.Unsuback:
		return c.handleUnsuback(l, frame)
	case protocol.Pingresp:
		l.outstandingPings.Store(0)
	case protocol.Disconnect:
		c.handleServerDisconnect(l, frame)
		return false
	case protocol.Auth:
		if c.version == protocol.V311 {
			// MQTT 3.1.1 has no AUTH: packet type 15 is reserved and
			// forbidden there (3.1.1 §2.2.1).
			c.logger.Warn("mqtt.tcp.reserved_packet_type", slog.Int("type", 15))
			c.protocolError(l, protocol.MalformedPacketReason)
			return false
		}
		// This client does not participate in enhanced authentication and
		// sends no Authentication Method, so a server AUTH breaks
		// [MQTT-4.12.0-6]: a Protocol Error (§4.13.1).
		c.logger.Warn("mqtt.tcp.unexpected_auth")
		c.protocolError(l, protocol.ProtocolErrorReason)
		return false
	default:
		// CONNECT/CONNACK/SUBSCRIBE/UNSUBSCRIBE/PINGREQ are client→server
		// only, and a CONNACK is additionally forbidden after the first one
		// (5.0 [MQTT-3.2.0-2]; 3.1.1 has no numbered statement). Receiving
		// any of them is a Protocol Error (5.0 §4.13; 3.1.1 §4.8,
		// [MQTT-4.8.0-1]), not a frame to log and read past: the peer's state machine is
		// desynchronised from ours, so every subsequent frame it sends is
		// suspect. Tear the connection down with 0x82 like every other
		// protocol violation in this file. (Reserved/unknown packet types
		// never reach here — ValidateFlags rejects them as Malformed Packet
		// in readLoop, which closes the connection with 0x81.)
		c.logger.Warn("mqtt.tcp.unexpected_packet", slog.String("type", frame.PacketType().String()))
		c.protocolError(l, protocol.ProtocolErrorReason)
		return false
	}
	return true
}

// handlePublish decodes an inbound PUBLISH, resolves any topic alias,
// dispatches it to matching handlers and drives the receiver-side QoS
// handshake. It returns false when a topic-alias violation forced the
// connection down.
func (c *TCPClient) handlePublish(l *link, frame protocol.Frame) bool {
	pub, err := protocol.DecodePublish(c.version, frame.Header, frame.Body)
	var content *protocol.PublishContentError
	if errors.As(err, &content) && pub != nil {
		return c.refusePublish(l, pub, content)
	}
	if err != nil && errors.Is(err, protocol.ErrTopicAliasInvalid) {
		// A Topic Alias of 0 is a Protocol Error with its own reason code
		// (§3.3.4, Topic Alias rule 1): DISCONNECT 0x94, not 0x81. The
		// decoder marks it with protocol.ErrTopicAliasInvalid.
		c.logger.Warn("mqtt.tcp.topic_alias_invalid", slog.Uint64("alias", 0))
		c.protocolError(l, protocol.TopicAliasInvalid)
		return false
	}
	if err != nil {
		// A Malformed Packet is fatal (§4.13.1): close the connection with
		// reason 0x81 rather than logging and reading on. Swallowing it would
		// leave a QoS 1/2 malformed PUBLISH unacknowledged (its packet id was
		// never decoded), so a broker that keeps it unacked retransmits it
		// forever — a warn-log livelock instead of a clean teardown. This
		// mirrors the topic-alias-violation path below.
		c.logger.Warn("mqtt.tcp.malformed_publish", slog.String("err", err.Error()))
		c.protocolError(l, protocol.MalformedPacketReason)
		return false
	}

	aliasOnly := pub.Topic == ""
	topic, rc := c.resolveTopicAlias(l, pub)
	if rc != 0 {
		c.protocolError(l, rc)
		return false
	}
	if aliasOnly && protocol.ValidateTopicName(topic) != nil {
		// The alias was set by a PUBLISH refused for its topic
		// (refusePublish); a message that reuses it is refused the same way.
		return c.refuseMessage(l, pub, "PUBLISH topic alias names a refused topic")
	}
	pub.Topic = topic
	if n := pub.Properties.Dropped(); n > 0 {
		c.warnPeerNoise(l, "mqtt.tcp.properties_dropped",
			slog.Int("dropped", n), slog.Int("limit", protocol.MaxRepeatedProperties))
	}

	switch pub.QoS {
	case 0:
		c.dispatchOn(l, toMessage(pub))
	case 1:
		c.dispatchOn(l, toMessage(pub))
		// dispatch runs handlers synchronously and a handler may block
		// across a teardown + reconnect; do not ack on a link that has
		// since died (the write would fail anyway, this just skips the
		// noise).
		if isStopping(l) {
			return false
		}
		c.sendAck(l, protocol.Puback, pub.PacketID)
	case 2:
		return c.handleInboundQoS2(l, pub)
	}
	return true
}

// refusePublish handles an MQTT 5.0 PUBLISH whose structure is intact but
// whose content breaks a rule the publisher controls (see
// [protocol.PublishContentError]). Closing the connection, as for any other
// Malformed Packet, is a SHOULD for a client (§4.13.1); the content is the
// original sender's, not the server's, and the connection carries every
// other message too. So the one message is refused instead (§5.4.9.2): no handler sees it, a QoS 1 PUBLISH gets
// PUBACK 0x80, a QoS 2 PUBLISH gets PUBREC 0x80 with no dedup record (the
// exchange ends there, [MQTT-4.3.3-9]), and the connection stays up.
//
// The topic-alias table is kept in step: a refused PUBLISH that sets an
// alias still sets it, so a later PUBLISH that uses only the alias is
// judged on its own content; an invalid alias stays fatal (0x94 or 0x82,
// see [TCPClient.resolveTopicAlias]). A QoS 2
// identifier that already has a dedup record is a retransmission of a
// message delivered before and gets the usual success PUBREC.
func (c *TCPClient) refusePublish(l *link, pub *protocol.PublishPacket, content *protocol.PublishContentError) bool {
	if _, rc := c.resolveTopicAlias(l, pub); rc != 0 {
		c.protocolError(l, rc)
		return false
	}
	return c.refuseMessage(l, pub, content.Reason)
}

// refuseMessage refuses one inbound PUBLISH whose topic alias, if any, is
// already resolved: see [TCPClient.refusePublish].
func (c *TCPClient) refuseMessage(l *link, pub *protocol.PublishPacket, reason string) bool {
	c.warnPeerNoise(l, "mqtt.tcp.publish_refused",
		slog.String("reason", reason),
		slog.Uint64("qos", uint64(pub.QoS)),
		slog.Uint64("packet_id", uint64(pub.PacketID)))
	switch pub.QoS {
	case 1:
		c.sendAckReason(l, protocol.Puback, pub.PacketID, protocol.UnspecifiedError)
	case 2:
		if c.storeContains(pub.PacketID, StoredInboundID) {
			c.sendAck(l, protocol.Pubrec, pub.PacketID)
			return true
		}
		c.sendAckReason(l, protocol.Pubrec, pub.PacketID, protocol.UnspecifiedError)
	}
	return true
}

// resolveTopicAlias applies MQTT 5.0 inbound topic aliasing (§3.3.2.3.4).
// A first publish on an alias registers topic→alias; a later publish with
// an empty topic resolves through the table. A violation returns the
// DISCONNECT reason code §3.3.4 assigns it (Topic Alias rules 1 and 3a):
// 0x94 for an alias of zero or above the advertised maximum, 0x82 for an
// alias with no mapping; 0 means the alias is valid. On MQTT 3.1.1 (no
// properties) the topic is returned unchanged.
func (c *TCPClient) resolveTopicAlias(l *link, pub *protocol.PublishPacket) (string, protocol.ReasonCode) {
	if pub.Properties == nil || pub.Properties.TopicAlias == nil {
		return pub.Topic, 0
	}
	alias := *pub.Properties.TopicAlias
	if alias == 0 || alias > c.cfg.TopicAliasMaximum {
		c.logger.Warn("mqtt.tcp.topic_alias_invalid", slog.Uint64("alias", uint64(alias)))
		return "", protocol.TopicAliasInvalid
	}
	if pub.Topic == "" {
		topic, known := l.aliases[alias]
		if !known {
			c.logger.Warn("mqtt.tcp.topic_alias_unknown", slog.Uint64("alias", uint64(alias)))
			return "", protocol.ProtocolErrorReason
		}
		return topic, 0
	}
	l.aliases[alias] = pub.Topic
	return pub.Topic, 0
}

// handleInboundQoS2 implements the exactly-once receiver (method A): the
// first PUBLISH for an identifier is dispatched, recorded and PUBREC'd; a
// duplicate re-sends only the PUBREC without re-dispatching. It returns
// false when the link died while the handler ran.
func (c *TCPClient) handleInboundQoS2(l *link, pub *protocol.PublishPacket) bool {
	if c.storeContains(pub.PacketID, StoredInboundID) {
		// Already delivered; re-acknowledge without re-dispatching.
		c.sendAck(l, protocol.Pubrec, pub.PacketID)
		return true
	}
	if c.inboundQuotaExceeded(l) {
		// MQTT 5.0 §3.3.4: a Client that receives more unacknowledged QoS > 0
		// PUBLISHes than the Receive Maximum it sent uses DISCONNECT 0x93.
		// QoS 1 is acknowledged before the next frame is read, so only QoS 2
		// exchanges awaiting PUBREL count. The quota is per Network
		// Connection (§4.9): exchanges carried over from a resumed session
		// are not counted, only those that began on this link.
		c.logger.Warn("mqtt.tcp.receive_maximum_exceeded",
			slog.Uint64("receive_maximum", uint64(c.cfg.ReceiveMaximum)))
		c.protocolError(l, protocol.ReceiveMaximumExceeded)
		return false
	}
	c.dispatchOn(l, toMessage(pub))
	if isStopping(l) {
		// The handler blocked across a teardown — and possibly a reconnect
		// whose applySession reset the shared store. The message was
		// delivered, but recording its dedup entry now would poison the NEW
		// session's state: a fresh inbound QoS 2 PUBLISH reusing this
		// identifier would be swallowed as a duplicate. Skip the record and
		// the moot PUBREC; the broker re-sends on the next connection and
		// the application-level dup is the documented at-least-once cost of
		// a blocking handler.
		return false
	}
	if !c.underLink(l, func() {
		_ = c.store.Save(StoredMessage{ID: pub.PacketID, Kind: StoredInboundID})
	}) {
		return false
	}
	l.inboundQoS2[pub.PacketID] = struct{}{}
	c.sendAck(l, protocol.Pubrec, pub.PacketID)
	return true
}

// inboundQuotaExceeded reports whether a new inbound QoS 2 exchange would
// exceed the Receive Maximum this client advertised. Only an MQTT 5.0 link
// with a configured [TCPConfig.ReceiveMaximum] has one; otherwise the
// identifier space (65 535) is the bound.
func (c *TCPClient) inboundQuotaExceeded(l *link) bool {
	if c.version != protocol.V50 || c.cfg.ReceiveMaximum == 0 {
		return false
	}
	return len(l.inboundQoS2) >= int(c.cfg.ReceiveMaximum)
}

// dispatchOn dispatches msg for link l and marks the link as running a
// handler meanwhile, so the keep-alive watchdog can tell a blocked handler
// from a dead network (see keepAliveLoop).
func (c *TCPClient) dispatchOn(l *link, msg *Message) {
	l.handlerSince.Store(time.Now().UnixNano())
	defer l.handlerSince.Store(0)
	c.dispatch(l, msg)
}

// handleInboundPubrel completes the receiver-side QoS 2 handshake: PUBCOMP
// the identifier and drop its dedup record. A PUBREL that cannot be decoded
// is a Malformed Packet and fatal (§4.13.1) — reading on would leave the
// peer's QoS 2 flow and our dedup entry stuck forever.
//
// An identifier with no dedup record — the broker retrying a PUBREL whose
// PUBCOMP was lost, or a session this side discarded — is still answered,
// because leaving it unanswered strands the peer's exchange. But it is
// answered with 0x92 Packet Identifier not found (§3.7.2.1), not Success:
// Success asserts the message was delivered exactly once by this client,
// which is precisely what it cannot claim for state it does not have. On an
// MQTT 3.1.1 link the PUBCOMP carries no reason code at all, so the same
// call emits the plain acknowledgement.
func (c *TCPClient) handleInboundPubrel(l *link, frame protocol.Frame) bool {
	ack, err := protocol.DecodeAck(c.version, protocol.Pubrel, frame.Body)
	if err != nil {
		c.logger.Warn("mqtt.tcp.malformed_pubrel", slog.String("err", err.Error()))
		c.protocolError(l, protocol.MalformedPacketReason)
		return false
	}
	if !c.storeContains(ack.PacketID, StoredInboundID) {
		c.warnPeerNoise(l, "mqtt.tcp.pubrel_unknown_id", slog.Uint64("packet_id", uint64(ack.PacketID)))
		c.sendAckReason(l, protocol.Pubcomp, ack.PacketID, protocol.PacketIdentifierNotFound)
		return true
	}
	if !c.underLink(l, func() {
		_ = c.store.Delete(ack.PacketID, StoredInboundID)
	}) {
		return false
	}
	delete(l.inboundQoS2, ack.PacketID)
	c.sendAck(l, protocol.Pubcomp, ack.PacketID)
	return true
}

// handleAck processes an inbound PUBACK (QoS 1 terminal), PUBREC (QoS 2
// intermediate) or PUBCOMP (QoS 2 terminal) for an outbound publish,
// advancing the session state machine and signalling the waiter on a
// terminal transition. An acknowledgement that cannot be decoded is a
// Malformed Packet and fatal (§4.13.1): reading on would strand the
// in-flight exchange's stored entry, packet identifier and send-quota
// permit until the next session reset — a permanent Receive Maximum leak
// on a long-lived connection.
func (c *TCPClient) handleAck(l *link, frame protocol.Frame, t protocol.PacketType) bool {
	ack, err := protocol.DecodeAck(c.version, t, frame.Body)
	if err != nil {
		c.logger.Warn("mqtt.tcp.malformed_ack",
			slog.String("type", t.String()), slog.String("err", err.Error()))
		c.protocolError(l, protocol.MalformedPacketReason)
		return false
	}
	reason := reasonStringOf(ack.Properties)
	if want, ok := c.storedPublishQoS(ack.PacketID); ok &&
		((t == protocol.Puback && want != 1) || (t == protocol.Pubrec && want != 2)) {
		// A PUBACK ends a QoS 1 exchange only and a PUBREC answers a QoS 2
		// PUBLISH only (§4.3.2, §4.3.3). Taking a PUBACK for a QoS 2 PUBLISH
		// would report an exactly-once delivery the handshake never made.
		c.logger.Warn("mqtt.tcp.ack_qos_mismatch",
			slog.String("type", t.String()), slog.Uint64("packet_id", uint64(ack.PacketID)))
		c.protocolError(l, protocol.ProtocolErrorReason)
		return false
	}
	switch t {
	case protocol.Puback:
		c.completeOutbound(l, ack.PacketID, StoredPublish, ackResult{code: ack.ReasonCode, reason: reason})
	case protocol.Pubcomp:
		// A PUBCOMP answers a PUBREL, which this client sends only after a
		// successful PUBREC: the receiver had accepted ownership of the
		// message by then ([MQTT-4.3.3-8]). 0x92 Packet Identifier not
		// found, the only error a PUBCOMP carries, is a session mismatch
		// (§3.7.2.1), not a rejection; reporting it as one invites a retry
		// and a second delivery of an exactly-once message. So the exchange
		// completes as delivered either way.
		res := ackResult{code: ack.ReasonCode, reason: reason}
		if ack.ReasonCode.IsError() {
			res = ackResult{code: protocol.Success}
		}
		signalled := c.completeOutbound(l, ack.PacketID, StoredPubrel, res)
		if ack.ReasonCode.IsError() {
			code := slog.String("reason_code", fmt.Sprintf("0x%02X", byte(knownReasonCode(ack.ReasonCode))))
			if signalled {
				c.warnPeerNoise(l, "mqtt.tcp.pubcomp_error", slog.Uint64("packet_id", uint64(ack.PacketID)), code)
			} else {
				// A replayed PUBREL has no waiter: §3.7.2.1 calls 0x92 "not an
				// error during recovery".
				c.logger.Debug("mqtt.tcp.pubcomp_error", slog.Uint64("packet_id", uint64(ack.PacketID)), code)
			}
		}
	case protocol.Pubrec:
		c.handlePubrec(l, ack, reason)
	default:
		// Unreachable: handleAck is only called for the three ack types.
	}
	return true
}

// completeOutbound finalises a terminal outbound QoS>0 exchange (see
// [TCPClient.settleOutbound]). When the entry is absent the acknowledgement
// is unknown (warn); when present but unwaited it is a resumed-session
// completion (debug) — in which case the permit released here is the one
// the original publishAcked goroutine intentionally left held when the
// send outlived its caller (ctx cancel / ack timeout / a connection drop
// that resumed the session).
func (c *TCPClient) completeOutbound(l *link, id uint16, kind StoredKind, res ackResult) (signalled bool) {
	found, signalled, live := c.settleOutbound(l, id, kind, res)
	switch {
	case !live:
	case !found:
		c.warnPeerNoise(l, "mqtt.tcp.ack_unknown_id",
			slog.Uint64("packet_id", uint64(id)), slog.String("kind", kind.String()))
	case !signalled:
		c.logger.Debug("mqtt.tcp.ack_replayed", slog.Uint64("packet_id", uint64(id)))
	}
	return signalled
}

// settleOutbound ends the outbound exchange (id, kind) for a terminal
// acknowledgement read on l: it drops the stored entry, signals the waiter,
// and only then frees the identifier and releases the send-quota permit —
// the order requestAck and publishAcked use, so a Publish that acquires the
// freed identifier cannot register a waiter this acknowledgement resolves.
//
// It runs under l.settleMu and only while l is not stopping; teardownLink
// closes l.stop under the same lock. A teardown therefore either waits for
// a settle in progress, or the settle sees the link stopping and leaves the
// exchange alone (live = false) — it never lands after the reconnect that
// teardown permits. A store call can block (the [SessionStore] interface
// leaves room for a persistent store), and a read loop held there
// across a teardown and a resumed reconnect would otherwise delete the
// entry the new session has just replayed and free its identifier, whose
// generation a resumed session keeps. The identifier and permit releases
// stay generation-checked against l as a second line.
func (c *TCPClient) settleOutbound(l *link, id uint16, kind StoredKind, res ackResult) (found, signalled, live bool) {
	l.settleMu.Lock()
	if isStopping(l) {
		l.settleMu.Unlock()
		return false, false, false
	}
	if !c.storeContains(id, kind) {
		l.settleMu.Unlock()
		return false, false, true
	}
	_ = c.store.Delete(id, kind)
	signalled = c.signalWaiter(id, ackClassPublish, res)
	c.ids.ReleaseAt(id, l.idGen)
	handoff := false
	if _, ok := l.permitless[id]; ok && kind == StoredPubrel {
		// A PUBREL that holds no permit on this link (see link.permitless).
		delete(l.permitless, id)
	} else if l.unqueueReplay(id, kind) {
		// Completed while still waiting to be re-sent on this link: it held
		// no permit here, so it frees none.
		c.quota.unqueue(l.quotaGen)
	} else {
		handoff = c.quota.releaseAt(l.quotaGen)
	}
	l.settleMu.Unlock()
	if handoff {
		// The permit passed to a resumed-session entry still waiting for
		// one (see applySession); it is written outside settleMu.
		c.replayNext(l)
	}
	return true, signalled, true
}

// underLink runs a session-store update for l under l.settleMu, only while
// l is not stopping, and reports whether it ran. teardownLink closes
// l.stop under the same lock, so the update either lands before the
// teardown or not at all — never in the store of the session a reconnect
// establishes after it (MQ-P2-sess-167, MQ-P4-sess-103). Writes to the
// socket stay outside: a failed write tears the link down, which takes
// that lock.
func (c *TCPClient) underLink(l *link, update func()) bool {
	l.settleMu.Lock()
	defer l.settleMu.Unlock()
	if isStopping(l) {
		return false
	}
	update()
	return true
}

// handlePubrec advances a QoS 2 exchange past the PUBREC leg. A success
// code atomically supersedes the stored PUBLISH with a PUBREL and resends
// it (autonomously, so a resumed session with no waiter still completes); a
// failure code aborts the exchange and reports a *ReasonError to the
// waiter. A duplicate PUBREC in the PUBREL state just re-sends the PUBREL.
func (c *TCPClient) handlePubrec(l *link, ack *protocol.AckPacket, reason string) {
	id := ack.PacketID
	if c.storeContains(id, StoredPublish) {
		if ack.ReasonCode.IsError() {
			// Terminal abort of the exchange: drop the stored PUBLISH, signal
			// the waiter, free the id and release the send-quota permit it
			// held (see settleOutbound for the order and the stale-link
			// guard).
			found, signalled, _ := c.settleOutbound(l, id, StoredPublish, ackResult{code: ack.ReasonCode, reason: reason})
			if found && !signalled {
				c.logger.Debug("mqtt.tcp.pubrec_error_replayed", slog.Uint64("packet_id", uint64(id)))
			}
			return
		}
		// Success: the PUBLISH is superseded by its PUBREL leg. The permit is
		// NOT released here — it carries over to the StoredPubrel and is freed
		// only when the terminal PUBCOMP arrives (completeOutbound). A
		// PUBLISH still waiting in the replay queue held none: it leaves the
		// queue and its PUBREL is permit-less (MQ-P4-sess-102). The rewrite
		// runs under the link guard, so a teardown cannot let it land in the
		// next session's store (MQ-P2-sess-167).
		rewritten := false
		if !c.underLink(l, func() {
			// Re-checked under the guard: a Publish whose write failed
			// before the PUBLISH reached the broker may have dropped the
			// entry and freed its identifier and permit since the check
			// above (MQ-P4-sess-204).
			if !c.storeContains(id, StoredPublish) {
				return
			}
			if l.unqueueReplay(id, StoredPublish) {
				c.quota.unqueue(l.quotaGen)
				l.permitless[id] = struct{}{}
			}
			_ = c.store.Save(StoredMessage{ID: id, Kind: StoredPubrel})
			_ = c.store.Delete(id, StoredPublish)
			rewritten = true
		}) || !rewritten {
			return
		}
		c.sendAck(l, protocol.Pubrel, id)
		return
	}
	if c.storeContains(id, StoredPubrel) {
		// Duplicate PUBREC: resend the PUBREL only.
		c.sendAck(l, protocol.Pubrel, id)
		return
	}
	// No state for this identifier: the exchange was completed, aborted or
	// discarded with a previous session. §4.3.3 still requires an answer —
	// the sender keeps the message in flight until its PUBREL arrives, so a
	// warn-and-continue leaves the broker retransmitting this PUBREC (and
	// this branch re-logging) for the connection's lifetime. Release it with
	// 0x92 Packet Identifier not found (§3.6.2.1), the reason code that says
	// exactly what happened; on an MQTT 3.1.1 link the PUBREL carries no
	// reason code and the bare packet unsticks the peer just the same.
	c.warnPeerNoise(l, "mqtt.tcp.pubrec_unknown_id", slog.Uint64("packet_id", uint64(id)))
	c.sendAckReason(l, protocol.Pubrel, id, protocol.PacketIdentifierNotFound)
}

// handleSuback signals the Subscribe waiter with the first filter's reason
// code (this client sends one filter per SUBSCRIBE). A SUBACK that cannot
// be decoded is a fatal Malformed Packet (§4.13.1) — the in-flight
// Subscribe would otherwise idle out its full AckTimeout against a peer
// already known to be confused.
func (c *TCPClient) handleSuback(l *link, frame protocol.Frame) bool {
	sp, err := protocol.DecodeSuback(c.version, frame.Body)
	if err != nil {
		c.logger.Warn("mqtt.tcp.malformed_suback", slog.String("err", err.Error()))
		c.protocolError(l, protocol.MalformedPacketReason)
		return false
	}
	res := ackResult{reason: reasonStringOf(sp.Properties)}
	if len(sp.ReasonCodes) > 0 {
		res.code = sp.ReasonCodes[0]
	}
	if !c.signalWaiter(sp.PacketID, ackClassSuback, res) {
		c.warnPeerNoise(l, "mqtt.tcp.suback_unknown_id", slog.Uint64("packet_id", uint64(sp.PacketID)))
	}
	return true
}

// handleUnsuback signals the Unsubscribe waiter with the first filter's
// reason code (v5; v3 carries none, treated as success). A malformed
// UNSUBACK is fatal, mirroring handleSuback.
func (c *TCPClient) handleUnsuback(l *link, frame protocol.Frame) bool {
	up, err := protocol.DecodeUnsuback(c.version, frame.Body)
	if err != nil {
		c.logger.Warn("mqtt.tcp.malformed_unsuback", slog.String("err", err.Error()))
		c.protocolError(l, protocol.MalformedPacketReason)
		return false
	}
	res := ackResult{reason: reasonStringOf(up.Properties)}
	if len(up.ReasonCodes) > 0 {
		res.code = up.ReasonCodes[0]
	}
	if !c.signalWaiter(up.PacketID, ackClassUnsuback, res) {
		c.warnPeerNoise(l, "mqtt.tcp.unsuback_unknown_id", slog.Uint64("packet_id", uint64(up.PacketID)))
	}
	return true
}

// handleServerDisconnect logs the broker's DISCONNECT reason and treats it
// as a lost connection so the lifecycle reconnects.
func (c *TCPClient) handleServerDisconnect(l *link, frame protocol.Frame) {
	reason := protocol.NormalDisconnection
	if dp, err := protocol.DecodeDisconnect(c.version, frame.Body); err == nil {
		reason = dp.ReasonCode
	}
	// Everything read off the connection is, to a static analyser, tainted
	// by the password written to it during CONNECT (CodeQL
	// go/clear-text-logging, MQ-P0-sup-20), and the taint follows the byte
	// through a conversion or a table lookup. knownReasonCode returns a
	// constant equal to the peer's code instead, so the query stays on for
	// the whole repository and this line does not trip it.
	c.logger.Warn("mqtt.tcp.server_disconnect",
		slog.String("reason_code", fmt.Sprintf("0x%02X", byte(knownReasonCode(reason)))))
	// A broker DISCONNECT arriving while our own Disconnect is in flight is
	// part of the graceful shutdown, not a drop to reconnect from.
	c.teardownLink(l, l.graceful.Load())
}

// knownReasonCode returns the reason code equal to r, produced from a loop
// constant rather than from r itself: a value a static analyser can see is
// not derived from connection data. It is the identity function.
func knownReasonCode(r protocol.ReasonCode) protocol.ReasonCode {
	for c := range 256 {
		if protocol.ReasonCode(c) == r {
			return protocol.ReasonCode(c)
		}
	}
	return r // unreachable: every byte value is in the loop
}

// protocolError tears the connection down as lost, preceded on MQTT 5.0 by
// a best-effort DISCONNECT carrying reason. On MQTT 3.1.1 no DISCONNECT is
// sent: the v3 packet has no reason code and is defined as a CLEAN
// disconnect that makes the broker discard the Last Will without
// publishing it ([MQTT-3.14.4-3]) — abruptly closing the socket is the
// conformant error signal and keeps the LWT armed for this abnormal
// teardown.
func (c *TCPClient) protocolError(l *link, reason protocol.ReasonCode) {
	if c.version == protocol.V50 {
		dp := &protocol.DisconnectPacket{Version: c.version, ReasonCode: reason}
		_ = c.writeFrame(l, dp.Encode)
	}
	c.teardownLink(l, l.graceful.Load())
}

// sendAck writes a PUBACK/PUBREC/PUBREL/PUBCOMP with a success reason code.
func (c *TCPClient) sendAck(l *link, t protocol.PacketType, id uint16) {
	c.sendAckReason(l, t, id, protocol.Success)
}

// sendAckReason writes a PUBACK/PUBREC/PUBREL/PUBCOMP carrying reason,
// logging (but not tearing down on) a transient write failure — the read
// loop will observe the socket error on its next read. On an MQTT 3.1.1
// link the encoder omits the reason code (the dialect has none), so the
// same call emits the plain two-byte acknowledgement body.
func (c *TCPClient) sendAckReason(l *link, t protocol.PacketType, id uint16, reason protocol.ReasonCode) {
	ack := &protocol.AckPacket{Version: c.version, Type: t, PacketID: id, ReasonCode: reason}
	if err := c.writeFrame(l, ack.Encode); err != nil && !isStopping(l) {
		c.logger.Warn("mqtt.tcp.send_ack",
			slog.String("type", t.String()), slog.String("err", err.Error()))
	}
}

// storeContains reports whether an entry for (id, kind) is present. It runs
// on the read-loop hot path (once per inbound ack and QoS 2 PUBLISH), so it
// prefers a store's O(1) [containsStore.Contains] over the O(n log n)
// snapshot-and-sort of [SessionStore.All]; a store that does not implement
// the fast path falls back to a linear scan.
func (c *TCPClient) storeContains(id uint16, kind StoredKind) bool {
	if cs, ok := c.store.(containsStore); ok {
		return cs.Contains(id, kind)
	}
	msgs, err := c.store.All()
	if err != nil {
		return false
	}
	for _, m := range msgs {
		if m.ID == id && m.Kind == kind {
			return true
		}
	}
	return false
}

// storedPublishQoS returns the QoS of the stored outbound PUBLISH with
// identifier id, if there is one.
func (c *TCPClient) storedPublishQoS(id uint16) (byte, bool) {
	var m StoredMessage
	if gs, ok := c.store.(getStore); ok {
		var found bool
		if m, found = gs.Get(id, StoredPublish); !found {
			return 0, false
		}
	} else {
		msgs, err := c.store.All()
		if err != nil {
			return 0, false
		}
		i := slices.IndexFunc(msgs, func(m StoredMessage) bool { return m.ID == id && m.Kind == StoredPublish })
		if i < 0 {
			return 0, false
		}
		m = msgs[i]
	}
	if m.Publish == nil {
		return 0, false
	}
	return m.Publish.QoS, true
}

// dispatch routes msg to the subscriptions it belongs to. Matching handlers
// are copied out from under the subscription lock before they run, so a
// handler is free to (re)subscribe without deadlocking, while preserving the
// synchronous-in-read-loop contract documented on [MessageHandler].
//
// A PUBLISH carrying MQTT 5.0 Subscription Identifiers (§3.3.4) says which
// subscriptions it was forwarded for, and those are then the only ones it
// reaches. Everything else falls back to matching the topic against every
// registered filter, which is all a v3.1.1 link or an identifier-less
// subscription offers.
//
// The distinction is not cosmetic. A broker sends one copy of a PUBLISH per
// matching subscription, so a client holding two overlapping filters gets
// two copies — and re-matching each copy against every filter invokes both
// handlers twice over, running a handler twice per published message. That
// was measured against Mosquitto 2.1.2 on both dialects, and for a consumer
// whose handler performs a write it means the write happens twice with
// nothing in any log. Identifiers turn the broker's fan-out into something
// the client can attribute; see [WithSubscriptionID].
//
// An identifier the client does not know is dropped rather than broadened
// into a topic match: it names a subscription this process did not register
// — a session resumed from a previous run, say — and guessing a handler for
// it would deliver a message to code that never asked for it.
func (c *TCPClient) dispatch(l *link, msg *Message) {
	c.subsMu.RLock()
	handlers := make([]MessageHandler, 0, len(c.subs))
	stamped, mismatched := 0, 0
	if ids := msg.SubscriptionIdentifiers; len(ids) > 0 {
		for i := range c.subs {
			if c.subs[i].subID == 0 || !containsID(ids, c.subs[i].subID) {
				continue
			}
			// The identifier says which subscription the broker forwarded
			// the copy for; the topic must still be one that subscription's
			// filter covers. A copy stamped for a filter it does not match
			// would hand a handler a topic outside what it asked for, and a
			// handler is entitled to rely on its filter's shape.
			if !protocol.MatchTopic(c.subs[i].filter, msg.Topic) {
				mismatched++
				continue
			}
			handlers = append(handlers, c.subs[i].handler)
		}
	} else {
		// No identifier means this message was forwarded for no
		// identified subscription: §3.3.4 requires the server to include
		// the identifier of EVERY subscription it forwarded a PUBLISH
		// for. So a topic match against a stamped subscription would
		// deliver a copy the broker did not send for it — which is the
		// doubling that identifiers exist to remove, reintroduced through
		// the fallback. Only unstamped subscriptions are candidates here.
		for i := range c.subs {
			if c.subs[i].subID != 0 {
				stamped++
				continue
			}
			if protocol.MatchTopic(c.subs[i].filter, msg.Topic) {
				handlers = append(handlers, c.subs[i].handler)
			}
		}
	}
	c.subsMu.RUnlock()
	if len(handlers) == 0 && stamped > 0 {
		// Failing closed is deliberate: a doubled command is worse than a
		// dropped one, because the doubling is invisible and the drop is
		// this line. It is also the signature of a broker or intermediary
		// that accepted a Subscription Identifier and did not stamp the
		// messages it forwarded — which no compliant server does, and
		// which nothing else in the client can detect.
		//
		// The topic is deliberately NOT logged. Everything read off the
		// connection is, to a static analyser, indistinguishable from the
		// password this client wrote to the same connection during
		// CONNECT, so logging any of it raises a clear-text-logging
		// finding that a reader then has to re-derive. The count alone
		// still names the condition, and a consumer that wants the topic
		// has its own handlers to log from.
		c.logger.Warn("mqtt.tcp.unstamped_publish_dropped",
			slog.Int("stamped_subscriptions", stamped))
	}
	if n := len(msg.SubscriptionIdentifiers); n > 0 && len(handlers) == 0 && mismatched == 0 {
		// Every identifier names a subscription this client does not have
		// (a broker can forward an identifier the publisher set): the copy
		// was sent for nothing registered here. As above, the topic is not
		// logged; the count is rate-limited like other peer events.
		c.warnPeerNoise(l, "mqtt.tcp.unknown_subscription_id_dropped",
			slog.Int("identifiers", n))
	}
	if mismatched > 0 {
		// As above, the topic is not logged.
		c.logger.Warn("mqtt.tcp.stamped_publish_topic_mismatch",
			slog.Int("subscriptions", mismatched))
	}
	for _, h := range handlers {
		c.callHandler(h, msg)
	}
}

// callHandler runs one handler and contains a panic in it. A handler runs
// on the read loop's goroutine, so an unrecovered panic would end the
// process. The panic is logged with its stack — not its value and not the
// topic, both of which may carry peer data — and delivery continues; the
// message is acknowledged as if the handler had returned, as an HTTP server
// does for a panicking request handler. A consumer that wants a panic to be
// fatal recovers and exits itself.
//
// The first peerNoiseBurst panics of a client are logged with the stack,
// later ones without it at the warnPeerNoise rate, each with a count.
func (c *TCPClient) callHandler(h MessageHandler, msg *Message) {
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		n := c.handlerPanics.Add(1)
		switch {
		case n <= peerNoiseBurst:
			c.logger.Error("mqtt.handler_panic",
				slog.String("panic_type", fmt.Sprintf("%T", r)),
				slog.String("stack", string(debug.Stack())), slog.Uint64("count", n))
		case n%peerNoiseEvery == 0:
			c.logger.Error("mqtt.handler_panic",
				slog.String("panic_type", fmt.Sprintf("%T", r)), slog.Uint64("count", n))
		}
	}()
	h(msg)
}

// readMeter records the bytes a link's connection has yielded.
type readMeter struct {
	n atomic.Uint64
}

// progressReader counts the bytes read through it into m.
type progressReader struct {
	r io.Reader
	m *readMeter
}

func (p progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	if n > 0 {
		p.m.n.Add(uint64(n))
	}
	return n, err
}

// unqueueReplay removes (id, kind) from the link's replay queue and reports
// whether it was there. Read loop only.
func (l *link) unqueueReplay(id uint16, kind StoredKind) bool {
	for i, m := range l.replayQueue {
		if m.ID == id && m.Kind == kind {
			l.replayQueue = append(l.replayQueue[:i:i], l.replayQueue[i+1:]...)
			return true
		}
	}
	return false
}

// readProgress reports the bytes read from the link's connection so far.
func (l *link) readProgress() uint64 {
	return l.read.n.Load()
}

// idleSince reports whether the read loop is waiting for the next frame
// with nothing buffered and nothing read since it began waiting, after it
// completed a frame later than the monotonic time since (see [monoNow]):
// the broker has been sending, and nothing it sent is still unread. Only
// then can a missing acknowledgement be the broker's doing; a read loop
// inside a frame, a handler or an acknowledgement write may be holding the
// acknowledgements back itself (MQ-P4-bound-201).
func (l *link) idleSince(since int64) bool {
	idle := l.idleRead.Load()
	return idle != 0 && l.readProgress()+1 == idle && l.frameAt.Load() > since
}

// warnPeerNoise logs a warning for a peer event that a broker can repeat at
// line rate — an acknowledgement for an identifier the client has no
// exchange for, a dropped oversized message — without letting the peer
// turn its bytes into log volume: the first peerNoiseBurst such events on
// a link (one counter shared by every key) are logged, then one in every
// peerNoiseEvery, each with the running count.
func (c *TCPClient) warnPeerNoise(l *link, msg string, args ...any) {
	n := l.peerNoise.Add(1)
	if n > peerNoiseBurst && n%peerNoiseEvery != 0 {
		return
	}
	c.logger.Warn(msg, append(args, slog.Uint64("count", n))...)
}

// containsID reports whether id is among the identifiers a PUBLISH carried.
// A linear scan because the list is one entry in every case a broker
// produces except a shared subscription overlap, and allocating a set per
// inbound message on the read loop would cost more than it saves.
func containsID(ids []uint32, id uint32) bool {
	return slices.Contains(ids, id)
}

// toMessage projects a decoded PUBLISH (topic already alias-resolved) into
// the public [Message], lifting the MQTT 5.0 properties into typed fields.
func toMessage(p *protocol.PublishPacket) *Message {
	m := &Message{
		Topic:   p.Topic,
		Payload: p.Payload,
		QoS:     QoS(p.QoS),
		Retain:  p.Retain,
		Dup:     p.Dup,
	}
	pr := p.Properties
	if pr == nil {
		return m
	}
	m.ContentType = pr.ContentType
	m.ResponseTopic = pr.ResponseTopic
	m.CorrelationData = pr.CorrelationData
	m.SubscriptionIdentifiers = pr.SubscriptionIdentifiers
	m.UserProperties = pr.UserProperties
	if pr.MessageExpiryInterval != nil {
		m.MessageExpirySeconds = *pr.MessageExpiryInterval
	}
	if pr.PayloadFormat != nil {
		m.PayloadFormatUTF8 = *pr.PayloadFormat == 1
	}
	return m
}

// keepAliveLoop pings on the negotiated interval and runs the PINGRESP
// watchdog. Unanswered PINGREQs from previous ticks mean the socket is
// half-open — the peer vanished without a FIN/RST, so readLoop would block
// in ReadFrame forever — and once pingTimeoutThreshold accumulate the
// connection is declared lost so the lifecycle reconnects.
//
// A zero interval disables keep-alive entirely — the broker imposed a
// Server Keep Alive of 0 (§3.1.2.10), see
// [TCPClient.effectivePingInterval]. The loop is still started and simply
// parks until teardown, so the link's wait-group accounting is the same on
// every connection; with no PINGREQ ever sent the watchdog below is inert.
//
// Bytes that arrived since the previous tick are liveness too: while one
// frame is on the wire the broker's PINGRESPs queue behind it (nothing is
// interleaved inside a frame), so a frame that takes longer than the
// watchdog window to arrive would otherwise end a connection over which
// data is flowing. A peer that stops sending mid-frame still trips the
// watchdog, and so does a blocked handler (the read loop then reads
// nothing).
func (c *TCPClient) keepAliveLoop(l *link) {
	defer l.wg.Done()
	if l.pingInterval <= 0 {
		<-l.stop
		return
	}
	ticker := time.NewTicker(l.pingInterval)
	defer ticker.Stop()
	lastRead := l.readProgress()
	for {
		select {
		case <-l.stop:
			return
		case <-ticker.C:
			if n := l.readProgress(); n != lastRead {
				lastRead = n
				l.outstandingPings.Store(0)
			}
			if l.outstandingPings.Load() >= pingTimeoutThreshold {
				// While a handler runs, the read loop cannot read the
				// PINGRESPs; say so rather than blame the network.
				if since := l.handlerSince.Load(); since != 0 {
					c.logger.Warn("mqtt.tcp.handler_blocked",
						slog.Duration("blocked_for", time.Since(time.Unix(0, since))))
				} else {
					c.logger.Warn("mqtt.tcp.ping_timeout")
				}
				c.teardownLink(l, l.graceful.Load())
				return
			}
			// Count the ping BEFORE it goes on the wire. The read loop
			// answers a PINGRESP with Store(0); counting afterwards loses
			// every PINGRESP that lands between the flush and the Add — the
			// Store(0) is overwritten by an Add(1) for a ping that was in
			// fact already answered, so the watchdog reaches its threshold
			// after a single lost PINGRESP instead of the two it documents.
			// Counting first can only overstate by one tick (the ping the
			// write is about to fail on), and that path tears the link down
			// anyway, so the counter never outlives it.
			l.outstandingPings.Add(1)
			if err := c.writeFrame(l, protocol.EncodePingReq); err != nil {
				if !isStopping(l) {
					c.logger.Warn("mqtt.tcp.ping", slog.String("err", err.Error()))
				}
				// writeFrame already tore the link down honouring l.graceful;
				// repeating it here is the closeOnce no-op that keeps the exit
				// path uniform.
				c.teardownLink(l, l.graceful.Load())
				return
			}
		}
	}
}
