// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// Publish implements [Publisher]. QoS 0 is fire-and-forget; QoS 1 blocks
// until PUBACK; QoS 2 blocks until PUBCOMP. A disconnected client fails
// fast with [ErrNotConnected]; a connection lost mid-flight fails with
// [ErrConnectionLost]; a broker failure reason code yields a *[ReasonError].
// Each acknowledgement wait is bounded by ctx and the configured
// AckTimeout.
//
// An error does not always mean the message was not delivered. ErrAckTimeout,
// ErrConnectionLost and the ctx's error can come after the PUBLISH was
// written: the broker may have it and deliver it, and a QoS 1/2 message
// stays stored and is resent (DUP) when a later connect of this client
// resumes the session. Retrying after one of these can deliver the message
// twice. The other errors — validation errors (protocol.ErrProtocolViolation,
// protocol.ErrStringTooLong), ErrNotConnected, ErrPacketTooLarge,
// ErrPacketIDExhausted and a *ReasonError — mean the broker did not take the
// message.
//
// payload (and any option-supplied byte slice) may be reused once Publish
// returns: a QoS>0 message the client must keep for session replay is
// stored as a private copy. See [Publisher.Publish].
func (c *TCPClient) Publish(ctx context.Context, topic string, payload []byte, qos QoS, retain bool, opts ...PublishOption) error {
	po, err := c.publishArgs(topic, qos, opts)
	if err != nil {
		return err
	}
	// A ctx that is already done puts nothing on the wire.
	if err := ctx.Err(); err != nil {
		return err
	}

	l := c.link.Load()
	if l == nil {
		return ErrNotConnected
	}

	// Honour the broker's advertised limits locally rather than transmitting
	// a PUBLISH the broker will reject with a DISCONNECT: a QoS above the
	// negotiated Maximum QoS violates [MQTT-3.2.2-11] (broker replies 0x9B),
	// and a retained PUBLISH when Retain Available = 0 violates
	// [MQTT-3.2.2-14] (broker replies 0x9A). On an MQTT 3.1.1 link (and any
	// broker that advertised neither) these default to QoS 2 / retain-on, so
	// the checks are no-ops.
	if res, ok := c.ConnectResult(); ok {
		if qos > res.MaximumQoS {
			return fmt.Errorf("%w: QoS %d exceeds the broker's Maximum QoS %d", protocol.ErrProtocolViolation, qos, res.MaximumQoS)
		}
		if retain && !res.RetainAvailable {
			return fmt.Errorf("%w: broker does not support retained messages", protocol.ErrProtocolViolation)
		}
	}

	pkt := &protocol.PublishPacket{
		Version:    c.version,
		Topic:      topic,
		Payload:    payload,
		QoS:        byte(qos),
		Retain:     retain,
		Properties: buildPublishProps(c.version, &po),
	}

	if qos == QoS0 {
		return c.writeFrameCtx(ctx, l, pkt.Encode)
	}
	return c.publishAcked(ctx, l, pkt)
}

// publishArgs validates the arguments Publish and PublishSize share and
// applies the options.
func (c *TCPClient) publishArgs(topic string, qos QoS, opts []PublishOption) (publishOptions, error) {
	var po publishOptions
	if err := protocol.ValidateTopicName(topic); err != nil {
		return po, err
	}
	if qos > QoS2 {
		return po, fmt.Errorf("%w: unsupported QoS %d", protocol.ErrProtocolViolation, qos)
	}
	for _, o := range opts {
		o(&po)
	}
	// The Response Topic is a topic name a responder publishes its reply to,
	// so [MQTT-3.3.2-14] forbids wildcard characters in it. A wildcarded
	// Response Topic is a §3.3.2.3.5 Protocol Error a conformant broker answers
	// with a DISCONNECT that tears down the whole connection (and every
	// in-flight QoS exchange with it); reject it locally like the Maximum QoS /
	// Retain Available limits in Publish. It is only carried on an MQTT 5.0
	// link.
	if c.version == protocol.V50 && po.responseTopic != "" {
		if err := protocol.ValidateTopicName(po.responseTopic); err != nil {
			return po, fmt.Errorf("invalid response topic: %w", err)
		}
	}
	return po, nil
}

// PublishSize reports the size in bytes of the PUBLISH packet [TCPClient.Publish]
// would put on the wire for these arguments on this client's protocol
// version, fixed header included (and, for QoS 1 and 2, the packet
// identifier). It returns the error Publish would return for an invalid
// topic, QoS or option; it does not check the broker's limits (Maximum
// QoS, Retain Available), which need a connection. Publish fails with an
// error matching [ErrPacketTooLarge]
// (a *[PacketTooLargeError]) exactly when the broker advertised a Maximum
// Packet Size ([ConnectResult].MaximumPacketSize, non-zero) below the
// returned size. The retain flag does not change the size. It needs no
// connection.
func (c *TCPClient) PublishSize(topic string, payload []byte, qos QoS, opts ...PublishOption) (int, error) {
	po, err := c.publishArgs(topic, qos, opts)
	if err != nil {
		return 0, err
	}
	pkt := &protocol.PublishPacket{
		Version:    c.version,
		Topic:      topic,
		Payload:    payload,
		QoS:        byte(qos),
		Properties: buildPublishProps(c.version, &po),
	}
	if qos > QoS0 {
		pkt.PacketID = 1 // any identifier: it is always two bytes
	}
	var n byteCounter
	if err := pkt.Encode(&n); err != nil {
		return 0, err
	}
	return int(n), nil
}

// byteCounter is an [io.Writer] that only counts.
type byteCounter int

func (b *byteCounter) Write(p []byte) (int, error) {
	*b += byteCounter(len(p))
	return len(p), nil
}

// ProtocolVersion returns the MQTT version this client speaks:
// [TCPConfig].ProtocolVersion with the default applied. It is fixed for the
// client's life; MQTT has no version negotiation, and a broker that does
// not speak it refuses the CONNECT.
func (c *TCPClient) ProtocolVersion() ProtocolVersion {
	return c.version
}

// publishAcked runs the QoS 1/2 flow-control path: reserve a send permit and
// a packet identifier, register the waiter, persist the PUBLISH for replay,
// put it on the wire, and block for the terminal acknowledgement.
func (c *TCPClient) publishAcked(ctx context.Context, l *link, pkt *protocol.PublishPacket) error {
	// The wait for a send permit is bounded by AckTimeout like every other
	// wait of a Publish. When no permit has come back for a whole
	// AckTimeout — judged on the quota's clock, so also for a caller whose
	// ctx ends sooner — the connection is closed so the reconnect re-seeds
	// the quota (see [quota.acquireWithin]).
	quotaGen, stall, err := c.quota.acquireWithin(ctx, c.cfg.AckTimeout)
	if err != nil {
		// A permit comes back only through the read loop. The broker is
		// judged to withhold acknowledgements only when the read loop has
		// completed a frame since the quota's last progress (the broker is
		// sending) and now waits for the next one with nothing unread;
		// otherwise acknowledgements may sit unread behind the client's own
		// busy read loop (a handler, an ack write queued behind a large
		// outbound write, a large frame still arriving), and closing would
		// blame the broker for it (decision 50).
		stalled := stall.stalled && l.idleSince(stall.since)
		if stalled {
			c.logger.Warn("mqtt.tcp.send_quota_stalled",
				slog.Duration("ack_timeout", c.cfg.AckTimeout))
			c.protocolError(l, protocol.UnspecifiedError) //nolint:contextcheck // the closing DISCONNECT is best-effort and bounded by AckTimeout, not by this caller's ctx
		}
		return err
	}
	// The permit is now owned by the in-flight message, not by this
	// goroutine. It is released at the terminal acknowledgement (in the read
	// loop's completeOutbound / handlePubrec) or explicitly on a pre-send
	// failure below. It is deliberately NOT released when the message is kept
	// for session replay (ctx cancel, ack timeout, connection lost): the
	// QoS>0 PUBLISH is still unacknowledged at the broker, so the permit must
	// stay held or a fresh publish could push the outstanding count past
	// Receive Maximum (§4.9 → broker DISCONNECT 0x93).
	//
	// Every failure-path release below is generation-checked (releaseAt/
	// ReleaseAt): if this goroutine stalls across a connection drop and the
	// reconnect's applySession has already re-accounted the session
	// (quota.reset / ids.Reset), the stale release must be a no-op — an
	// unconditional one would over-credit the send quota past Receive
	// Maximum, or free a packet identifier the new session has handed to
	// another exchange.

	id, idGen, err := c.ids.Acquire()
	if err != nil {
		c.quota.releaseAt(quotaGen)
		return err
	}
	pkt.PacketID = id

	// The waiter is registered before the entry is saved: an acknowledgement
	// for this identifier that arrives before Save finds no stored entry and
	// is dropped as unknown without touching anything, and the waiter
	// resolves through the broker's acknowledgement of the frame written
	// below. Registered after Save, an early acknowledgement would complete
	// the exchange with no one waiting and strand this Publish until
	// AckTimeout. Each of these steps takes and releases its own lock, so the
	// order adds no nesting to the documented lock order.
	ch := c.registerWaiter(id, ackClassPublish)
	if err := c.store.Save(StoredMessage{ID: id, Kind: StoredPublish, Publish: storedCopy(pkt)}); err != nil {
		// Remove the waiter before freeing the identifier (see requestAck).
		c.removeWaiter(id, ch)
		c.ids.ReleaseAt(id, idGen)
		c.quota.releaseAt(quotaGen)
		return err
	}

	if err := c.writeFrameCtx(ctx, l, pkt.Encode); err != nil {
		c.removeWaiter(id, ch)
		// The stored entry, the identifier and the send-quota permit are one
		// unit: either this failed send owns all three and tears them all
		// down, or a reconnect has already adopted the unit and this
		// goroutine must touch none of it. The quota generation is what
		// distinguishes the two — applySession bumps it (quota.reset) as the
		// last step of re-accounting the session — so it is read once and
		// gates the whole block, rather than each release deciding for
		// itself. In particular the identifier must NOT be freed while the
		// entry survives for replay: the allocator would hand it to a fresh
		// publish while the DUP resend is still using it on the wire.
		//
		// The stamps are the ones this send acquired under, not the link's
		// (l.quotaGen / l.idGen). They normally agree; where they can differ
		// — quota.acquire parked on an exhausted quota and was woken by the
		// reconnect's quota.reset, so the permit belongs to the NEW session
		// while l is the old link — the acquire-time generation is the
		// correct one: booking against l's would skip the release and leak
		// that permit for the new session's lifetime.
		//
		// The release also requires the stored entry to still be there: the
		// read loop deletes it before it releases (completeOutbound,
		// handlePubrec), so an absent entry means the read loop owns the
		// release, or already did it, and a second one here would credit the
		// quota a permit nobody holds.
		if c.quota.generation() == quotaGen && c.storeContains(id, StoredPublish) {
			// The frame never (completely) reached the broker and no
			// reconnect has re-accounted the session since: drop the stored
			// state, free the identifier and release the permit — there is
			// nothing in flight and nothing to replay.
			//
			// Residual race, deliberately accepted: applySession can land
			// between this generation read and the Delete below, having
			// already counted the entry as in-flight (inflightPermits runs
			// before quota.reset). The new session then starts one permit
			// short, and — on a resumed session — replaySession may find the
			// entry gone. Closing that window needs the decision and the
			// delete to be one atomic step, which the exported SessionStore
			// contract cannot express (there is no conditional/compare-and-
			// delete), and widening the store interface for a few
			// instructions of exposure is not worth an API break. The
			// failure mode is bounded and benign: at most one lost permit
			// per occurrence, never an over-credit past Receive Maximum.
			//
			// The cleanup runs under l.settleMu and re-checks the entry
			// there, so a read loop acting on an acknowledgement for this
			// identifier (handlePubrec's rewrite) cannot interleave with it
			// (MQ-P4-sess-204). It runs on a stopping link too: the
			// generation check above, not the link, says whose permit it is
			// (a Publish that acquired after a reconnect's reseed holds the
			// new session's permit). The guard is that of the link whose
			// session owns quotaGen: after a reconnect it is the new link's
			// read loop that acts on this identifier (MQ-P4-sess-302).
			g := l
			if cur := c.link.Load(); cur != nil && cur.quotaGen == quotaGen {
				g = cur
			}
			g.settleMu.Lock()
			if c.quota.generation() == quotaGen && c.storeContains(id, StoredPublish) {
				_ = c.store.Delete(id, StoredPublish)
				c.ids.ReleaseAt(id, idGen)
				c.quota.releaseAt(quotaGen)
			}
			g.settleMu.Unlock()
		}
		// Otherwise a teardown + reconnect completed while this goroutine
		// was parked in the failing write: applySession has re-accounted the
		// stored entry (a resumed session counts and replays it as a DUP —
		// permitted by at-least-once semantics even though this caller sees
		// an error; a reset session discarded it), so every piece of cleanup
		// here would clobber state the new session owns.
		return err
	}

	res, err := c.waitAck(ctx, ch)
	if err != nil {
		// ctx cancellation or ack timeout: the exchange is still in flight,
		// so the identifier, stored PUBLISH and the held send-quota permit
		// all survive. The permit is released by completeOutbound if the
		// broker later acks on this connection, or dropped together with the
		// stored state when a clean-start reconnect resets the session.
		c.removeWaiter(id, ch)
		return err
	}
	if res.err != nil {
		// Connection lost: the waiter was already failed and cleared, and the
		// stored PUBLISH/identifier/permit are kept for replay. The permit is
		// re-accounted by applySession, which seeds the reconnect quota with
		// Receive Maximum minus the still-in-flight count.
		return res.err
	}
	if res.code.IsError() {
		// The read loop already dropped the stored state, freed the id and
		// released the permit.
		return &ReasonError{Packet: "PUBLISH", Code: res.code, Reason: res.reason}
	}
	return nil
}

// storedCopy is the replay copy of an outbound QoS>0 PUBLISH: a shallow
// copy of the packet with every caller-owned byte slice cloned.
//
// A shallow copy alone keeps the caller's buffers alive inside the session
// store. [Publisher.Publish] documents the payload as reusable once the
// call returns, and a caller that does reuse a scratch buffer would then
// silently rewrite the bytes a DUP resend puts on the wire after a
// reconnect — the wrong payload delivered under the original packet
// identifier, which no acknowledgement can detect. The clones are Payload
// and the MQTT 5.0 Correlation Data property, the only caller-provided
// slices reachable from an encoded PUBLISH: the remaining property fields
// are strings (immutable) or slices this package itself allocated —
// WithUserProperties appends into a fresh slice, and the *uint32/*byte
// property values point at option-closure copies.
func storedCopy(pkt *protocol.PublishPacket) *protocol.PublishPacket {
	stored := *pkt
	stored.Payload = bytes.Clone(pkt.Payload)
	if pkt.Properties != nil {
		props := *pkt.Properties
		props.CorrelationData = bytes.Clone(pkt.Properties.CorrelationData)
		stored.Properties = &props
	}
	return &stored
}

// Subscribe implements [Subscriber]. It sends a single-filter SUBSCRIBE and
// blocks until the SUBACK (bounded by ctx and AckTimeout). A granted QoS
// below the requested one is not an error; a rejection (reason >= 0x80)
// yields a *[ReasonError]. On success the handler is registered so it
// survives reconnects (resubscribe replay).
func (c *TCPClient) Subscribe(ctx context.Context, filter string, qos QoS, handler MessageHandler, opts ...SubscribeOption) (SubscribeResult, error) {
	if err := protocol.ValidateTopicFilter(filter); err != nil {
		return SubscribeResult{}, err
	}
	if qos > QoS2 {
		return SubscribeResult{}, fmt.Errorf("%w: unsupported QoS %d", protocol.ErrProtocolViolation, qos)
	}
	if err := ctx.Err(); err != nil {
		return SubscribeResult{}, err
	}
	l := c.link.Load()
	if l == nil {
		return SubscribeResult{}, ErrNotConnected
	}

	var so subscribeOptions
	for _, o := range opts {
		o(&so)
	}
	if res, ok := c.ConnectResult(); ok {
		if err := subscribeUnsupported(res, filter, so.subscriptionID); err != nil {
			return SubscribeResult{}, err
		}
	}
	if c.version != protocol.V50 && (so.noLocal || so.retainAsPublished || so.retainHandling != SendRetained) &&
		c.v5OptionsWarned.CompareAndSwap(false, true) {
		// MQ-P3-api-17: the dialect cannot carry these options (3.1.1
		// §3.8.3.1), so they have no effect. Said once per client; refusing
		// them would be a break (decision 46).
		c.logger.Warn("mqtt.tcp.subscribe_options_ignored",
			slog.String("hint", "No Local, Retain As Published and Retain Handling need MQTT 5.0"))
	}
	options := protocol.SubscribeOptions{
		QoS:               byte(qos),
		NoLocal:           so.noLocal,
		RetainAsPublished: so.retainAsPublished,
		RetainHandling:    byte(so.retainHandling),
	}
	// §3.8.2.1.2 caps the identifier at a four-byte varint's range and
	// forbids zero. Refused here rather than at the encoder so the caller
	// sees its own bad value instead of a frame it did not write, and
	// refused on v3.1.1 too: silently dropping the option would leave a
	// caller believing its deliveries are attributable when they are not,
	// which is the failure this option exists to prevent.
	if so.subscriptionID != 0 {
		if so.subscriptionID > maxSubscriptionID {
			err := fmt.Errorf("%w: subscription identifier %d out of range 1..%d",
				protocol.ErrProtocolViolation, so.subscriptionID, maxSubscriptionID)
			return SubscribeResult{}, err
		}
		if c.version != protocol.V50 {
			err := fmt.Errorf("%w: subscription identifiers require MQTT 5.0",
				protocol.ErrProtocolViolation)
			return SubscribeResult{}, err
		}
	}

	// Register the handler BEFORE the SUBSCRIBE hits the wire. The broker
	// may deliver matching messages — most notably the retained-message
	// replay — immediately after the SUBACK, often in the same TCP flush.
	// The read loop dispatches those frames concurrently with this caller,
	// so a post-SUBACK registration loses that race and the first messages
	// are silently dropped for want of a handler. Rolled back on failure.
	prev, replaced := c.snapshotSubscription(filter)
	token := c.addSubscription(filter, options, handler, so.subscriptionID)

	// The read loop confirms the registration on a successful SUBACK before
	// it wakes this goroutine: confirmed here instead, a reconnect landing
	// between the SUBACK and the confirmation would skip the still-pending
	// filter in its resubscribe, and the new session would hold no
	// subscription for it (MQ-P4-sess-141).
	confirm := func() { c.confirmSubscription(filter, token) }
	res, err := c.requestAck(ctx, l, "SUBSCRIBE", ackClassSuback, confirm, func(id uint16) frameEncoder {
		pkt := &protocol.SubscribePacket{
			Version:       c.version,
			PacketID:      id,
			Subscriptions: []protocol.Subscription{{Filter: filter, Options: options}},
		}
		if so.subscriptionID != 0 {
			pkt.Properties = &protocol.Properties{
				SubscriptionIdentifiers: []uint32{so.subscriptionID},
			}
		}
		return pkt
	})
	if err != nil {
		c.restoreSubscription(filter, prev, replaced, token)
		return SubscribeResult{}, err
	}
	return SubscribeResult{GrantedQoS: QoS(res.code), ReasonCode: res.code}, nil
}

// Unsubscribe implements [Subscriber]. It sends a single-filter UNSUBSCRIBE,
// blocks until the UNSUBACK, and removes the local handler registration —
// unless a concurrent Subscribe for the same filter registered a newer
// handler while the UNSUBSCRIBE was in flight; that registration is left
// intact (the broker processed the later SUBSCRIBE after this UNSUBSCRIBE,
// so its subscription is live and removing the handler would silently drop
// its messages).
//
// The local registration is also removed when the UNSUBSCRIBE fails for any
// reason other than a broker rejection (not connected, connection lost, ack
// timeout, ctx done while waiting), and the error is still returned: the
// caller asked for the subscription to end, and a registration left behind
// would be re-subscribed on every later reconnect. Only a *[ReasonError]
// keeps it, because the broker answered that the subscription stays. A ctx
// that is already done when Unsubscribe is called changes nothing.
func (c *TCPClient) Unsubscribe(ctx context.Context, filter string) error {
	if err := protocol.ValidateTopicFilter(filter); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	snap, existed := c.snapshotSubscription(filter)
	l := c.link.Load()
	if l == nil {
		if existed {
			c.removeSubscriptionIfCurrent(filter, snap.token)
		}
		return ErrNotConnected
	}

	_, err := c.requestAck(ctx, l, "UNSUBSCRIBE", ackClassUnsuback, nil, func(id uint16) frameEncoder {
		return &protocol.UnsubscribePacket{
			Version:  c.version,
			PacketID: id,
			Filters:  []string{filter},
		}
	})
	var re *ReasonError
	if existed && !errors.As(err, &re) {
		c.removeSubscriptionIfCurrent(filter, snap.token)
	}
	return err
}

// frameEncoder is any packet that can encode itself onto the wire — the
// shape SUBSCRIBE and UNSUBSCRIBE share for requestAck.
type frameEncoder interface {
	Encode(w io.Writer) error
}

// requestAck sends a SUBSCRIBE/UNSUBSCRIBE built by mk (given the freshly
// allocated packet identifier), waits for its acknowledgement, and returns a
// *ReasonError for a failure reason code. The identifier is freed once the
// acknowledgement has arrived or the connection has ended — also when the
// caller gives up first, in which case the abandoned waiter holds it until
// then ([MQTT-2.2.1-3]; 3.1.1 [MQTT-2.3.1-3]; see
// [TCPClient.abandonWaiter]). Every release is
// generation-checked, so a session reset in between — which already freed
// it, possibly to a new owner — turns the release into a no-op. These
// requests are never replayed, so they hold no session state across a
// reconnect.
func (c *TCPClient) requestAck(ctx context.Context, l *link, packet string, want ackClass, onSuccess func(), mk func(id uint16) frameEncoder) (ackResult, error) {
	id, gen, err := c.ids.Acquire()
	if err != nil {
		return ackResult{}, err
	}
	ch := c.registerWaiterOn(id, want, onSuccess)
	if err := c.writeFrameCtx(ctx, l, mk(id).Encode); err != nil {
		c.removeWaiter(id, ch)
		c.ids.ReleaseAt(id, gen)
		return ackResult{}, err
	}
	res, werr := c.waitAck(ctx, ch)
	if werr != nil {
		// ctx cancel / ack timeout: the request is still unanswered, so the
		// identifier is not free yet; the abandoned waiter keeps it until the
		// acknowledgement or the connection's end.
		c.abandonWaiter(id, ch, gen)
		return ackResult{}, werr
	}
	c.ids.ReleaseAt(id, gen)
	if res.err != nil {
		return ackResult{}, res.err
	}
	if res.code.IsError() {
		return ackResult{}, &ReasonError{Packet: packet, Code: res.code, Reason: res.reason}
	}
	return res, nil
}

// waitAck blocks for the terminal acknowledgement on ch, bounded by ctx and
// the configured AckTimeout. A delivered result (including a
// connection-lost result) returns with a nil error; ctx cancellation or the
// timeout returns the corresponding error and no result.
func (c *TCPClient) waitAck(ctx context.Context, ch chan ackResult) (ackResult, error) {
	timer := time.NewTimer(c.cfg.AckTimeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		return res, nil
	case <-ctx.Done():
		return ackResult{}, ctx.Err()
	case <-timer.C:
		return ackResult{}, ErrAckTimeout
	}
}

// buildPublishProps assembles the MQTT 5.0 PUBLISH property block from the
// per-call options, or nil when there is nothing to attach (or on a v3.1.1
// link, which has no property block).
func buildPublishProps(v protocol.Version, po *publishOptions) *protocol.Properties {
	if v != protocol.V50 {
		return nil
	}
	p := &protocol.Properties{
		ContentType:     po.contentType,
		ResponseTopic:   po.responseTopic,
		CorrelationData: po.correlationData,
		UserProperties:  po.userProperties,
	}
	empty := po.contentType == "" && po.responseTopic == "" &&
		len(po.correlationData) == 0 && len(po.userProperties) == 0
	if po.messageExpiry != nil {
		p.MessageExpiryInterval = po.messageExpiry
		empty = false
	}
	if po.payloadFormatUTF8 {
		one := byte(1)
		p.PayloadFormat = &one
		empty = false
	}
	if empty {
		return nil
	}
	return p
}
