// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

// Review phase 2 regressions: a resumed session whose new CONNACK lowers
// the Receive Maximum. Rows MQ-P2-sess-100 (the replay is paced by the new
// Receive Maximum) and MQ-P2-sess-101 (absorbs MQ-P2-sess-02: the replay's
// acknowledgements do not credit the send quota past it).

import (
	"context"
	"errors"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// TestReplayHonoursTheNewReceiveMaximum (MQ-P2-sess-100): a resumed
// session whose CONNACK advertises a smaller Receive Maximum than the
// number of stored unacknowledged PUBLISHes must not put more than
// Receive Maximum QoS>0 PUBLISHes on the wire before an acknowledgement
// comes back ([MQTT-3.3.4-7], [MQTT-4.9.0-2]).
func TestReplayHonoursTheNewReceiveMaximum(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "r7-replay-rm")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 3600
	cfg.AckTimeout = 200 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)

	const stored = 3
	b.DropNextPuback(100) // no PUBACK on either connection
	for i := range stored {
		err := c.Publish(context.Background(), "s/q1", []byte{byte(i)}, QoS1, false)
		if !errors.Is(err, ErrAckTimeout) {
			t.Fatalf("publish %d: err = %v, want ErrAckTimeout (kept for replay)", i, err)
		}
	}
	rm := uint16(1)
	b.SetSessionPresent(true)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &rm})
	_ = c.Disconnect(context.Background())
	before := r8iCountTopic(b, "s/q1")
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	// The replay is written before Connect returns; a marker written after
	// it proves the broker has read all of it (MQ-P3-test-09).
	r8iMarker(t, b, c)
	sent := r8iCountTopic(b, "s/q1") - before
	if sent > int(rm) {
		t.Fatalf("replay sent %d unacknowledged QoS 1 PUBLISHes on a link whose Receive Maximum is %d", sent, rm)
	}
}

// TestReplayAcksDoNotCreditPastTheNewReceiveMaximum (MQ-P2-sess-101):
// after a resumed session replays more stored PUBLISHes than the new
// CONNACK's Receive Maximum, their acknowledgements must not leave the
// send quota above that Receive Maximum ([MQTT-3.3.4-7]; §4.9 "not
// incremented if it is already equal to the initial send quota").
func TestReplayAcksDoNotCreditPastTheNewReceiveMaximum(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "r7-replay-credit")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 3600
	cfg.AckTimeout = 200 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)

	const stored = 3
	b.DropNextPuback(stored) // only the first connection's PUBACKs are lost
	for i := range stored {
		if err := c.Publish(context.Background(), "s/q1", []byte{byte(i)}, QoS1, false); !errors.Is(err, ErrAckTimeout) {
			t.Fatalf("publish %d: err = %v, want ErrAckTimeout", i, err)
		}
	}
	rm := uint16(1)
	b.SetSessionPresent(true)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &rm})
	_ = c.Disconnect(context.Background())
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	if !lcPoll(2*time.Second, func() bool { msgs, _ := c.store.All(); return len(msgs) == 0 }) {
		t.Fatal("replayed PUBLISHes were not acknowledged")
	}
	if got := quotaAvail(c.quota); got > int(rm) {
		t.Fatalf("send quota = %d after the replay's PUBACKs, above the Receive Maximum %d", got, rm)
	}
}

// TestPacedReplayKeepsOrderAheadOfNewTraffic (MQ-P2-sess-100): the entries
// held back by the lower Receive Maximum are all re-sent, in the order they
// were first sent, before a Publish made after the reconnect goes out.
func TestPacedReplayKeepsOrderAheadOfNewTraffic(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "r7-replay-order")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 3600
	cfg.AckTimeout = 200 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)

	const stored = 3
	b.DropNextPuback(stored)
	for i := range stored {
		if err := c.Publish(context.Background(), "s/q1", []byte{byte(i)}, QoS1, false); !errors.Is(err, ErrAckTimeout) {
			t.Fatalf("publish %d: err = %v, want ErrAckTimeout", i, err)
		}
	}
	rm := uint16(1)
	b.SetSessionPresent(true)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &rm})
	_ = c.Disconnect(context.Background())
	before := len(b.Published())
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	if err := c.Publish(context.Background(), "s/q1", []byte{9}, QoS1, false); err != nil {
		t.Fatalf("publish after the reconnect: %v", err)
	}
	got := b.Published()[before:]
	if len(got) != stored+1 {
		t.Fatalf("broker received %d PUBLISHes after the reconnect, want %d", len(got), stored+1)
	}
	for i, want := range []byte{0, 1, 2, 9} {
		if len(got[i].Payload) != 1 || got[i].Payload[0] != want {
			t.Fatalf("PUBLISH %d after the reconnect carries %v, want [%d] (replay in order, then new traffic)", i, got[i].Payload, want)
		}
	}
}

// TestReconnectDoesNotReplayAnUnacknowledgedSubscription (MQ-P2-sess-109):
// a registration whose SUBSCRIBE is still in flight is not sent again by a
// reconnect (its own Subscribe decides); where it replaced an acknowledged
// registration, the acknowledged one is what the reconnect replays.
func TestReconnectDoesNotReplayAnUnacknowledgedSubscription(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "r7-pending"))
	mustConnect(t, c)
	if _, err := c.Subscribe(context.Background(), "acked", QoS1, func(*Message) {}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	// What a Subscribe in flight on the old link has registered.
	c.addSubscription("acked", protocol.SubscribeOptions{QoS: 2}, func(*Message) {}, 0)
	c.addSubscription("inflight", protocol.SubscribeOptions{QoS: 1}, func(*Message) {}, 0)
	_ = c.Disconnect(context.Background())
	before := len(b.Subscriptions())
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	if !lcPoll(2*time.Second, func() bool { return len(b.Subscriptions()) > before }) {
		t.Fatal("the reconnect replayed no subscription")
	}
	// Every replayed SUBSCRIBE is written before Connect returns; once a
	// marker written after them is recorded, all of them are
	// (MQ-P3-test-09).
	r8iMarker(t, b, c)
	got := b.Subscriptions()[before:]
	if len(got) != 1 || got[0].Filter != "acked" || got[0].Options.QoS != 1 {
		t.Fatalf("replayed %+v, want only the acknowledged registration (acked, QoS 1)", got)
	}
}
