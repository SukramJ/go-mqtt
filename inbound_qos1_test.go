// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

// Inbound QoS 1 through a TCPClient (MQ-P0-test-06): a broker-originated
// QoS 1 PUBLISH reaches the subscriber's handler and is acknowledged with
// a PUBACK only after the handler has returned; an unknown inbound topic
// alias closes the connection with DISCONNECT 0x94 instead of being
// dispatched.

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// TestInboundQoS1DispatchesThenAcks covers both dialects: the handler
// receives the message at QoS 1, the broker receives no PUBACK while the
// handler is still running, and receives exactly one success PUBACK for
// the identifier once it returns.
func TestInboundQoS1DispatchesThenAcks(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		version ProtocolVersion
	}{
		{name: "v5", version: ProtocolV50},
		{name: "v311", version: ProtocolV311},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			b := newMockBroker(t)
			cfg := newIntegrationConfig(b.URL(), "inbound-qos1-"+tc.name)
			cfg.ProtocolVersion = tc.version
			c := NewTCPClient(cfg)
			mustConnect(t, c)
			defer func() { _ = c.Disconnect(context.Background()) }()

			entered := make(chan *Message, 1)
			release := make(chan struct{})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if _, err := c.Subscribe(ctx, "in/q1", QoS1, func(m *Message) {
				entered <- m
				<-release
			}); err != nil {
				t.Fatalf("Subscribe: %v", err)
			}

			injected := make(chan error, 1)
			go func() { injected <- b.InjectPublish("in/q1", []byte("payload"), 1, false, nil) }()

			var msg *Message
			select {
			case msg = <-entered:
			case <-time.After(3 * time.Second):
				close(release)
				t.Fatal("handler never received the inbound QoS 1 PUBLISH")
			}
			if msg.Topic != "in/q1" || !bytes.Equal(msg.Payload, []byte("payload")) || msg.QoS != QoS1 {
				close(release)
				t.Fatalf("handler got topic=%q payload=%q qos=%d, want in/q1, payload, QoS 1", msg.Topic, msg.Payload, msg.QoS)
			}
			// The handler is still blocked: the PUBACK must not exist yet.
			// (A client that acked before dispatch could pass this check
			// only by losing a race, never fail it falsely.)
			if n := countAcks(b, protocol.Puback); n != 0 {
				close(release)
				t.Fatalf("broker received %d PUBACK(s) while the handler was still running, want 0", n)
			}
			close(release)

			select {
			case err := <-injected:
				if err != nil {
					t.Fatalf("InjectPublish (waits for the PUBACK): %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("broker never received the PUBACK")
			}
			acks := b.Acks()
			if n := countAcks(b, protocol.Puback); n != 1 {
				t.Fatalf("broker received %d PUBACKs, want exactly 1 (acks: %v)", n, acks)
			}
			i := slices.IndexFunc(acks, func(a mockAck) bool { return a.Type == protocol.Puback })
			if acks[i].PacketID == 0 || acks[i].ReasonCode != protocol.Success {
				t.Fatalf("PUBACK = id %d reason %v, want a non-zero id and Success", acks[i].PacketID, acks[i].ReasonCode)
			}
			if !c.IsConnected() {
				t.Fatal("client dropped the connection after acknowledging")
			}
		})
	}
}

// TestInboundUnknownTopicAliasDisconnects0x82 sends a QoS 1 PUBLISH with an
// empty topic and an alias inside the advertised maximum that was never
// registered: the client must not dispatch or acknowledge it, and must
// close the connection with DISCONNECT 0x82 Protocol Error (§3.3.4, Topic
// Alias rule 3a; MQ-P3-peer-104 — 0x94 is for an alias of 0 or above the
// maximum).
func TestInboundUnknownTopicAliasDisconnects0x82(t *testing.T) {
	t.Parallel()

	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "inbound-alias-unknown")
	cfg.TopicAliasMaximum = 10
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()

	delivered := make(chan *Message, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := c.Subscribe(ctx, "#", QoS1, func(m *Message) { delivered <- m }); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	alias := uint16(3)
	// The client never acks it, so InjectPublish returns after its own
	// timeout or a write error once the link is gone; the result is not
	// what this test asserts.
	go func() { _ = b.InjectPublish("", []byte("x"), 1, false, &protocol.Properties{TopicAlias: &alias}) }()

	if !lcPoll(3*time.Second, func() bool { return !c.IsConnected() }) {
		t.Fatal("client kept the connection after an unknown topic alias")
	}
	if !lcPoll(2*time.Second, func() bool { return b.DisconnectCount() == 1 }) {
		t.Fatalf("broker received %d DISCONNECTs, want 1", b.DisconnectCount())
	}
	if rc, ok := b.LastDisconnectReason(); !ok || rc != protocol.ProtocolErrorReason {
		t.Fatalf("DISCONNECT reason = %v (ok=%v), want 0x82 Protocol Error (§3.3.4 rule 3a)", rc, ok)
	}
	select {
	case m := <-delivered:
		t.Fatalf("an unresolved alias was dispatched as topic %q", m.Topic)
	default:
	}
	if n := countAcks(b, protocol.Puback); n != 0 {
		t.Fatalf("broker received %d PUBACKs for an unresolved alias, want 0", n)
	}
}

func countAcks(b *mockBroker, typ protocol.PacketType) int {
	n := 0
	for _, a := range b.Acks() {
		if a.Type == typ {
			n++
		}
	}
	return n
}
