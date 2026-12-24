// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// waitDisconnectReason waits for the broker to record a client DISCONNECT and
// returns its reason code.
func waitDisconnectReason(t *testing.T, b *mockBroker) protocol.ReasonCode {
	t.Helper()
	var rc protocol.ReasonCode
	if !lcPoll(2*time.Second, func() bool {
		var ok bool
		rc, ok = b.LastDisconnectReason()
		return ok
	}) {
		t.Fatal("broker received no DISCONNECT")
	}
	return rc
}

// TestTopicAliasZeroDisconnects0x94: a Topic Alias of 0 is a Protocol Error
// answered with DISCONNECT 0x94 Topic Alias invalid (§3.3.4, Topic Alias rule
// 1), not with 0x81 Malformed Packet.
func TestTopicAliasZeroDisconnects0x94(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "alias-zero")
	cfg.TopicAliasMaximum = 10
	c, _ := connectedSubscriber(t, b, cfg)
	if err := b.InjectRawFrame(rawPublishV5(1, "test/a", 51, []byte{0x23, 0x00, 0x00}, nil)); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	select {
	case <-c.ConnectionLost():
	case <-time.After(2 * time.Second):
		t.Fatal("a Topic Alias of 0 did not close the connection")
	}
	if rc := waitDisconnectReason(t, b); rc != protocol.TopicAliasInvalid {
		t.Fatalf("DISCONNECT reason = 0x%02X, want 0x94 Topic Alias invalid (§3.3.4 rule 1: alias 0)", byte(rc))
	}
}

// TestRefusedPublishWithUnknownAliasDisconnects0x82: a refused PUBLISH
// (content error) that uses an alias with no mapping still closes with 0x82,
// like an accepted one.
func TestRefusedPublishWithUnknownAliasDisconnects0x82(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "alias-refused-unknown")
	cfg.TopicAliasMaximum = 10
	c, _ := connectedSubscriber(t, b, cfg)
	// A User Property value that is not well-formed UTF-8: a content error
	// (refusePublish); Topic Alias 3 with an empty topic: never registered.
	props := append([]byte{0x23, 0x00, 0x03}, userPropBytes("k", "\xC3\x28")...)
	if err := b.InjectRawFrame(rawPublishV5(1, "", 52, props, []byte("x"))); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	select {
	case <-c.ConnectionLost():
	case <-time.After(2 * time.Second):
		t.Fatal("an unknown topic alias did not close the connection")
	}
	if rc := waitDisconnectReason(t, b); rc != protocol.ProtocolErrorReason {
		t.Fatalf("DISCONNECT reason = 0x%02X, want 0x82 Protocol Error (§3.3.4 rule 3a)", byte(rc))
	}
}

// TestPubcompErrorAfterSuccessfulPubrecIsDelivered: a PUBCOMP 0x92 Packet
// Identifier not found after a successful PUBREC completes the Publish
// successfully: the broker took ownership at the PUBREC ([MQTT-4.3.3-8]) and
// 0x92 is a session mismatch (§3.7.2.1), not a rejection of the message.
func TestPubcompErrorAfterSuccessfulPubrecIsDelivered(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "pubcomp92"))
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	b.DropNextPubcomp(1)
	errCh := make(chan error, 1)
	go func() { errCh <- c.Publish(context.Background(), "test/q2", []byte("y"), QoS2, false) }()
	var id uint16
	if !lcPoll(2*time.Second, func() bool {
		for _, a := range b.Acks() {
			if a.Type == protocol.Pubrel {
				id = a.PacketID
				return true
			}
		}
		return false
	}) {
		t.Fatal("client sent no PUBREL")
	}
	injectAckWithReason(t, b, protocol.Pubcomp, id, protocol.PacketIdentifierNotFound, "")
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Publish = %v, want nil: the broker owned the message after PUBREC Success", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Publish did not return after the PUBCOMP")
	}
	if !c.IsConnected() {
		t.Fatal("client dropped the connection after a PUBCOMP 0x92")
	}
}

// TestV5ConnectAgainstV311OnlyBrokerNamesTheVersion: a 5.0 client against a
// broker that speaks only 3.1.1 gets the 3.1.1 CONNACK return code 0x01
// (3.1.1 [MQTT-3.1.2-2]); Connect reports it as a *ReasonError with 0x84
// Unsupported Protocol Version, so the caller can see that ProtocolV311 is
// the remedy.
func TestV5ConnectAgainstV311OnlyBrokerNamesTheVersion(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 256)
		_, _ = conn.Read(buf)
		_, _ = conn.Write([]byte{0x20, 0x02, 0x00, 0x01})
		_, _ = conn.Read(buf) // until the client closes
	}()
	c := NewTCPClient(TCPConfig{BrokerURL: "tcp://" + ln.Addr().String(), ClientID: "v311", CleanStart: true})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err = c.Connect(ctx)
	var re *ReasonError
	if !errors.As(err, &re) || re.Code != protocol.UnsupportedProtocolVersion || re.Packet != "CONNECT" {
		t.Fatalf("Connect = %v, want *ReasonError{CONNECT, 0x84 Unsupported Protocol Version}", err)
	}
}

// TestSubscriptionIDOnV311IsRefused: WithSubscriptionID is refused on an MQTT
// 3.1.1 link with an error wrapping protocol.ErrProtocolViolation, as its doc
// says; it is not silently dropped.
func TestSubscriptionIDOnV311IsRefused(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(TCPConfig{BrokerURL: b.URL(), ClientID: "subid-v311", CleanStart: true, ProtocolVersion: ProtocolV311})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = c.Disconnect(ctx) }()
	_, err := c.Subscribe(ctx, "test/subid", QoS1, func(*Message) {}, WithSubscriptionID(7))
	if !errors.Is(err, protocol.ErrProtocolViolation) {
		t.Fatalf("Subscribe = %v, want an error wrapping protocol.ErrProtocolViolation on MQTT 3.1.1", err)
	}
}
