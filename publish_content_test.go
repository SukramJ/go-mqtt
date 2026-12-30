// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

// An inbound MQTT 5.0 PUBLISH whose structure is intact but whose
// publisher-controlled content breaks a codec rule is refused on its own
// (PUBACK/PUBREC 0x80, no handler call) and the connection stays up.

import (
	"bytes"
	"context"
	"encoding/binary"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

func wireString(s string) []byte {
	b := make([]byte, 2, 2+len(s))
	binary.BigEndian.PutUint16(b, uint16(len(s))) //nolint:gosec // test strings are short
	return append(b, s...)
}

func userPropBytes(k, v string) []byte {
	return append(append([]byte{0x26}, wireString(k)...), wireString(v)...)
}

// rawPublishV5 assembles an MQTT 5.0 PUBLISH at qos (1 or 2) with raw
// property bytes.
func rawPublishV5(qos byte, topic string, id uint16, props, payload []byte) []byte {
	var body bytes.Buffer
	body.Write(wireString(topic))
	body.Write([]byte{byte(id >> 8), byte(id)})
	body.Write(encodeMockVarint(len(props)))
	body.Write(props)
	body.Write(payload)
	var out bytes.Buffer
	_ = writeMockFrame(&out, 0x30|qos<<1, body.Bytes())
	return out.Bytes()
}

func pollAck(b *mockBroker, t protocol.PacketType, id uint16) (protocol.ReasonCode, bool) {
	var rc protocol.ReasonCode
	ok := lcPoll(2*time.Second, func() bool {
		for _, a := range b.Acks() {
			if a.Type == t && a.PacketID == id {
				rc = a.ReasonCode
				return true
			}
		}
		return false
	})
	return rc, ok
}

func connectedSubscriber(t *testing.T, b *mockBroker, cfg TCPConfig) (*TCPClient, *atomic.Int32) {
	t.Helper()
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	t.Cleanup(func() { _ = c.Disconnect(context.Background()) })
	var delivered atomic.Int32
	if _, err := c.Subscribe(context.Background(), "test/#", QoS2, func(*Message) { delivered.Add(1) }); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	return c, &delivered
}

func assertLinkUp(t *testing.T, c *TCPClient) {
	t.Helper()
	select {
	case <-c.ConnectionLost():
		t.Fatal("client closed the connection; want it kept for every other message")
	default:
	}
	assertStillConnected(t, c)
}

var refusedContentCases = []struct {
	name  string
	topic string
	props []byte
}{
	{"user property value ill-formed", "test/a", userPropBytes("k", "\xC3\x28")},
	{"user property key ill-formed", "test/a", userPropBytes("\xFF", "v")},
	{"user property value surrogate", "test/a", userPropBytes("k", "\xED\xA0\x80")},
	{"user property value U+0000", "test/a", userPropBytes("k", "a\x00b")},
	{"user property value overlong", "test/a", userPropBytes("k", "\xC0\x80")},
	{"content type ill-formed", "test/a", append([]byte{0x03}, wireString("\xC3\x28")...)},
	{"content type U+0000", "test/a", append([]byte{0x03}, wireString("a\x00")...)},
	{"response topic ill-formed", "test/a", append([]byte{0x08}, wireString("\xC3\x28")...)},
	{"payload format indicator 2", "test/a", []byte{0x01, 0x02}},
	{"topic ill-formed", "test/\xC3\x28", nil},
	{"topic U+0000", "test/a\x00", nil},
	{"topic wildcard", "test/+", nil},
	{"Subscription Identifier 0", "test/a", []byte{0x0B, 0x00}},
}

// TestPublishContentRefusedAtQoS1KeepsTheLink: QoS 1 — PUBACK 0x80, no
// delivery, link up; a later well-formed message on the same link is
// delivered.
func TestPublishContentRefusedAtQoS1KeepsTheLink(t *testing.T) {
	t.Parallel()
	for _, tc := range refusedContentCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := newMockBroker(t)
			c, delivered := connectedSubscriber(t, b, newIntegrationConfig(b.URL(), "q1"))
			if err := b.InjectRawFrame(rawPublishV5(1, tc.topic, 7, tc.props, []byte("p"))); err != nil {
				t.Fatalf("InjectRawFrame: %v", err)
			}
			rc, ok := pollAck(b, protocol.Puback, 7)
			if !ok {
				t.Fatal("no PUBACK for the refused message")
			}
			if rc != protocol.UnspecifiedError {
				t.Errorf("PUBACK reason = 0x%02X, want 0x80", byte(rc))
			}
			assertLinkUp(t, c)
			if err := b.InjectRawFrame(rawPublishV5(1, "test/b", 8, nil, []byte("ok"))); err != nil {
				t.Fatalf("InjectRawFrame: %v", err)
			}
			if !lcPoll(2*time.Second, func() bool { return delivered.Load() == 1 }) {
				t.Fatalf("delivered = %d, want only the well-formed message (1)", delivered.Load())
			}
		})
	}
}

// TestPublishContentRefusedAtQoS2EndsTheExchange: QoS 2 — PUBREC 0x80, no
// dedup record, so the same identifier with well-formed content afterwards is
// a new message ([MQTT-4.3.3-9]) and is delivered.
func TestPublishContentRefusedAtQoS2EndsTheExchange(t *testing.T) {
	t.Parallel()
	b := newMockBroker(t)
	c, delivered := connectedSubscriber(t, b, newIntegrationConfig(b.URL(), "q2"))
	if err := b.InjectRawFrame(rawPublishV5(2, "test/a", 9, userPropBytes("k", "\xC3\x28"), nil)); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	rc, ok := pollAck(b, protocol.Pubrec, 9)
	if !ok || rc != protocol.UnspecifiedError {
		t.Fatalf("PUBREC = (0x%02X, %v), want (0x80, true)", byte(rc), ok)
	}
	if c.storeContains(9, StoredInboundID) {
		t.Fatal("refused QoS 2 message left a dedup record")
	}
	assertLinkUp(t, c)
	if err := b.InjectRawFrame(rawPublishV5(2, "test/a", 9, nil, []byte("ok"))); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	if !lcPoll(2*time.Second, func() bool { return delivered.Load() == 1 }) {
		t.Fatalf("delivered = %d, want the well-formed reuse of the identifier (1)", delivered.Load())
	}
}

// TestPublishContentRefusedPastTheUserPropertyLimit: the over-limit User
// Property path (skipped, not stored) is refused the same way.
func TestPublishContentRefusedPastTheUserPropertyLimit(t *testing.T) {
	t.Parallel()
	b := newMockBroker(t)
	c, delivered := connectedSubscriber(t, b, newIntegrationConfig(b.URL(), "lim"))
	props := make([]byte, 0, (protocol.MaxRepeatedProperties+1)*7)
	for range protocol.MaxRepeatedProperties {
		props = append(props, userPropBytes("k", "v")...)
	}
	props = append(props, userPropBytes("k", "\xC3\x28")...)
	if err := b.InjectRawFrame(rawPublishV5(1, "test/a", 11, props, nil)); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	if rc, ok := pollAck(b, protocol.Puback, 11); !ok || rc != protocol.UnspecifiedError {
		t.Fatalf("PUBACK = (0x%02X, %v), want (0x80, true)", byte(rc), ok)
	}
	assertLinkUp(t, c)
	if delivered.Load() != 0 {
		t.Fatal("refused message reached the handler")
	}
}

// TestRefusedPublishKeepsTheTopicAliasTable: a refused PUBLISH that sets a
// Topic Alias still sets it, so a later alias-only PUBLISH is judged on its
// own content and does not close the link with 0x82. An alias that names a
// refused topic refuses the message that reuses it.
func TestRefusedPublishKeepsTheTopicAliasTable(t *testing.T) {
	t.Parallel()
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "alias")
	cfg.TopicAliasMaximum = 4
	c, delivered := connectedSubscriber(t, b, cfg)

	alias1 := []byte{0x23, 0x00, 0x01}
	if err := b.InjectRawFrame(rawPublishV5(1, "test/a", 20, append(append([]byte{}, alias1...), userPropBytes("k", "\xC3\x28")...), nil)); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	if rc, ok := pollAck(b, protocol.Puback, 20); !ok || rc != protocol.UnspecifiedError {
		t.Fatalf("PUBACK 20 = (0x%02X, %v), want (0x80, true)", byte(rc), ok)
	}
	if err := b.InjectRawFrame(rawPublishV5(1, "", 21, alias1, []byte("ok"))); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	if rc, ok := pollAck(b, protocol.Puback, 21); !ok || rc != protocol.Success {
		t.Fatalf("PUBACK 21 = (0x%02X, %v), want (0x00, true)", byte(rc), ok)
	}
	if !lcPoll(2*time.Second, func() bool { return delivered.Load() == 1 }) {
		t.Fatalf("delivered = %d, want the alias-only message (1)", delivered.Load())
	}

	alias2 := []byte{0x23, 0x00, 0x02}
	if err := b.InjectRawFrame(rawPublishV5(1, "test/\xC3\x28", 22, alias2, nil)); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	if rc, ok := pollAck(b, protocol.Puback, 22); !ok || rc != protocol.UnspecifiedError {
		t.Fatalf("PUBACK 22 = (0x%02X, %v), want (0x80, true)", byte(rc), ok)
	}
	if err := b.InjectRawFrame(rawPublishV5(1, "", 23, alias2, nil)); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	if rc, ok := pollAck(b, protocol.Puback, 23); !ok || rc != protocol.UnspecifiedError {
		t.Fatalf("PUBACK 23 = (0x%02X, %v), want (0x80, true)", byte(rc), ok)
	}
	assertLinkUp(t, c)
	if delivered.Load() != 1 {
		t.Fatalf("delivered = %d, want 1", delivered.Load())
	}
}

// TestPublishContentOn311StillClosesTheConnection: on MQTT 3.1.1 the close is
// mandatory ([MQTT-1.5.3-1]); a topic that is not well-formed UTF-8 ends the
// connection.
func TestPublishContentOn311StillClosesTheConnection(t *testing.T) {
	t.Parallel()
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "311")
	cfg.ProtocolVersion = ProtocolV311
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	var body bytes.Buffer
	body.Write(wireString("test/\xC3\x28"))
	body.Write([]byte{0, 5})
	var frame bytes.Buffer
	_ = writeMockFrame(&frame, 0x32, body.Bytes())
	if err := b.InjectRawFrame(frame.Bytes()); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	select {
	case <-c.ConnectionLost():
	case <-time.After(2 * time.Second):
		t.Fatal("3.1.1 client kept a connection that delivered an ill-formed topic")
	}
}

// TestPublishRefusalLogCarriesNoPeerBytes: the refusal is logged without the
// peer's bytes.
func TestPublishRefusalLogCarriesNoPeerBytes(t *testing.T) {
	t.Parallel()
	b := newMockBroker(t)
	logs := &syncLog{}
	cfg := newIntegrationConfig(b.URL(), "log")
	cfg.Logger = slog.New(slog.NewTextHandler(logs, nil))
	c, _ := connectedSubscriber(t, b, cfg)
	if err := b.InjectRawFrame(rawPublishV5(1, "test/secret-topic", 30, userPropBytes("secret-key", "\xC3\x28"), nil)); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	if _, ok := pollAck(b, protocol.Puback, 30); !ok {
		t.Fatal("no PUBACK")
	}
	assertLinkUp(t, c)
	out := logs.String()
	if !strings.Contains(out, "mqtt.tcp.publish_refused") {
		t.Fatalf("no mqtt.tcp.publish_refused log line in %q", out)
	}
	if strings.Contains(out, "secret") {
		t.Fatalf("refusal log carries peer bytes: %q", out)
	}
}

// syncLog is a log sink safe for the read loop and the test to share.
type syncLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *syncLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// TestUnknownSubscriptionIDDropIsLogged: a message whose Subscription
// Identifiers name no subscription of this client reaches no handler and is
// logged (rate-limited), as the other dispatch drops are.
func TestUnknownSubscriptionIDDropIsLogged(t *testing.T) {
	t.Parallel()
	b := newMockBroker(t)
	logs := &syncLog{}
	cfg := newIntegrationConfig(b.URL(), "subid")
	cfg.Logger = slog.New(slog.NewTextHandler(logs, nil))
	c, delivered := connectedSubscriber(t, b, cfg)
	if err := b.InjectRawFrame(rawPublishV5(1, "test/a", 40, []byte{0x0B, 0x05}, []byte("p"))); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	if _, ok := pollAck(b, protocol.Puback, 40); !ok {
		t.Fatal("no PUBACK")
	}
	assertLinkUp(t, c)
	if delivered.Load() != 0 {
		t.Fatalf("handler called %d times, want 0", delivered.Load())
	}
	if !strings.Contains(logs.String(), "mqtt.tcp.unknown_subscription_id_dropped") {
		t.Fatalf("drop not logged: %q", logs.String())
	}
}

// TestPropertiesDroppedWarningIsRateLimited: the properties_dropped warning
// goes through the per-link peer-event rate limit: at most peerNoiseBurst
// lines for 50 messages.
func TestPropertiesDroppedWarningIsRateLimited(t *testing.T) {
	t.Parallel()
	b := newMockBroker(t)
	logs := &syncLog{}
	cfg := newIntegrationConfig(b.URL(), "drop")
	cfg.Logger = slog.New(slog.NewTextHandler(logs, nil))
	connectedSubscriber(t, b, cfg)
	props := bytes.Repeat(userPropBytes("", ""), protocol.MaxRepeatedProperties+1)
	for i := 1; i <= 50; i++ {
		if err := b.InjectRawFrame(rawPublishV5(1, "test/a", uint16(i), props, nil)); err != nil { //nolint:gosec // i <= 50
			t.Fatalf("InjectRawFrame: %v", err)
		}
	}
	if _, ok := pollAck(b, protocol.Puback, 50); !ok {
		t.Fatal("no PUBACK for the last message")
	}
	if n := strings.Count(logs.String(), "mqtt.tcp.properties_dropped"); n > peerNoiseBurst {
		t.Fatalf("properties_dropped logged %d times for 50 messages, want at most %d", n, peerNoiseBurst)
	}
}
