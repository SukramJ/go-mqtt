// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package e2e

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	mqtt "sukramj.dev/go-mqtt"
	"sukramj.dev/go-mqtt/protocol"
)

// rawV5 is a bare MQTT 5.0 publisher that can send bytes the client
// library refuses to encode.
type rawV5 struct{ conn net.Conn }

func rawStr(s string) []byte {
	b := make([]byte, 2, 2+len(s))
	binary.BigEndian.PutUint16(b, uint16(len(s))) //nolint:gosec // short test strings
	return append(b, s...)
}

func rawFrame(h byte, body []byte) []byte {
	var out bytes.Buffer
	out.WriteByte(h)
	n := len(body)
	for {
		b := byte(n % 128)
		n /= 128
		if n > 0 {
			b |= 0x80
		}
		out.WriteByte(b)
		if n == 0 {
			break
		}
	}
	out.Write(body)
	return out.Bytes()
}

func dialRawV5(t *testing.T, addr string) *rawV5 {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("raw publisher dial: %v", err)
	}
	var cb bytes.Buffer
	cb.Write(rawStr("MQTT"))
	cb.Write([]byte{5, 0x02, 0, 60, 0})
	cb.Write(rawStr(uniqueClientID(mqtt.ProtocolV50)))
	if _, err := c.Write(rawFrame(0x10, cb.Bytes())); err != nil {
		t.Fatalf("raw publisher CONNECT: %v", err)
	}
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := protocol.ReadFrame(c, 1<<16); err != nil {
		t.Fatalf("raw publisher CONNACK: %v", err)
	}
	return &rawV5{conn: c}
}

// publish sends a QoS 0 PUBLISH with raw property bytes.
func (r *rawV5) publish(t *testing.T, topic string, retain bool, props, payload []byte) {
	t.Helper()
	var pb bytes.Buffer
	pb.Write(rawStr(topic))
	pb.WriteByte(byte(len(props)))
	pb.Write(props)
	pb.Write(payload)
	h := byte(0x30)
	if retain {
		h |= 1
	}
	if _, err := r.conn.Write(rawFrame(h, pb.Bytes())); err != nil {
		t.Fatalf("raw PUBLISH: %v", err)
	}
}

func (r *rawV5) close() {
	_, _ = r.conn.Write([]byte{0xE0, 0x00})
	_ = r.conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _ = io.Copy(io.Discard, r.conn)
	_ = r.conn.Close()
}

// TestE2EPublishContentRefusedKeepsTheSubscriber (MQ-P2-peer-50): a
// retained message whose User Property a broker forwarded although it is
// not well-formed UTF-8 is refused by an MQTT 5.0 subscriber on its own;
// the subscriber stays connected and the next message is delivered.
// Measured against EMQX 5.8, which forwards such properties.
func TestE2EPublishContentRefusedKeepsTheSubscriber(t *testing.T) {
	broker := brokerURL(t, envEMQX)
	addr := brokerHostPort(t, broker)
	topic := uniqueTopicPrefix(t) + "/content"

	pub := dialRawV5(t, addr)
	badUP := append(append([]byte{0x26}, rawStr("k")...), rawStr("\xC3\x28")...)
	pub.publish(t, topic, true, badUP, []byte("refused"))
	t.Cleanup(func() {
		clr := dialRawV5(t, addr)
		clr.publish(t, topic, true, nil, nil)
		clr.close()
	})
	time.Sleep(200 * time.Millisecond)

	c := connectClient(t, broker, mqtt.ProtocolV50)
	msgs := newMsgCollector(8)
	if _, err := c.Subscribe(context.Background(), topic, mqtt.QoS1, msgs.Handler); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	pub.publish(t, topic, false, nil, []byte("ok"))
	pub.close()

	m := msgs.Next(t, 5*time.Second)
	if string(m.Payload) != "ok" {
		t.Fatalf("first delivered payload = %q, want the well-formed message", m.Payload)
	}
	select {
	case <-c.ConnectionLost():
		t.Fatal("subscriber lost its connection over one refused message")
	default:
	}
	if !c.IsConnected() {
		t.Fatal("subscriber is not connected")
	}
}
