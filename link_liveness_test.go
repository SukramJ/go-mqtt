// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

// Link liveness: bytes that keep arriving count for the PINGRESP watchdog,
// and the send-quota stall rule does not blame the broker for the client's
// own blocked read loop.

import (
	"bufio"
	"bytes"
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// rawBroker is a one-connection-at-a-time raw broker: the test owns the
// server side of the socket after the CONNACK.
type rawBroker struct {
	ln    net.Listener
	conns chan net.Conn
}

func newRawBroker(t *testing.T) *rawBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &rawBroker{ln: ln, conns: make(chan net.Conn, 4)}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			r.conns <- c
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return r
}

func (r *rawBroker) url() string { return "tcp://" + r.ln.Addr().String() }

// serveConnack accepts one connection, reads its CONNECT and answers with
// connack (a whole frame). The returned channel yields the socket.
func (r *rawBroker) serveConnack(t *testing.T, connack []byte) <-chan net.Conn {
	t.Helper()
	out := make(chan net.Conn, 1)
	go func() {
		var c net.Conn
		select {
		case c = <-r.conns:
		case <-time.After(5 * time.Second):
			close(out)
			return
		}
		br := bufio.NewReader(c)
		f, err := protocol.ReadFrame(br, 1<<20)
		if err != nil || f.PacketType() != protocol.Connect {
			_ = c.Close()
			close(out)
			return
		}
		_, _ = c.Write(connack)
		out <- &bufferedConn{Conn: c, br: br}
	}()
	return out
}

// bufferedConn keeps the bufio.Reader that read the CONNECT.
type bufferedConn struct {
	net.Conn
	br *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.br.Read(p) }

var connack311 = []byte{0x20, 0x02, 0x00, 0x00}

// tricklePublish sends one PUBLISH QoS 1 (id 7) of remaining length total with
// its body trickled in chunk-sized pieces every gap, as a broker on a slow
// link delivers a large message. PINGREQs arriving meanwhile are answered
// after the frame, as a real broker must (no interleaving inside a frame).
// It returns the identifiers of the PUBACKs the client sent.
func tricklePublish(t *testing.T, conn net.Conn, topic string, payload, chunk int, gap time.Duration) (pubacks <-chan uint16, done <-chan struct{}) {
	t.Helper()
	var mu sync.Mutex
	midFrame := false
	pending := 0
	acks := make(chan uint16, 16)
	fin := make(chan struct{})

	go func() { // reader: PINGREQ and PUBACK
		br := bufio.NewReader(conn)
		for {
			f, err := protocol.ReadFrame(br, 1<<20)
			if err != nil {
				return
			}
			switch f.PacketType() {
			case protocol.Pingreq:
				mu.Lock()
				if midFrame {
					pending++
				} else {
					_, _ = conn.Write([]byte{0xD0, 0x00})
				}
				mu.Unlock()
			case protocol.Puback:
				if len(f.Body) >= 2 {
					acks <- uint16(f.Body[0])<<8 | uint16(f.Body[1])
				}
			default:
			}
		}
	}()

	go func() { // writer: the trickled frame
		defer close(fin)
		var vh bytes.Buffer
		writeMockString(&vh, topic)
		writeMockU16(&vh, 7)
		remaining := vh.Len() + payload
		hdr := append([]byte{0x32}, encodeMockVarint(remaining)...)
		mu.Lock()
		midFrame = true
		_, _ = conn.Write(append(hdr, vh.Bytes()...))
		mu.Unlock()
		buf := bytes.Repeat([]byte{'x'}, chunk)
		for sent := 0; sent < payload; sent += chunk {
			n := min(chunk, payload-sent)
			time.Sleep(gap)
			mu.Lock()
			_, err := conn.Write(buf[:n])
			mu.Unlock()
			if err != nil {
				return
			}
		}
		mu.Lock()
		midFrame = false
		for ; pending > 0; pending-- {
			_, _ = conn.Write([]byte{0xD0, 0x00})
		}
		mu.Unlock()
	}()
	return acks, fin
}

// TestSlowFrameKeepsTheLinkAlive: a frame whose bytes keep arriving is
// liveness. A PUBLISH that takes longer than the PINGRESP watchdog window to
// arrive — skipped as oversized on MQTT 3.1.1, or within the limit — must not
// end a connection over which bytes are flowing; the broker's PINGRESPs queue
// behind the frame on the stream.
func TestSlowFrameKeepsTheLinkAlive(t *testing.T) {
	cases := []struct {
		name     string
		maxPkt   uint32
		payload  int
		chunk    int
		gap      time.Duration
		interval time.Duration
	}{
		// ~600 ms transfer against a 40 ms ping interval (watchdog ~120 ms).
		{"oversized skipped on 3.1.1", 1024, 60 * 1024, 1024, 10 * time.Millisecond, 40 * time.Millisecond},
		{"within the limit", 1 << 20, 60 * 1024, 1024, 10 * time.Millisecond, 40 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newRawBroker(t)
			connCh := r.serveConnack(t, connack311)
			cfg := newIntegrationConfig(r.url(), "slow")
			cfg.ProtocolVersion = ProtocolV311
			cfg.MaximumPacketSize = tc.maxPkt
			c := NewTCPClient(cfg)
			c.pingInterval = tc.interval
			mustConnect(t, c)
			defer func() { _ = c.Disconnect(context.Background()) }()
			conn := <-connCh
			if conn == nil {
				t.Fatal("no broker connection")
			}
			defer func() { _ = conn.Close() }()

			start := time.Now()
			acks, fin := tricklePublish(t, conn, "big", tc.payload, tc.chunk, tc.gap)
			select {
			case <-c.ConnectionLost():
				t.Fatalf("connection torn down after %v while the frame was still arriving "+
					"(ping interval %v): a flowing frame must count as liveness",
					time.Since(start).Round(time.Millisecond), tc.interval)
			case id := <-acks:
				if id != 7 {
					t.Fatalf("PUBACK %d, want 7", id)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("no PUBACK and no teardown")
			}
			<-fin
		})
	}
}

// TestBlockedHandlerIsNotAStalledQuota: while a message handler holds the
// read loop, acknowledgements the broker has already sent cannot be read. The
// send-quota stall detector must not read that as a broker that withholds
// acknowledgements and close a healthy connection with DISCONNECT 0x80.
func TestBlockedHandlerIsNotAStalledQuota(t *testing.T) {
	b := newMockBroker(t)
	one := uint16(1)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &one})
	cfg := newIntegrationConfig(b.URL(), "handler")
	cfg.AckTimeout = 200 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	if _, err := c.Subscribe(context.Background(), "cmd", QoS0, func(*Message) {
		once.Do(func() { close(entered) })
		<-release
	}); err != nil {
		t.Fatal(err)
	}
	if err := b.InjectPublish("cmd", []byte("x"), 0, false, nil); err != nil {
		t.Fatal(err)
	}
	<-entered

	// Publish A gets its PUBACK from the broker at once, but the read loop
	// is in the handler: A times out holding the only permit.
	errA := c.Publish(context.Background(), "t/a", []byte("a"), QoS1, false)
	// Publish B waits for that permit.
	errB := c.Publish(context.Background(), "t/b", []byte("b"), QoS1, false)
	close(release)
	t.Logf("A: %v; B: %v", errA, errB)

	// A QoS 1 round trip after the release: its PUBACK comes after every
	// frame the blocked read loop had pending, so a stall verdict on them has
	// been reached by then; then a marker so the mock has read any DISCONNECT
	// the client wrote before it.
	assertStillConnected(t, c)
	publishMarker(t, b, c)
	if rc, ok := b.LastDisconnectReason(); ok {
		t.Fatalf("client sent DISCONNECT 0x%02X to a broker that acknowledged everything; "+
			"the read loop was blocked in a handler, not the broker", byte(rc))
	}
	select {
	case <-c.ConnectionLost():
		t.Fatal("connection closed over a blocked handler (send quota judged stalled)")
	default:
	}
}

// TestFrameThatStopsArrivingStillTripsTheWatchdog is the other side: a peer
// that sends a frame header and then nothing keeps the read loop waiting
// inside the frame; no bytes arrive, so the watchdog still ends the
// connection.
func TestFrameThatStopsArrivingStillTripsTheWatchdog(t *testing.T) {
	r := newRawBroker(t)
	connCh := r.serveConnack(t, connack311)
	cfg := newIntegrationConfig(r.url(), "silent")
	cfg.ProtocolVersion = ProtocolV311
	c := NewTCPClient(cfg)
	c.pingInterval = 40 * time.Millisecond
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	conn := <-connCh
	if conn == nil {
		t.Fatal("no broker connection")
	}
	defer func() { _ = conn.Close() }()
	// PUBLISH QoS 0 header announcing 100 bytes, then silence.
	if _, err := conn.Write([]byte{0x30, 100, 0x00, 0x01, 'a'}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.ConnectionLost():
	case <-time.After(3 * time.Second):
		t.Fatal("a frame that stopped arriving did not trip the watchdog")
	}
}
