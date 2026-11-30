// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

// Review phase 4, run 2: MQ-P4-bound-201 and MQ-P4-test-280 regressions,
// lifted from the R and verifier probes (decision 50).

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// TestSlowInboundFrameIsNotAStall (MQ-P4-bound-201): a healthy broker
// whose PUBACK is queued behind a large inbound frame that takes longer than
// AckTimeout to arrive is judged to withhold permits: bytes arrive (the frame
// trickles in), no handler runs, so the stall rule closes the link with
// DISCONNECT 0x80 although the PUBACK follows the frame. The keep-alive
// watchdog treats the same bytes as liveness.
func TestSlowInboundFrameIsNotAStall(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var sawDisconnect atomic.Bool
	var pubackSent atomic.Int64
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		if _, err := protocol.ReadFrame(br, 1<<20); err != nil { // CONNECT
			return
		}
		_, _ = conn.Write([]byte{0x20, 0x06, 0x00, 0x00, 0x03, 0x21, 0x00, 0x01}) // CONNACK, RM 1
		first := make(chan uint16, 4)
		go func() {
			for {
				f, err := protocol.ReadFrame(br, 1<<20)
				if err != nil {
					return
				}
				switch f.PacketType() { //nolint:exhaustive // the mock answers only what the scenario needs
				case protocol.Publish:
					p, err := protocol.DecodePublish(protocol.V50, f.Header, f.Body)
					if err == nil && p.QoS == 1 {
						select {
						case first <- p.PacketID:
						default:
						}
					}
				case protocol.Disconnect:
					sawDisconnect.Store(true)
				}
			}
		}()
		id := <-first
		// A large QoS 0 PUBLISH trickled over ~900 ms, then the PUBACK.
		var buf bytes.Buffer
		big := &protocol.PublishPacket{Version: protocol.V50, Topic: "big", Payload: make([]byte, 4500)}
		_ = big.Encode(&buf)
		b := buf.Bytes()
		for len(b) > 0 {
			n := min(50, len(b))
			if _, err := conn.Write(b[:n]); err != nil {
				return
			}
			b = b[n:]
			time.Sleep(10 * time.Millisecond)
		}
		_, _ = conn.Write([]byte{0x40, 0x02, byte(id >> 8), byte(id)})
		pubackSent.Store(time.Now().UnixNano())
		time.Sleep(2 * time.Second)
	}()

	cfg := newIntegrationConfig("tcp://"+ln.Addr().String(), "r9c-201")
	cfg.AckTimeout = 600 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()

	errA := make(chan error, 1)
	go func() { errA <- c.Publish(context.Background(), "t/a", []byte("a"), QoS1, false) }()
	time.Sleep(20 * time.Millisecond) // A holds the only permit
	errB := c.Publish(context.Background(), "t/b", []byte("b"), QoS1, false)
	<-errA
	time.Sleep(200 * time.Millisecond)
	if sawDisconnect.Load() || errors.Is(errB, ErrConnectionLost) {
		t.Fatalf("MQ-P4-bound-201: B = %v; the client sent DISCONNECT (stall verdict) while the broker's PUBACK "+
			"was queued behind a slowly arriving inbound frame (PUBACK sent: %v); want no stall verdict while a frame is still arriving",
			errB, pubackSent.Load() != 0)
	}
}

// TestSlowInboundFrameDoesNotLoopReconnects (MQ-P4-bound-201, verifier):
// a broker that, like a real broker for an unacknowledged QoS 1 message of a
// persistent session, re-sends the same large inbound PUBLISH on every
// connection, trickled slower than AckTimeout before the PUBACK. Under a
// steady QoS 1 publish load with Receive Maximum 1, does the stall rule cut
// every connection mid-frame (the large message is never delivered, no
// client publish is acknowledged) — a reconnect livelock?
func TestSlowInboundFrameDoesNotLoopReconnects(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var conns, disconnects, bigAcked, pubacks atomic.Int64
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conns.Add(1)
			go func(conn net.Conn) {
				defer conn.Close()
				br := bufio.NewReader(conn)
				if _, err := protocol.ReadFrame(br, 1<<20); err != nil {
					return
				}
				_, _ = conn.Write([]byte{0x20, 0x06, 0x00, 0x00, 0x03, 0x21, 0x00, 0x01}) // CONNACK, RM 1
				ids := make(chan uint16, 64)
				go func() {
					for {
						f, err := protocol.ReadFrame(br, 1<<20)
						if err != nil {
							return
						}
						switch f.PacketType() { //nolint:exhaustive // the mock answers only what the scenario needs
						case protocol.Publish:
							p, err := protocol.DecodePublish(protocol.V50, f.Header, f.Body)
							if err == nil && p.QoS == 1 {
								ids <- p.PacketID
							}
						case protocol.Puback:
							if len(f.Body) >= 2 && f.Body[0] == 0 && f.Body[1] == 7 {
								bigAcked.Add(1)
							}
						case protocol.Disconnect:
							disconnects.Add(1)
						}
					}
				}()
				id := <-ids
				var buf bytes.Buffer
				big := &protocol.PublishPacket{Version: protocol.V50, Topic: "big", QoS: 1, PacketID: 7, Dup: conns.Load() > 1, Payload: make([]byte, 4500)}
				_ = big.Encode(&buf)
				b := buf.Bytes()
				for len(b) > 0 {
					n := min(50, len(b))
					if _, err := conn.Write(b[:n]); err != nil {
						return
					}
					b = b[n:]
					time.Sleep(10 * time.Millisecond)
				}
				for {
					if _, err := conn.Write([]byte{0x40, 0x02, byte(id >> 8), byte(id)}); err != nil {
						return
					}
					pubacks.Add(1)
					id = <-ids
				}
			}(conn)
		}
	}()

	cfg := newIntegrationConfig("tcp://"+ln.Addr().String(), "r9c-201-loop")
	cfg.AckTimeout = 600 * time.Millisecond
	c := NewTCPClient(cfg)
	lc := NewLifecycle(LifecycleConfig{InitialBackoff: 50 * time.Millisecond, MaxBackoff: 50 * time.Millisecond, FlapWindow: -1}, c)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := lc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lc.Stop(context.Background()) }()
	for range 3 {
		go func() {
			for ctx.Err() == nil {
				pctx, pc := context.WithTimeout(ctx, 2*time.Second)
				_ = c.Publish(pctx, "t/x", []byte("x"), QoS1, false)
				pc()
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}
	time.Sleep(5 * time.Second)
	t.Logf("connections=%d client DISCONNECTs=%d big PUBLISH acked=%d client PUBLISHes acked=%d",
		conns.Load(), disconnects.Load(), bigAcked.Load(), pubacks.Load())
	if conns.Load() > 2 && bigAcked.Load() == 0 {
		t.Fatalf("MQ-P4-bound-201: %d connections, each cut by the stall verdict mid-frame; the re-sent large message was never "+
			"delivered (want: a frame still arriving is not a stall, the message completes and the link stays up)", conns.Load())
	}
}

// TestSmallFrameThenSlowFrameIsNotAStall (MQ-P4-bound-201): a healthy broker
// whose PUBACK is queued behind a large inbound frame that takes longer than
// AckTimeout to arrive is judged to withhold permits: bytes arrive (the frame
// trickles in), no handler runs, so the stall rule closes the link with
// DISCONNECT 0x80 although the PUBACK follows the frame. The keep-alive
// watchdog treats the same bytes as liveness.
func TestSmallFrameThenSlowFrameIsNotAStall(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var sawDisconnect atomic.Bool
	var pubackSent atomic.Int64
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		if _, err := protocol.ReadFrame(br, 1<<20); err != nil { // CONNECT
			return
		}
		_, _ = conn.Write([]byte{0x20, 0x06, 0x00, 0x00, 0x03, 0x21, 0x00, 0x01}) // CONNACK, RM 1
		first := make(chan uint16, 4)
		go func() {
			for {
				f, err := protocol.ReadFrame(br, 1<<20)
				if err != nil {
					return
				}
				switch f.PacketType() { //nolint:exhaustive // the mock answers only what the scenario needs
				case protocol.Publish:
					p, err := protocol.DecodePublish(protocol.V50, f.Header, f.Body)
					if err == nil && p.QoS == 1 {
						select {
						case first <- p.PacketID:
						default:
						}
					}
				case protocol.Disconnect:
					sawDisconnect.Store(true)
				}
			}
		}()
		id := <-first
		time.Sleep(30 * time.Millisecond)
		var sb bytes.Buffer
		_ = (&protocol.PublishPacket{Version: protocol.V50, Topic: "small", Payload: []byte("s")}).Encode(&sb)
		_, _ = conn.Write(sb.Bytes())
		// A large QoS 0 PUBLISH trickled over ~900 ms, then the PUBACK.
		var buf bytes.Buffer
		big := &protocol.PublishPacket{Version: protocol.V50, Topic: "big", Payload: make([]byte, 4500)}
		_ = big.Encode(&buf)
		b := buf.Bytes()
		for len(b) > 0 {
			n := min(50, len(b))
			if _, err := conn.Write(b[:n]); err != nil {
				return
			}
			b = b[n:]
			time.Sleep(10 * time.Millisecond)
		}
		_, _ = conn.Write([]byte{0x40, 0x02, byte(id >> 8), byte(id)})
		pubackSent.Store(time.Now().UnixNano())
		time.Sleep(2 * time.Second)
	}()

	cfg := newIntegrationConfig("tcp://"+ln.Addr().String(), "r9c-201b")
	cfg.AckTimeout = 600 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()

	errA := make(chan error, 1)
	go func() { errA <- c.Publish(context.Background(), "t/a", []byte("a"), QoS1, false) }()
	time.Sleep(20 * time.Millisecond) // A holds the only permit
	errB := c.Publish(context.Background(), "t/b", []byte("b"), QoS1, false)
	<-errA
	time.Sleep(200 * time.Millisecond)
	if sawDisconnect.Load() || errors.Is(errB, ErrConnectionLost) {
		t.Fatalf("MQ-P4-bound-201: B = %v; the client sent DISCONNECT (stall verdict) while the broker's PUBACK "+
			"was queued behind a slowly arriving inbound frame (PUBACK sent: %v); want no stall verdict while a frame is still arriving",
			errB, pubackSent.Load() != 0)
	}
}
