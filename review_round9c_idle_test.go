// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

// Review phase 4, run 3: guards for the two clauses of link.idleSince
// (MQ-P4-test-305), lifted from the run-3 probes.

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

// TestIdleGapThenSlowFrameIsNotAStall (MQ-P4-test-305): a small frame
// completes after the quota's last progress, the read loop goes idle on an
// empty buffer, and only then a large frame starts trickling in, slower than
// AckTimeout, before the PUBACK. Only the byte-count clause of idleSince
// keeps this from a stall verdict. Expected: no DISCONNECT.
func TestIdleGapThenSlowFrameIsNotAStall(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var sawDisconnect atomic.Bool
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		if _, err := protocol.ReadFrame(br, 1<<20); err != nil {
			return
		}
		_, _ = conn.Write([]byte{0x20, 0x06, 0x00, 0x00, 0x03, 0x21, 0x00, 0x01})
		first := make(chan uint16, 4)
		go func() {
			for {
				f, err := protocol.ReadFrame(br, 1<<20)
				if err != nil {
					return
				}
				switch f.PacketType() { //nolint:exhaustive // probe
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
		time.Sleep(50 * time.Millisecond) // the read loop is idle on an empty buffer
		var buf bytes.Buffer
		_ = (&protocol.PublishPacket{Version: protocol.V50, Topic: "big", Payload: make([]byte, 4500)}).Encode(&buf)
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
		time.Sleep(2 * time.Second)
	}()
	cfg := newIntegrationConfig("tcp://"+ln.Addr().String(), "r9c-3050")
	cfg.AckTimeout = 600 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	errA := make(chan error, 1)
	go func() { errA <- c.Publish(context.Background(), "t/a", []byte("a"), QoS1, false) }()
	time.Sleep(20 * time.Millisecond)
	errB := c.Publish(context.Background(), "t/b", []byte("b"), QoS1, false)
	<-errA
	time.Sleep(200 * time.Millisecond)
	if sawDisconnect.Load() || errors.Is(errB, ErrConnectionLost) {
		t.Fatalf("MQ-P4-test-305: B = %v; stall verdict while a frame that began after an idle gap was still arriving; want none", errB)
	}
}

// TestSilentWithholderIsNotJudged (MQ-P4-test-305): the documented
// half of the stall rule — a broker that sends nothing after the quota's
// last progress is not judged (AckTimeout doc). Only the frameAt clause of
// idleSince holds it. Expected: no DISCONNECT, the link stays up.
func TestSilentWithholderIsNotJudged(t *testing.T) {
	b := newMockBroker(t)
	one := uint16(1)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &one})
	cfg := newIntegrationConfig(b.URL(), "r9c-3051")
	cfg.AckTimeout = 200 * time.Millisecond
	c := NewTCPClient(cfg)
	c.pingInterval = time.Hour
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	b.DropNextPuback(1000)
	end := time.Now().Add(1200 * time.Millisecond)
	for time.Now().Before(end) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		_ = c.Publish(ctx, "s/x", []byte("v"), QoS1, false)
		cancel()
	}
	if b.DisconnectCount() != 0 || !c.IsConnected() {
		t.Fatalf("MQ-P4-test-305: a broker that sent nothing since the quota's last progress was judged stalled "+
			"(DISCONNECTs %d); want it not judged, as the AckTimeout doc says", b.DisconnectCount())
	}
}
