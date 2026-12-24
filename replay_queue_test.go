// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

// The replay queue of a resumed session, the ceiling of the send quota, and
// refused PUBLISHes that name an invalid alias or a known identifier.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// throttledRead reads from conn at about rate bytes per second.
func throttledRead(conn net.Conn, rate int) {
	buf := make([]byte, rate/20)
	for {
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestSlowReplayEventuallyConnects: a resumed session whose stored backlog
// takes longer than DialTimeout to cross the link (the broker reads, slowly)
// still connects, because the link is moving data. Cut at DialTimeout, every
// attempt would replay from the start and none would complete.
func TestSlowReplayEventuallyConnects(t *testing.T) {
	r := newSmallBufferBroker(t)
	connCh := r.serveConnack(connack50)
	cfg := newIntegrationConfig(r.url(), "slow-replay")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 300
	cfg.AckTimeout = 5 * time.Second
	cfg.DialTimeout = 500 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	conn := <-connCh
	go func() { _, _ = io.Copy(io.Discard, conn) }()
	big := bytes.Repeat([]byte{'x'}, 4<<20)
	if err := c.Publish(context.Background(), "big", big, QoS1, false); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("publish err = %v, want ErrAckTimeout", err)
	}
	_ = conn.Close()
	<-c.ConnectionLost()

	for attempt := range 3 {
		connCh = r.serveConnack(connack50Resumed)
		done := make(chan error, 1)
		go func() { done <- c.Connect(context.Background()) }()
		conn := <-connCh
		go throttledRead(conn, 2<<20) // 2 MiB/s: the 4 MiB frame takes ~2 s, DialTimeout 0.5 s
		err := <-done
		t.Logf("attempt %d: err=%v connected=%v stored=%d", attempt, err, c.IsConnected(), c.inflightPermits())
		if err == nil {
			_ = c.Disconnect(context.Background())
			_ = conn.Close()
			return
		}
		_ = conn.Close()
	}
	t.Fatal("no connect completed: the resumed session's replay is cut at DialTimeout on every attempt while the broker is reading")
}

// TestAckForQueuedEntryKeepsReceiveMaximum: an acknowledgement for a
// resumed-session entry still waiting in the replay queue (never re-sent on
// this connection) must not let more than Receive Maximum PUBLISHes be
// unacknowledged.
func TestAckForQueuedEntryKeepsReceiveMaximum(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "queued-ack")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 3600
	cfg.AckTimeout = 200 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	b.DropNextPuback(100)
	for i := range 3 {
		if err := c.Publish(context.Background(), "s/q1", []byte{byte(i)}, QoS1, false); !errors.Is(err, ErrAckTimeout) {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	rm := uint16(1)
	b.SetSessionPresent(true)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &rm})
	_ = c.Disconnect(context.Background())
	before := countPublished(b, "s/q1")
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	// Wait for the replay, then a marker the client writes after its replay,
	// instead of a fixed 100 ms window.
	if !lcPoll(2*time.Second, func() bool { return countPublished(b, "s/q1") > before }) {
		t.Fatal("the resumed session replayed nothing")
	}
	publishMarker(t, b, c)
	if n := countPublished(b, "s/q1") - before; n != 1 {
		t.Fatalf("replay sent %d, want 1", n)
	}
	// PUBACK (v5, reason 0) for identifier 3, which was not re-sent here.
	if err := b.InjectRawFrame([]byte{0x40, 0x02, 0x00, 0x03}); err != nil {
		t.Fatalf("inject: %v", err)
	}
	// Whatever the PUBACK made the read loop send is written once the read
	// loop has handled it, and recorded once a later marker is.
	readLoopBarrier(t, b, c)
	publishMarker(t, b, c)
	if n := countPublished(b, "s/q1") - before; n > int(rm) {
		t.Fatalf("%d PUBLISHes unacknowledged on a link whose Receive Maximum is %d", n, rm)
	}
}

// TestQuotaNeverExceedsItsCeiling: the send quota never grows past its
// ceiling, whatever is released into it (§4.9).
func TestQuotaNeverExceedsItsCeiling(t *testing.T) {
	q := newQuota(0)
	q.seed(2, 2, 0)
	gen := q.generation()
	for range 5 {
		q.releaseAt(gen)
	}
	if got := quotaAvail(q); got != 2 {
		t.Fatalf("avail = %d after five releases, want the ceiling 2", got)
	}
}

// TestRefusedPublishWithAnInvalidAliasStillCloses: a refused PUBLISH with an
// invalid Topic Alias still closes the connection with 0x94.
func TestRefusedPublishWithAnInvalidAliasStillCloses(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "alias-bad")
	cfg.TopicAliasMaximum = 2
	c, _ := connectedSubscriber(t, b, cfg)
	if err := b.InjectRawFrame(rawPublishV5(1, "test/a", 50, append([]byte{0x23, 0x00, 0x09}, userPropBytes("k", "\xC3\x28")...), nil)); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	select {
	case <-c.ConnectionLost():
	case <-time.After(2 * time.Second):
		t.Fatal("an alias above the maximum did not close the connection")
	}
	var rc protocol.ReasonCode
	if !lcPoll(2*time.Second, func() bool {
		var ok bool
		rc, ok = b.LastDisconnectReason()
		return ok
	}) || rc != protocol.TopicAliasInvalid {
		t.Fatalf("DISCONNECT reason = 0x%02X, want 0x94", byte(rc))
	}
}

// TestRefusedQoS2RetransmissionOfADeliveredMessageGetsSuccess: a refused QoS
// 2 PUBLISH whose identifier already has a dedup record (a retransmission of
// a message delivered before) gets the success PUBREC.
func TestRefusedQoS2RetransmissionOfADeliveredMessageGetsSuccess(t *testing.T) {
	b := newMockBroker(t)
	c, _ := connectedSubscriber(t, b, newIntegrationConfig(b.URL(), "q2-dup"))
	if err := c.store.Save(StoredMessage{ID: 60, Kind: StoredInboundID}); err != nil {
		t.Fatal(err)
	}
	if err := b.InjectRawFrame(rawPublishV5(2, "test/a", 60, userPropBytes("k", "\xC3\x28"), nil)); err != nil {
		t.Fatalf("InjectRawFrame: %v", err)
	}
	if rc, ok := pollAck(b, protocol.Pubrec, 60); !ok || rc != protocol.Success {
		t.Fatalf("PUBREC = (0x%02X, %v), want (0x00, true)", byte(rc), ok)
	}
}
