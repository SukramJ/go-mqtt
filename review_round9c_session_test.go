// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

// Review phase 4, run 1: session regressions lifted from the R probes
// (MQ-P4-sess-101, -sess-102, MQ-P2-sess-167); helpers carry r9c.

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// r9cCountAcks counts the acknowledgements of type t the mock received.
func r9cCountAcks(b *mockBroker, t protocol.PacketType) int {
	n := 0
	for _, a := range b.Acks() {
		if a.Type == t {
			n++
		}
	}
	return n
}

// MQ-P4-sess-101: on a resumed MQTT 5.0 session the stored PUBRELs are
// queued behind the new Receive Maximum like PUBLISHes. [MQTT-3.3.4-8]: the
// client MUST NOT delay any packet other than PUBLISH because of the quota,
// so every stored PUBREL goes out at once.
func TestReplayedPubrelsAreNotPacedByReceiveMaximum(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "r9c-pubrel-paced")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 3600
	cfg.AckTimeout = 200 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)

	b.DropNextPubcomp(100) // no PUBCOMP on either connection
	const stored = 2
	for i := range stored {
		if err := c.Publish(context.Background(), "s/q2", []byte{byte(i)}, QoS2, false); !errors.Is(err, ErrAckTimeout) {
			t.Fatalf("publish %d: err = %v, want ErrAckTimeout (PUBREL leg kept)", i, err)
		}
	}
	rm := uint16(1)
	b.SetSessionPresent(true)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &rm})
	_ = c.Disconnect(context.Background())
	before := r9cCountAcks(b, protocol.Pubrel)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	r8iMarker(t, b, c)
	if n := r9cCountAcks(b, protocol.Pubrel) - before; n != stored {
		t.Fatalf("resumed session re-sent %d of %d stored PUBRELs; [MQTT-3.3.4-8] forbids delaying a PUBREL for the send quota", n, stored)
	}
}

// MQ-P4-sess-102: a success PUBREC for a stored PUBLISH that is still
// queued for replay (never re-sent on this link) turns it into a PUBREL
// whose PUBCOMP then releases a permit the entry never held; the handoff
// puts one more PUBLISH on the wire than the Receive Maximum allows.
func TestPubrecForQueuedEntryDoesNotOvercommit(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "r9c-queued-pubrec")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 3600
	cfg.AckTimeout = 200 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	b.DropNextPubrec(100)
	for i := range 3 {
		if err := c.Publish(context.Background(), "s/q2", []byte{byte(i)}, QoS2, false); !errors.Is(err, ErrAckTimeout) {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	rm := uint16(1)
	b.SetSessionPresent(true)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &rm})
	_ = c.Disconnect(context.Background())
	before := r8iCountTopic(b, "s/q2")
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	r8iMarker(t, b, c)
	if n := r8iCountTopic(b, "s/q2") - before; n != 1 {
		t.Fatalf("replay sent %d, want 1", n)
	}
	// Success PUBREC (v5) for identifier 3, still queued on this link.
	if err := b.InjectRawFrame([]byte{0x50, 0x02, 0x00, 0x03}); err != nil {
		t.Fatalf("inject: %v", err)
	}
	r8iReadLoopBarrier(t, b, c)
	r8iMarker(t, b, c)
	if n := r8iCountTopic(b, "s/q2") - before; n > int(rm) {
		t.Fatalf("%d QoS 2 PUBLISHes unacknowledged on a link whose Receive Maximum is %d", n, rm)
	}
}

// r9cPubrelGateStore blocks the first Save of a StoredPubrel before it
// reaches the inner store.
type r9cPubrelGateStore struct {
	SessionStore
	entered chan struct{}
	gate    chan struct{}
	once    sync.Once
}

func (g *r9cPubrelGateStore) Save(m StoredMessage) error {
	if m.Kind == StoredPubrel {
		g.once.Do(func() {
			close(g.entered)
			<-g.gate
		})
	}
	return g.SessionStore.Save(m)
}

// MQ-P2-sess-167 (carried), MQ-P4-sess-103: the success-PUBREC rewrite
// runs under link.settleMu with a stop check, like settleOutbound. A read
// loop held in the store makes the teardown wait for it, so the rewrite
// lands before the teardown and the clean reconnect resets it away; it can
// never land in the new session's store.
func TestStalePubrecRewriteDoesNotReachTheNewSession(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "r9c-stale-pubrec")
	cfg.AckTimeout = time.Second
	c := NewTCPClient(cfg)
	gs := &r9cPubrelGateStore{SessionStore: c.store, entered: make(chan struct{}), gate: make(chan struct{})}
	c.store = gs
	mustConnect(t, c)

	done := make(chan error, 1)
	go func() { done <- c.Publish(context.Background(), "s/q2", []byte("x"), QoS2, false) }()
	select {
	case <-gs.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("read loop never reached the PUBREL save")
	}
	disconnected := make(chan struct{})
	go func() {
		_ = c.Disconnect(context.Background())
		close(disconnected)
	}()
	select {
	case <-disconnected:
		t.Fatal("the teardown completed while the read loop was inside the PUBREC rewrite")
	case <-time.After(100 * time.Millisecond):
	}
	close(gs.gate)
	<-disconnected
	<-done
	mustConnect(t, c) // clean start: the store is reset
	defer func() { _ = c.Disconnect(context.Background()) }()
	if c.storeContains(1, StoredPubrel) {
		t.Fatal("a StoredPubrel of the old link is in the new, reset session")
	}
}

// TestUnderLinkSkipsAStoppedLink (MQ-P4-sess-103, MQ-P2-sess-167): a store
// update for a link that is stopping does not run.
func TestUnderLinkSkipsAStoppedLink(t *testing.T) {
	c := NewTCPClient(TCPConfig{BrokerURL: "tcp://h", ClientID: "x"})
	l := r8iLink(t, c, nil, nil)
	ran := false
	if !c.underLink(l, func() { ran = true }) || !ran {
		t.Fatal("live link: the update did not run")
	}
	c.teardownLink(l, false)
	ran = false
	if c.underLink(l, func() { ran = true }) || ran {
		t.Fatal("MQ-P4-sess-103: an update ran for a link that is stopping")
	}
}

// r9cDeleteGateStore holds the first Delete of a StoredPublish until gate
// closes, after signalling entered.
type r9cDeleteGateStore struct {
	SessionStore
	entered chan struct{}
	gate    chan struct{}
	once    sync.Once
}

func (g *r9cDeleteGateStore) Delete(id uint16, kind StoredKind) error {
	if kind == StoredPublish {
		g.once.Do(func() {
			close(g.entered)
			<-g.gate
		})
	}
	return g.SessionStore.Delete(id, kind)
}

// TestPubrecDuringFailedWriteCleanupLeavesNoPhantomPubrel (MQ-P4-sess-204):
// a success PUBREC for a PUBLISH whose write failed before it reached the
// broker (above the Maximum Packet Size) does not leave a StoredPubrel
// behind once the Publish has dropped the entry and freed its identifier.
func TestPubrecDuringFailedWriteCleanupLeavesNoPhantomPubrel(t *testing.T) {
	b := newMockBroker(t)
	limit := uint32(64)
	b.SetConnackProperties(&protocol.Properties{MaximumPacketSize: &limit})
	c := NewTCPClient(newIntegrationConfig(b.URL(), "r9c-204"))
	gs := &r9cDeleteGateStore{SessionStore: c.store, entered: make(chan struct{}), gate: make(chan struct{})}
	c.store = gs
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()

	done := make(chan error, 1)
	b.DropNextPubcomp(1) // a phantom PUBREL must stay visible, not be completed away
	go func() { done <- c.Publish(context.Background(), "s/q2", make([]byte, 128), QoS2, false) }()
	select {
	case <-gs.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("the oversized Publish never reached its cleanup")
	}
	var raw bytes.Buffer
	if err := (&protocol.AckPacket{Version: protocol.V50, Type: protocol.Pubrec, PacketID: 1}).Encode(&raw); err != nil {
		t.Fatal(err)
	}
	if err := b.InjectRawFrame(raw.Bytes()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // the read loop reaches the PUBREC (it waits on the guard)
	close(gs.gate)
	if err := <-done; !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("Publish: %v, want ErrPacketTooLarge", err)
	}
	r8iMarker(t, b, c) // the PUBREC has been handled
	if c.storeContains(1, StoredPubrel) {
		t.Fatal("MQ-P4-sess-204: a PUBREC for a PUBLISH that never reached the broker left a StoredPubrel " +
			"whose identifier and permit were already freed")
	}
}

// TestFailedWriteCleanupTakesTheOwningLinksGuard (MQ-P4-sess-302): a
// Publish on a link torn down after its permit came from the reconnect's
// reseed cleans up under the guard of the link that owns that session, so it
// waits for that link's read loop.
func TestFailedWriteCleanupTakesTheOwningLinksGuard(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "r9c-302"))
	mustConnect(t, c)
	old := c.link.Load()
	c.teardownLink(old, false)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	cur := c.link.Load()
	cur.settleMu.Lock() // the new link's read loop inside underLink (handlePubrec)
	done := make(chan error, 1)
	go func() {
		pkt := &protocol.PublishPacket{Version: protocol.V50, Topic: "t", QoS: 2}
		done <- c.publishAcked(context.Background(), old, pkt)
	}()
	select {
	case err := <-done:
		cur.settleMu.Unlock()
		t.Fatalf("MQ-P4-sess-302: the failed-write cleanup (err %v) ran while the owning link's guard was held; "+
			"want it serialised with that guard", err)
	case <-time.After(300 * time.Millisecond):
		cur.settleMu.Unlock()
	}
	if err := <-done; !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("publish on the torn-down link: %v, want ErrConnectionLost", err)
	}
}
