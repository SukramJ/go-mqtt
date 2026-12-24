// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// What the public calls promise across a connection's end: the bounded wait
// for a send permit, contexts, the breaker during an outage, resubscribe and
// replay after a reconnect, clean and resumed sessions, and
// Lifecycle.ConnectWithRetry and its callbacks.

// TestSendPermitWaitIsBoundedAndRecovers: a QoS 1 Publish waits for a send
// permit at most AckTimeout and returns [ErrAckTimeout]; when no permit came
// back during the wait, the client closes the connection so the reconnect
// re-seeds the quota. That needs the read loop to have read during the wait;
// the PINGRESPs supply the bytes, as they do at the defaults (ping interval
// below AckTimeout).
func TestSendPermitWaitIsBoundedAndRecovers(t *testing.T) {
	b := newMockBroker(t)
	one := uint16(1)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &one})
	cfg := newIntegrationConfig(b.URL(), "p1-quota")
	cfg.AckTimeout = 150 * time.Millisecond
	c := NewTCPClient(cfg)
	c.pingInterval = 40 * time.Millisecond
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()

	b.DropNextPuback(1)
	if err := c.Publish(context.Background(), "t/a", []byte("1"), QoS1, false); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("first publish err = %v, want ErrAckTimeout", err)
	}

	start := time.Now()
	err := c.Publish(context.Background(), "t/b", []byte("2"), QoS1, false)
	if !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("second publish err = %v, want ErrAckTimeout", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("second publish took %v, want about AckTimeout", d)
	}

	select {
	case <-c.ConnectionLost():
	case <-time.After(2 * time.Second):
		t.Fatal("a stalled send quota did not close the connection")
	}
	mustConnect(t, c)
	if err := c.Publish(context.Background(), "t/c", []byte("3"), QoS1, false); err != nil {
		t.Fatalf("publish after reconnect: %v", err)
	}
}

// TestBusySendQuotaDoesNotCloseTheConnection: a permit wait that times out
// while permits do come back (the quota is busy, not stalled) returns
// ErrAckTimeout but leaves the connection up.
func TestBusySendQuotaDoesNotCloseTheConnection(t *testing.T) {
	q := newQuota(1)
	gen, err := q.acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		q.releaseAt(gen)
		// Take it straight back, so the waiter below still finds none.
		_, _ = q.acquire(context.Background())
	}()
	_, stalled, err := q.acquireWithin(context.Background(), 200*time.Millisecond)
	if err == nil {
		// The waiter won the race for the released permit: nothing to judge.
		t.Skip("waiter took the released permit")
	}
	if !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("err = %v, want ErrAckTimeout", err)
	}
	if stalled.stalled {
		t.Fatal("a quota that released a permit during the wait was reported stalled")
	}
}

// TestStalledSendQuotaIsReported: no release, reset or fail during the
// whole wait → stalled.
func TestStalledSendQuotaIsReported(t *testing.T) {
	q := newQuota(0)
	_, stalled, err := q.acquireWithin(context.Background(), 30*time.Millisecond)
	if !errors.Is(err, ErrAckTimeout) || !stalled.stalled {
		t.Fatalf("err = %v, stalled = %v; want ErrAckTimeout, true", err, stalled)
	}
}

// saveGatedStore holds the first Save open after the inner store has
// recorded the entry, so a test can act while the entry is visible but the
// Publish goroutine has not returned from Save.
type saveGatedStore struct {
	SessionStore
	saved chan struct{}
	gate  chan struct{}
	once  sync.Once
}

func (g *saveGatedStore) Save(m StoredMessage) error {
	err := g.SessionStore.Save(m)
	g.once.Do(func() {
		close(g.saved)
		<-g.gate
	})
	return err
}

// TestEarlyAckDoesNotStrandPublish: an acknowledgement for the identifier
// that arrives while Save is still running must resolve the Publish, not
// leave it waiting out AckTimeout for an exchange already completed.
func TestEarlyAckDoesNotStrandPublish(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "p1-early-ack")
	cfg.AckTimeout = time.Second
	c := NewTCPClient(cfg)
	gs := &saveGatedStore{SessionStore: c.store, saved: make(chan struct{}), gate: make(chan struct{})}
	c.store = gs
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()

	done := make(chan error, 1)
	go func() { done <- c.Publish(context.Background(), "t/early", []byte("x"), QoS1, false) }()
	<-gs.saved
	injectAck(t, b, protocol.Puback, 1)
	// Let the read loop process the injected PUBACK before Save returns.
	if !lcPoll(time.Second, func() bool { return !c.storeContains(1, StoredPublish) }) {
		t.Fatal("injected PUBACK was not processed")
	}
	close(gs.gate)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Publish err = %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Publish stranded")
	}
}

// TestDoneContextWritesNothing: a ctx that is done before the call returns
// its error and puts no packet on the wire.
func TestDoneContextWritesNothing(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "p1-done-ctx"))
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	pubBefore, subBefore := len(b.Published()), b.SubscribeCount()
	for _, qos := range []QoS{QoS0, QoS1, QoS2} {
		if err := c.Publish(ctx, "t/x", []byte("p"), qos, false); !errors.Is(err, context.Canceled) {
			t.Fatalf("Publish QoS %d err = %v, want context.Canceled", qos, err)
		}
	}
	if _, err := c.Subscribe(ctx, "cmd/#", QoS1, func(*Message) {}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Subscribe err = %v, want context.Canceled", err)
	}
	if _, ok := c.snapshotSubscription("cmd/#"); ok {
		t.Fatal("Subscribe with a done ctx registered a handler")
	}
	if err := c.Unsubscribe(ctx, "cmd/#"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Unsubscribe err = %v, want context.Canceled", err)
	}
	// A QoS 1 round trip orders the check after anything the calls above
	// could have written.
	if err := c.Publish(context.Background(), "t/sync", nil, QoS1, false); err != nil {
		t.Fatal(err)
	}
	if got := len(b.Published()) - pubBefore; got != 1 {
		t.Fatalf("broker saw %d PUBLISH frames, want 1 (the sync publish)", got)
	}
	if b.SubscribeCount() != subBefore {
		t.Fatal("a SUBSCRIBE was written for a done ctx")
	}
}

// TestNonPositiveTimeoutsSelectDefaults: a negative timeout counts as unset.
func TestNonPositiveTimeoutsSelectDefaults(t *testing.T) {
	c := NewTCPClient(TCPConfig{BrokerURL: "tcp://127.0.0.1:1", AckTimeout: -time.Second, DialTimeout: -time.Second})
	if c.cfg.AckTimeout != defaultAckTimeout || c.cfg.DialTimeout != defaultDialTimeout {
		t.Fatalf("AckTimeout %v DialTimeout %v, want the defaults", c.cfg.AckTimeout, c.cfg.DialTimeout)
	}
}

// TestUnsubscribeWhileDisconnectedIsNotReplayed: the caller's Unsubscribe
// fails with ErrNotConnected, but the registration is gone, so the reconnect
// does not subscribe the filter again.
func TestUnsubscribeWhileDisconnectedIsNotReplayed(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "p1-unsub-down"))
	mustConnect(t, c)
	ctx := context.Background()
	if _, err := c.Subscribe(ctx, "sweep/#", QoS0, func(*Message) {}); err != nil {
		t.Fatal(err)
	}
	b.InjectTCPReset()
	if !lcPoll(2*time.Second, func() bool { return !c.IsConnected() }) {
		t.Fatal("never saw the drop")
	}
	if err := c.Unsubscribe(ctx, "sweep/#"); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("Unsubscribe err = %v, want ErrNotConnected", err)
	}
	before := b.SubscribeCount()
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(ctx) }()
	// A QoS 1 round trip orders the check after the resubscribe replay.
	if err := c.Publish(ctx, "t/sync", nil, QoS1, false); err != nil {
		t.Fatal(err)
	}
	if b.SubscribeCount() != before {
		t.Fatal("the filter the caller unsubscribed was subscribed again on reconnect")
	}
}

// TestBreakerRidesOutAnOutage: publishes refused with ErrNotConnected during
// an outage do not open the circuit, so the first publish after the reconnect
// goes through.
func TestBreakerRidesOutAnOutage(t *testing.T) {
	fp := &settablePublisher{}
	b := NewBreaker(fp, BreakerConfig{FailureThreshold: 2, RecoveryTimeout: time.Hour})
	fp.set(ErrNotConnected)
	for range 10 {
		if err := b.Publish(context.Background(), "t", nil, QoS1, false); !errors.Is(err, ErrNotConnected) {
			t.Fatalf("err = %v, want ErrNotConnected", err)
		}
	}
	fp.set(nil)
	if err := b.Publish(context.Background(), "t", nil, QoS1, false); err != nil {
		t.Fatalf("first publish after the outage: %v", err)
	}
	if b.State() != BreakerClosed {
		t.Fatalf("state = %s, want closed", b.State())
	}
}

// TestBreakerReset closes an open circuit, reports the transition and
// retires failures booked before it.
func TestBreakerReset(t *testing.T) {
	fp := &settablePublisher{}
	var mu sync.Mutex
	var seen []BreakerState
	b := NewBreaker(fp, BreakerConfig{FailureThreshold: 1, RecoveryTimeout: time.Hour, OnStateChange: func(_, to BreakerState) {
		mu.Lock()
		seen = append(seen, to)
		mu.Unlock()
	}})
	fp.set(ErrAckTimeout)
	_ = b.Publish(context.Background(), "t", nil, QoS1, false)
	if b.State() != BreakerOpen {
		t.Fatalf("state = %s, want open", b.State())
	}
	b.Reset()
	if b.State() != BreakerClosed {
		t.Fatalf("state after Reset = %s, want closed", b.State())
	}
	mu.Lock()
	got := append([]BreakerState(nil), seen...)
	mu.Unlock()
	if len(got) != 2 || got[1] != BreakerClosed {
		t.Fatalf("transitions = %v, want [open closed]", got)
	}
	// Reset on a closed breaker retires a publish admitted before it: its
	// failure, booked after the reset, does not count.
	gate := make(chan struct{})
	entered := make(chan struct{})
	slow := errPublisherFunc(func() error { close(entered); <-gate; return ErrAckTimeout })
	b2 := NewBreaker(slow, BreakerConfig{FailureThreshold: 1, RecoveryTimeout: time.Hour})
	done := make(chan struct{})
	go func() { _ = b2.Publish(context.Background(), "t", nil, QoS1, false); close(done) }()
	<-entered
	b2.Reset()
	close(gate)
	<-done
	if b2.State() != BreakerClosed {
		t.Fatal("a publish admitted before Reset still counted")
	}
}

type errPublisherFunc func() error

func (f errPublisherFunc) Publish(context.Context, string, []byte, QoS, bool, ...PublishOption) error {
	return f()
}

type settablePublisher struct {
	mu  sync.Mutex
	err error
}

func (p *settablePublisher) set(err error) { p.mu.Lock(); p.err = err; p.mu.Unlock() }

func (p *settablePublisher) Publish(context.Context, string, []byte, QoS, bool, ...PublishOption) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

// TestRejectedResubscribeReachesTheCaller: a SUBACK failure for a replayed
// subscription is handed to OnResubscribeError with a *ReasonError; the
// registration stays and the link stays up.
func TestRejectedResubscribeReachesTheCaller(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "p1-resub-reject")
	type report struct {
		filter string
		err    error
	}
	reports := make(chan report, 4)
	cfg.OnResubscribeError = func(filter string, err error) { reports <- report{filter, err} }
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	ctx := context.Background()
	if _, err := c.Subscribe(ctx, "cmd/#", QoS1, func(*Message) {}); err != nil {
		t.Fatal(err)
	}
	b.InjectTCPReset()
	if !lcPoll(2*time.Second, func() bool { return !c.IsConnected() }) {
		t.Fatal("never saw the drop")
	}
	b.RejectSubscribe(byte(protocol.NotAuthorized))
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(ctx) }()
	select {
	case r := <-reports:
		var re *ReasonError
		if r.filter != "cmd/#" || !errors.As(r.err, &re) || re.Code != protocol.NotAuthorized {
			t.Fatalf("report = %q %v, want cmd/# with ReasonError 0x87", r.filter, r.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnResubscribeError was not called")
	}
	if _, ok := c.snapshotSubscription("cmd/#"); !ok || !c.IsConnected() {
		t.Fatal("the registration or the link did not survive the rejection")
	}
}

// TestReplaySkipsSubscriptionTheBrokerCannotCarry: after a reconnect to a
// broker that advertises Subscription Identifier Available = 0, a
// subscription with an identifier is not sent (it would cost the link a
// DISCONNECT 0xA1), the caller is told, and a new Subscribe with an
// identifier is refused locally.
func TestReplaySkipsSubscriptionTheBrokerCannotCarry(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "p1-subid-unavailable")
	reports := make(chan error, 4)
	cfg.OnResubscribeError = func(_ string, err error) { reports <- err }
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	ctx := context.Background()
	if _, err := c.Subscribe(ctx, "a/#", QoS0, func(*Message) {}, WithSubscriptionID(7)); err != nil {
		t.Fatal(err)
	}
	b.InjectTCPReset()
	if !lcPoll(2*time.Second, func() bool { return !c.IsConnected() }) {
		t.Fatal("never saw the drop")
	}
	zero := byte(0)
	b.SetConnackProperties(&protocol.Properties{SubIDAvailable: &zero, WildcardSubAvailable: &zero})
	before := b.SubscribeCount()
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(ctx) }()
	select {
	case err := <-reports:
		if !errors.Is(err, protocol.ErrProtocolViolation) {
			t.Fatalf("report err = %v, want ErrProtocolViolation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnResubscribeError was not called")
	}
	if err := c.Publish(ctx, "t/sync", nil, QoS1, false); err != nil {
		t.Fatal(err)
	}
	if b.SubscribeCount() != before {
		t.Fatal("a SUBSCRIBE the broker advertised it cannot take was sent")
	}
	res, _ := c.ConnectResult()
	if res.SubscriptionIDAvailable || res.WildcardSubAvailable || !res.SharedSubAvailable {
		t.Fatalf("ConnectResult flags = %+v", res)
	}
	if _, err := c.Subscribe(ctx, "b/#", QoS0, func(*Message) {}); !errors.Is(err, protocol.ErrProtocolViolation) {
		t.Fatalf("wildcard Subscribe err = %v, want ErrProtocolViolation", err)
	}
	if _, err := c.Subscribe(ctx, "b/c", QoS0, func(*Message) {}, WithSubscriptionID(8)); !errors.Is(err, protocol.ErrProtocolViolation) {
		t.Fatalf("identifier Subscribe err = %v, want ErrProtocolViolation", err)
	}
	if _, err := c.Subscribe(ctx, "b/c", QoS0, func(*Message) {}); err != nil {
		t.Fatalf("plain Subscribe: %v", err)
	}
}

// TestFailedResubscribeRestoresTheIdentifier: a failed re-Subscribe with a
// new identifier rolls the registration back completely, so stamped
// deliveries for the live identifier still arrive.
func TestFailedResubscribeRestoresTheIdentifier(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "p1-subid-rollback"))
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	ctx := context.Background()
	got := make(chan struct{}, 1)
	if _, err := c.Subscribe(ctx, "a/#", QoS0, func(*Message) { got <- struct{}{} }, WithSubscriptionID(1)); err != nil {
		t.Fatal(err)
	}
	b.RejectSubscribe(byte(protocol.NotAuthorized))
	if _, err := c.Subscribe(ctx, "a/#", QoS0, func(*Message) {}, WithSubscriptionID(2)); err == nil {
		t.Fatal("second Subscribe succeeded against a rejecting broker")
	}
	if err := b.InjectPublish("a/x", []byte("v"), 0, false, &protocol.Properties{SubscriptionIdentifiers: []uint32{1}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("a delivery stamped with the live identifier was dropped after the rollback")
	}
}

// TestFirstConnectStartsClean: the first connect of a client sends Clean
// Start 1 even with CleanStart=false, so a broker's Session Present = 1 is
// refused; once connected, a reconnect asks to resume. With an MQTT 5.0
// Session Expiry of 0 there is nothing to resume and every connect starts
// clean.
func TestFirstConnectStartsClean(t *testing.T) {
	for _, exp := range []uint32{3600, 0} {
		b := newMockBroker(t)
		cfg := newIntegrationConfig(b.URL(), "p1-first-clean")
		cfg.CleanStart = false
		cfg.SessionExpirySeconds = exp
		c := NewTCPClient(cfg)

		b.SetSessionPresent(true)
		if err := c.Connect(context.Background()); !errors.Is(err, protocol.ErrProtocolViolation) {
			t.Fatalf("expiry %d: Connect err = %v, want the Session Present refusal", exp, err)
		}
		if !b.CleanStart() {
			t.Fatalf("expiry %d: first CONNECT carried Clean Start 0", exp)
		}
		b.SetSessionPresent(false)
		mustConnect(t, c)
		_ = c.Disconnect(context.Background())
		b.SetSessionPresent(exp != 0)
		mustConnect(t, c)
		if want := exp == 0; b.CleanStart() != want {
			t.Fatalf("expiry %d: reconnect Clean Start = %v, want %v", exp, b.CleanStart(), want)
		}
		_ = c.Disconnect(context.Background())
	}
}

// TestEmptyClientIDAlwaysStartsClean: a client with an empty ClientID and no
// Assigned Client Identifier — every MQTT 3.1.1 client — has no identity to
// resume under, so every connect starts clean ([MQTT-3.1.3-7] on 3.1.1)
// instead of failing.
func TestEmptyClientIDAlwaysStartsClean(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "")
	cfg.ProtocolVersion = ProtocolV311
	cfg.CleanStart = false
	c := NewTCPClient(cfg)
	for range 2 {
		mustConnect(t, c)
		if !b.CleanStart() {
			t.Fatal("a 3.1.1 connect with an empty ClientID sent Clean Session 0")
		}
		_ = c.Disconnect(context.Background())
	}
}

// TestReplayDropDoesNotOverCreditTheQuota: with more messages in flight than
// the resumed session's Receive Maximum, dropping an uncarriable one must not
// hand the quota a permit it never had.
func TestReplayDropDoesNotOverCreditTheQuota(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "p1-replay-quota")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 3600
	c := NewTCPClient(cfg)
	c.established = true
	big := &protocol.PublishPacket{Version: protocol.V50, Topic: "big", QoS: 1, PacketID: 1, Payload: make([]byte, 400)}
	small := &protocol.PublishPacket{Version: protocol.V50, Topic: "s", QoS: 1, PacketID: 2}
	for _, p := range []*protocol.PublishPacket{big, small} {
		if err := c.store.Save(StoredMessage{ID: p.PacketID, Kind: StoredPublish, Publish: p}); err != nil {
			t.Fatal(err)
		}
	}
	b.DropNextPuback(1) // the small one stays in flight after the replay
	rm, mps := uint16(1), uint32(200)
	b.SetSessionPresent(true)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &rm, MaximumPacketSize: &mps})
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	if c.storeContains(1, StoredPublish) {
		t.Fatal("the oversized entry was kept")
	}
	if got := quotaAvail(c.quota); got != 0 {
		t.Fatalf("quota avail = %d, want 0 (Receive Maximum 1, one message in flight)", got)
	}
}

// TestAckOfTheWrongQoSIsAProtocolError: a PUBACK for a QoS 2 PUBLISH does not
// complete it as delivered.
func TestAckOfTheWrongQoSIsAProtocolError(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "p1-ack-qos"))
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()

	b.DropNextPubrec(1)
	errCh := make(chan error, 1)
	go func() { errCh <- c.Publish(context.Background(), "s/q2", []byte("x"), QoS2, false) }()
	if !lcPoll(time.Second, func() bool { return len(b.Published()) >= 1 }) {
		t.Fatal("PUBLISH never reached the broker")
	}
	injectAck(t, b, protocol.Puback, b.Published()[0].PacketID)
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("a QoS 2 Publish completed on a PUBACK")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Publish did not return")
	}
	select {
	case <-c.ConnectionLost():
	case <-time.After(2 * time.Second):
		t.Fatal("the connection survived a PUBACK for a QoS 2 PUBLISH")
	}
}

// TestReplayDropsWhatTheNewSessionCannotCarry: a stored PUBLISH larger than
// the resumed session's Maximum Packet Size is dropped, with its identifier
// and send permit, instead of being kept unsent across every reconnect.
func TestReplayDropsWhatTheNewSessionCannotCarry(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "p1-replay-drop")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 3600
	cfg.AckTimeout = 200 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)

	b.DropNextPuback(1)
	if err := c.Publish(context.Background(), "s/big", make([]byte, 400), QoS1, false); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("Publish err = %v, want ErrAckTimeout", err)
	}
	rm, mps := uint16(10), uint32(200)
	b.SetSessionPresent(true)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &rm, MaximumPacketSize: &mps})
	_ = c.Disconnect(context.Background())
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	if c.storeContains(1, StoredPublish) {
		t.Fatal("the oversized stored PUBLISH was kept")
	}
	if got := quotaAvail(c.quota); got != int(rm) {
		t.Fatalf("quota avail = %d, want %d", got, rm)
	}
}

// TestTinyBrokerPacketSizeIsRefused: a Maximum Packet Size too small to work
// with fails Connect.
func TestTinyBrokerPacketSizeIsRefused(t *testing.T) {
	for _, size := range []uint32{1, minBrokerPacketSize - 1} {
		ack := &protocol.ConnackPacket{Properties: &protocol.Properties{MaximumPacketSize: &size}}
		if err := validateConnackLimits(protocol.V50, ack); !errors.Is(err, protocol.ErrProtocolViolation) {
			t.Fatalf("size %d: err = %v, want ErrProtocolViolation", size, err)
		}
	}
	size := uint32(minBrokerPacketSize)
	if err := validateConnackLimits(protocol.V50, &protocol.ConnackPacket{Properties: &protocol.Properties{MaximumPacketSize: &size}}); err != nil {
		t.Fatalf("size %d refused: %v", size, err)
	}
}

// TestKeepAliveIsClampedToTheCONNECTField: the CONNECT Keep Alive is a
// two-byte number of seconds.
func TestKeepAliveIsClampedToTheCONNECTField(t *testing.T) {
	c := NewTCPClient(TCPConfig{BrokerURL: "tcp://127.0.0.1:1", KeepAlive: 100 * time.Hour})
	if c.cfg.KeepAlive != keepAliveCeiling {
		t.Fatalf("KeepAlive = %v, want %v", c.cfg.KeepAlive, keepAliveCeiling)
	}
}

// TestResumableConnectReusesTheAssignedClientID: a client configured without
// a ClientID resumes under the identifier the broker assigned, and a clean
// connect still sends none.
func TestResumableConnectReusesTheAssignedClientID(t *testing.T) {
	c := NewTCPClient(TCPConfig{BrokerURL: "tcp://127.0.0.1:1", SessionExpirySeconds: 3600})
	c.established, c.assignedID = true, "auto-1"
	if got := c.buildConnectPacket().ClientID; got != "auto-1" {
		t.Fatalf("resumable CONNECT ClientID = %q, want the assigned one", got)
	}
	c.cfg.CleanStart = true
	if got := c.buildConnectPacket().ClientID; got != "" {
		t.Fatalf("clean CONNECT ClientID = %q, want empty", got)
	}
}

// failFirstConnector is a Connector that fails its first failFirst connects
// and can signal a connection loss.
type failFirstConnector struct {
	failFirst int32
	failErr   error
	calls     atomic.Int32
	connected atomic.Bool
	lost      chan struct{}
}

func (g *failFirstConnector) Connect(context.Context) error {
	n := g.calls.Add(1)
	if g.connected.Load() {
		return ErrAlreadyConnected
	}
	if n <= g.failFirst {
		if g.failErr != nil {
			return g.failErr
		}
		return errors.New("dial refused")
	}
	g.connected.Store(true)
	return nil
}

func (g *failFirstConnector) Disconnect(context.Context) error { g.connected.Store(false); return nil }

func (g *failFirstConnector) ConnectionLost() <-chan struct{} { return g.lost }

// TestConnectWithRetryGivesUpOnPermanentErrors: an error no further attempt
// can cure ends the retries.
func TestConnectWithRetryGivesUpOnPermanentErrors(t *testing.T) {
	conn := &failFirstConnector{}
	lc := NewLifecycle(LifecycleConfig{FlapWindow: -1}, conn)
	if err := lc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lc.Stop(context.Background()) }()
	err := ConnectWithRetry(context.Background(), lc, RetryConfig{InitialBackoff: time.Millisecond})
	if !errors.Is(err, ErrLifecycleStarted) || !strings.Contains(err.Error(), "after 1 attempts") {
		t.Fatalf("err = %v, want ErrLifecycleStarted after 1 attempt", err)
	}

	for _, perm := range []error{ErrBadBrokerURL, ErrInvalidConfig} {
		c := &failFirstConnector{failFirst: 100, failErr: fmt.Errorf("x: %w", perm)}
		err := ConnectWithRetry(context.Background(), NewLifecycle(LifecycleConfig{FlapWindow: -1}, c),
			RetryConfig{InitialBackoff: time.Millisecond})
		if !errors.Is(err, perm) || c.calls.Load() != 1 {
			t.Fatalf("%v: err = %v after %d connects, want one attempt", perm, err, c.calls.Load())
		}
	}

	// A bad URL from a real client is one of them.
	c := NewTCPClient(TCPConfig{BrokerURL: "ws://example.invalid"})
	err = ConnectWithRetry(context.Background(), NewLifecycle(LifecycleConfig{FlapWindow: -1}, c),
		RetryConfig{InitialBackoff: time.Millisecond})
	if !errors.Is(err, ErrBadBrokerURL) {
		t.Fatalf("bad URL: err = %v, want ErrBadBrokerURL", err)
	}
}

// TestStopEndsConnectWithRetry: a Stop while ConnectWithRetry waits between
// attempts ends it with ErrLifecycleStopped; the lifecycle stays down.
func TestStopEndsConnectWithRetry(t *testing.T) {
	conn := &failFirstConnector{failFirst: 1}
	lc := NewLifecycle(LifecycleConfig{FlapWindow: -1}, conn)
	done := make(chan error, 1)
	go func() {
		done <- ConnectWithRetry(context.Background(), lc, RetryConfig{InitialBackoff: 200 * time.Millisecond})
	}()
	if !lcPoll(time.Second, func() bool { return conn.calls.Load() >= 1 }) {
		t.Fatal("no first attempt")
	}
	if err := lc.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ErrLifecycleStopped) {
		t.Fatalf("err = %v, want ErrLifecycleStopped", err)
	}
	if conn.connected.Load() {
		t.Fatal("the lifecycle connected after Stop returned")
	}
}

// TestLifecycleReportsDropsAndFailedReconnects: OnDisconnect and
// OnConnectError fire for a drop and for a failed reconnect.
func TestLifecycleReportsDropsAndFailedReconnects(t *testing.T) {
	conn := &failFirstConnector{lost: make(chan struct{}, 1)}
	connErrs := make(chan error, 4)
	lc := NewLifecycle(LifecycleConfig{
		FlapWindow: -1, InitialBackoff: 10 * time.Millisecond, MaxBackoff: 20 * time.Millisecond,
		OnConnectError: func(err error) { connErrs <- err },
	}, conn)
	drops := make(chan struct{}, 4)
	lc.OnDisconnect(func(context.Context) { drops <- struct{}{} })
	if err := lc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lc.Stop(context.Background()) }()

	conn.connected.Store(false)
	conn.failFirst = conn.calls.Load() + 1 // the next reconnect fails once
	conn.lost <- struct{}{}
	select {
	case <-drops:
	case <-time.After(2 * time.Second):
		t.Fatal("OnDisconnect was not called")
	}
	select {
	case err := <-connErrs:
		if err == nil || errors.Is(err, ErrAlreadyConnected) {
			t.Fatalf("OnConnectError got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnectError was not called")
	}
	if !lcPoll(2*time.Second, conn.connected.Load) {
		t.Fatal("never reconnected")
	}
}

// TestDisconnectFromHandlerReleasesConnect: a handler's Disconnect with a
// bounded ctx returns that ctx's error (it cannot wait for its own
// goroutine), and Connect is not blocked meanwhile.
func TestDisconnectFromHandlerReleasesConnect(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "p1-disc-handler"))
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()

	release := make(chan struct{})
	done := make(chan error, 1)
	if _, err := c.Subscribe(context.Background(), "cmd/#", QoS0, func(*Message) {
		ctx, cancel := context.WithCancel(context.Background())
		go func() { <-release; cancel() }()
		done <- c.Disconnect(ctx)
	}); err != nil {
		t.Fatal(err)
	}
	if err := b.InjectPublish("cmd/stop", []byte("x"), 0, false, nil); err != nil {
		t.Fatal(err)
	}
	if !lcPoll(2*time.Second, func() bool { return !c.IsConnected() }) {
		t.Fatal("the handler's Disconnect did not tear the link down")
	}
	// connMu is free while the handler's Disconnect waits.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect while a handler's Disconnect waits: %v", err)
	}
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler Disconnect err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the handler's Disconnect did not return when its ctx ended")
	}
}

// TestReservedPacketTypeOn311: packet type 15 does not exist in MQTT 3.1.1
// and ends the connection.
func TestReservedPacketTypeOn311(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "p1-type15")
	cfg.ProtocolVersion = ProtocolV311
	var logs bytes.Buffer
	var logMu sync.Mutex
	cfg.Logger = slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		logMu.Lock()
		defer logMu.Unlock()
		return logs.Write(p)
	}), nil))
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	if err := b.InjectRawFrame([]byte{0xF0, 0x00}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.ConnectionLost():
	case <-time.After(2 * time.Second):
		t.Fatal("a 3.1.1 link survived packet type 15")
	}
	logMu.Lock()
	defer logMu.Unlock()
	if !strings.Contains(logs.String(), "mqtt.tcp.reserved_packet_type") {
		t.Fatalf("type 15 on 3.1.1 was not reported as a reserved packet type:\n%s", logs.String())
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// TestUnsubscribeTimeoutDropsTheRegistration: an UNSUBSCRIBE whose UNSUBACK
// never comes returns ErrAckTimeout, and the filter is not subscribed again
// on the next reconnect.
func TestUnsubscribeTimeoutDropsTheRegistration(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "p1-unsub-timeout")
	cfg.AckTimeout = 150 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	ctx := context.Background()
	if _, err := c.Subscribe(ctx, "sweep/#", QoS0, func(*Message) {}); err != nil {
		t.Fatal(err)
	}
	b.DropNextUnsuback(1)
	if err := c.Unsubscribe(ctx, "sweep/#"); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("Unsubscribe err = %v, want ErrAckTimeout", err)
	}
	if _, ok := c.snapshotSubscription("sweep/#"); ok {
		t.Fatal("the registration survived the timed-out Unsubscribe")
	}
	_ = c.Disconnect(ctx)
}
