// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

// Review phase 4, run 1: the coordinator's regression tests. Helpers carry
// the r9c prefix (the implementer's carry r9i).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// TestStallRuleHoldsForShortCallerDeadlines (MQ-P4-bound-180): the send
// quota's stall verdict is judged on the quota's clock, so a caller whose
// ctx deadline is shorter than AckTimeout still gets a link closed whose
// broker keeps reading and answering keep-alive but never returns a permit.
func TestStallRuleHoldsForShortCallerDeadlines(t *testing.T) {
	b := newMockBroker(t)
	one := uint16(1)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &one})
	cfg := newIntegrationConfig(b.URL(), "r9c-b180")
	cfg.AckTimeout = 300 * time.Millisecond
	c := NewTCPClient(cfg)
	c.pingInterval = 40 * time.Millisecond // PINGRESPs keep bytes arriving
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	b.DropNextPuback(1000)

	deadline := time.Now().Add(5 * time.Second)
	for b.ClosedCount() == 0 && b.DisconnectCount() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("MQ-P4-bound-180: publishes with a 100 ms deadline (AckTimeout 300 ms) against a broker " +
				"that withholds the only permit never closed the link; want the stall rule to close it")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		err := c.Publish(ctx, "state/x", []byte("v"), QoS1, false)
		cancel()
		if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrConnectionLost) &&
			!errors.Is(err, ErrNotConnected) {
			t.Fatalf("Publish: %v", err)
		}
	}
}

// TestQuotaStallVerdictOnContextEnd (MQ-P4-bound-180): a waiter that leaves
// on its ctx reports the stall once the quota has made no progress for the
// limit, and not before.
func TestQuotaStallVerdictOnContextEnd(t *testing.T) {
	q := newQuota(0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	_, stall, err := q.acquireWithin(ctx, time.Hour)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) || stall.stalled {
		t.Fatalf("young quota: err = %v, stall = %+v; want DeadlineExceeded, not stalled", err, stall)
	}
	// The next two waits end on a ctx whose deadline has already passed, so
	// the ctx wins over the limit timer and no timer tick (15.6 ms on
	// Windows) moves the verdict: only the time since the quota's last
	// progress counts (MQ-P4-test-248). The sleep outlasts both limits, so
	// a seed that recorded no progress would read as stalled at 50 ms too.
	time.Sleep(60 * time.Millisecond)
	ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
	_, stall, err = q.acquireWithin(ctx, 20*time.Millisecond)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) || !stall.stalled {
		t.Fatalf("quota without progress for 60 ms, limit 20 ms: err = %v, stall = %+v; want DeadlineExceeded, stalled", err, stall)
	}
	q.seed(1, 1, 0) // a reconnect re-seeds: progress
	ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
	_, stall, _ = q.acquireWithin(ctx, 50*time.Millisecond)
	cancel()
	if stall.stalled {
		t.Fatal("a freshly seeded quota was reported stalled")
	}
}

// r9cCtxPublisher waits for the caller's context and returns its error, as
// a TCPClient does whose broker never acknowledges.
type r9cCtxPublisher struct{}

func (r9cCtxPublisher) Publish(ctx context.Context, _ string, _ []byte, _ QoS, _ bool, _ ...PublishOption) error {
	<-ctx.Done()
	return ctx.Err()
}

// TestBreakerSlowPublishCountsDeadlines (MQ-P4-api-140): without
// SlowPublish a caller deadline stays neutral (the documented limit); with
// it, a deadline that cut a publish that ran at least SlowPublish counts,
// and a cancel never does.
func TestBreakerSlowPublishCountsDeadlines(t *testing.T) {
	run := func(slow time.Duration, cancelInstead bool) BreakerState {
		br := NewBreaker(r9cCtxPublisher{}, BreakerConfig{FailureThreshold: 2, SlowPublish: slow})
		for range 3 {
			var ctx context.Context
			var cancel context.CancelFunc
			if cancelInstead {
				ctx, cancel = context.WithCancel(context.Background())
				time.AfterFunc(30*time.Millisecond, cancel)
			} else {
				ctx, cancel = context.WithTimeout(context.Background(), 30*time.Millisecond)
			}
			_ = br.Publish(ctx, "t", nil, QoS1, false)
			cancel()
		}
		return br.State()
	}
	if got := run(0, false); got != BreakerClosed {
		t.Errorf("SlowPublish 0, deadline-ended publishes: state %v, want closed (deadline neutral)", got)
	}
	if got := run(10*time.Millisecond, false); got != BreakerOpen {
		t.Errorf("MQ-P4-api-140: SlowPublish 10ms, publishes cut by a 30 ms deadline: state %v, want open", got)
	}
	if got := run(time.Hour, false); got != BreakerClosed {
		t.Errorf("SlowPublish 1h, publishes cut after 30 ms: state %v, want closed (not slow)", got)
	}
	if got := run(10*time.Millisecond, true); got != BreakerClosed {
		t.Errorf("SlowPublish 10ms, cancelled publishes: state %v, want closed (a cancel is neutral)", got)
	}
}

// TestSubackConfirmsBeforeTheWaiterWakes (MQ-P4-sess-141, carried
// MQ-P2-sess-163): the read loop confirms a Subscribe's registration when
// it hands over a successful SUBACK, so a reconnect that runs before the
// Subscribe goroutine resumes still resubscribes the filter; a failure code
// leaves it pending.
func TestSubackConfirmsBeforeTheWaiterWakes(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "r9c-141"))
	mustConnect(t, c)
	token := c.addSubscription("cmd", protocol.SubscribeOptions{QoS: 1}, func(*Message) {}, 0)
	c.registerWaiterOn(4242, ackClassSuback, func() { c.confirmSubscription("cmd", token) })
	if !c.signalWaiter(4242, ackClassSuback, ackResult{code: 1}) {
		t.Fatal("waiter not found")
	}
	// The Subscribe goroutine has not resumed yet; a reconnect runs now.
	_ = c.Disconnect(context.Background())
	before := len(b.Subscriptions())
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	r8iMarker(t, b, c)
	found := false
	for _, s := range b.Subscriptions()[before:] {
		found = found || s.Filter == "cmd"
	}
	if !found {
		t.Fatal("MQ-P4-sess-141: a SUBACK arrived but the reconnect before the Subscribe resumed sent no SUBSCRIBE cmd; " +
			"want the read loop to confirm the registration before it wakes the waiter")
	}

	token2 := c.addSubscription("other", protocol.SubscribeOptions{QoS: 1}, func(*Message) {}, 0)
	c.registerWaiterOn(4243, ackClassSuback, func() { c.confirmSubscription("other", token2) })
	c.signalWaiter(4243, ackClassSuback, ackResult{code: protocol.UnspecifiedError})
	if snap, ok := c.snapshotSubscription("other"); !ok || !snap.pending {
		t.Fatalf("a refused SUBACK confirmed the registration: %+v ok=%v", snap, ok)
	}
}

// TestBrokerURLRefusesUserinfoAndEmptyHost (MQ-P0-api-20, MQ-P4-api-143):
// userinfo would be dropped silently and an empty host dials the local
// system; both are refused, and the error does not carry the URL.
func TestBrokerURLRefusesUserinfoAndEmptyHost(t *testing.T) {
	for _, u := range []string{"tcp://user:s3cret@broker:1883", "tcp://user@broker", "tcp://:1883", "tls://"} {
		c := NewTCPClient(TCPConfig{BrokerURL: u, ClientID: "x"})
		err := c.Connect(context.Background())
		if !errors.Is(err, ErrBadBrokerURL) {
			t.Errorf("%q: err = %v, want ErrBadBrokerURL", u, err)
			continue
		}
		if strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "user") && strings.Contains(err.Error(), "@") {
			t.Errorf("%q: error carries the URL: %v", u, err)
		}
	}
}

// TestPublishSizeAndPacketTooLargeError (MQ-P3-api-16): PublishSize is the
// size Publish puts on the wire, and Publish refuses exactly the packets
// above the broker's Maximum Packet Size with a *PacketTooLargeError.
func TestPublishSizeAndPacketTooLargeError(t *testing.T) {
	b := newMockBroker(t)
	limit := uint32(200)
	b.SetConnackProperties(&protocol.Properties{MaximumPacketSize: &limit})
	c := NewTCPClient(newIntegrationConfig(b.URL(), "r9c-a16"))
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	opts := []PublishOption{WithContentType("text/plain"), WithUserProperties(UserProperty{Key: "k", Value: "v"})}
	empty, err := c.PublishSize("state/x", nil, QoS1, opts...)
	if err != nil {
		t.Fatal(err)
	}
	fits := make([]byte, int(limit)-empty)
	if n, _ := c.PublishSize("state/x", fits, QoS1, opts...); n > int(limit) {
		// The Remaining Length grew a varint byte on the way up.
		fits = fits[:len(fits)-(n-int(limit))]
	}
	if n, _ := c.PublishSize("state/x", fits, QoS1, opts...); n != int(limit) {
		t.Fatalf("PublishSize with %d payload bytes = %d, want %d", len(fits), n, limit)
	}
	if err := c.Publish(context.Background(), "state/x", fits, QoS1, false, opts...); err != nil {
		t.Fatalf("a packet of exactly the limit: %v", err)
	}
	err = c.Publish(context.Background(), "state/x", make([]byte, len(fits)+1), QoS1, false, opts...)
	var tooLarge *PacketTooLargeError
	if !errors.As(err, &tooLarge) || !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("a packet one byte above the limit: err = %v, want *PacketTooLargeError matching ErrPacketTooLarge", err)
	}
	if tooLarge.Size != int(limit)+1 || tooLarge.Limit != limit {
		t.Fatalf("PacketTooLargeError = %+v, want Size %d Limit %d", *tooLarge, limit+1, limit)
	}
	if err.Error() != ErrPacketTooLarge.Error() {
		t.Fatalf("text %q, want the sentinel's %q", err.Error(), ErrPacketTooLarge.Error())
	}
	if _, err := c.PublishSize("state/+", nil, QoS0); !errors.Is(err, protocol.ErrProtocolViolation) && !errors.Is(err, protocol.ErrMalformedPacket) {
		t.Fatalf("PublishSize with a wildcard topic: err = %v, want the error Publish returns", err)
	}
	if c311 := NewTCPClient(TCPConfig{BrokerURL: "tcp://h", ProtocolVersion: ProtocolV311}); c311 != nil {
		n5, _ := c.PublishSize("t", []byte("p"), QoS0)
		n3, _ := c311.PublishSize("t", []byte("p"), QoS0)
		if n3 != 6 || n5 != 7 {
			t.Fatalf("QoS 0 \"t\"/\"p\": v5 %d bytes, v3.1.1 %d bytes; want 7 and 6", n5, n3)
		}
	}
}

// TestProtocolVersionAccessor (MQ-P3-api-17): the version with the default
// applied.
func TestProtocolVersionAccessor(t *testing.T) {
	if v := NewTCPClient(TCPConfig{BrokerURL: "tcp://h"}).ProtocolVersion(); v != ProtocolV50 {
		t.Errorf("default: %v, want 5.0", v)
	}
	if v := NewTCPClient(TCPConfig{BrokerURL: "tcp://h", ProtocolVersion: ProtocolV311}).ProtocolVersion(); v != ProtocolV311 {
		t.Errorf("pinned 3.1.1: %v", v)
	}
}

// TestConnectResultSessionExpiry (MQ-P3-peer-19): the broker's CONNACK
// value wins, the requested value stands when it sent none.
func TestConnectResultSessionExpiry(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "r9c-p19")
	cfg.SessionExpirySeconds = 300
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	if res, _ := c.ConnectResult(); res.SessionExpirySeconds != 300 {
		t.Errorf("no CONNACK value: SessionExpirySeconds = %d, want the requested 300", res.SessionExpirySeconds)
	}
	_ = c.Disconnect(context.Background())
	sev := uint32(60)
	b.SetConnackProperties(&protocol.Properties{SessionExpiryInterval: &sev})
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	if res, _ := c.ConnectResult(); res.SessionExpirySeconds != 60 {
		t.Errorf("CONNACK 0x11 = 60: SessionExpirySeconds = %d, want 60", res.SessionExpirySeconds)
	}
}

// TestV5OnlySubscribeOptionsWarnOnceOn311 (MQ-P3-api-17, decision 46): on
// MQTT 3.1.1 the 5.0-only options still subscribe (no refusal in v1) and the
// first such Subscribe of a client logs one warning.
func TestV5OnlySubscribeOptionsWarnOnceOn311(t *testing.T) {
	b := newMockBroker(t)
	var buf bytes.Buffer
	var mu sync.Mutex
	cfg := newIntegrationConfig(b.URL(), "r9c-a17")
	cfg.ProtocolVersion = ProtocolV311
	cfg.Logger = slog.New(slog.NewTextHandler(lockedWriter{w: &buf, mu: &mu}, nil))
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	for _, f := range []string{"a", "b"} {
		if _, err := c.Subscribe(context.Background(), f, QoS1, func(*Message) {}, WithNoLocal()); err != nil {
			t.Fatalf("Subscribe(%s, WithNoLocal) on 3.1.1: %v (want it accepted in v1)", f, err)
		}
	}
	mu.Lock()
	n := strings.Count(buf.String(), "mqtt.tcp.subscribe_options_ignored")
	mu.Unlock()
	if n != 1 {
		t.Fatalf("mqtt.tcp.subscribe_options_ignored logged %d times, want once", n)
	}
}

// TestUnsupportedSchemeErrorNamesNoUserinfo (MQ-P4-api-303): a BrokerURL
// without a scheme but with userinfo parses with the user name as its
// scheme; the error names no part of it.
func TestUnsupportedSchemeErrorNamesNoUserinfo(t *testing.T) {
	for _, u := range []string{"tok3n:s3cret@broker:1883", "tok3n@broker:1883", "jd0e:s3cret@[::1]:1883"} {
		err := NewTCPClient(TCPConfig{BrokerURL: u, ClientID: "x"}).Connect(context.Background())
		if !errors.Is(err, ErrBadBrokerURL) {
			t.Errorf("%q: err = %v, want ErrBadBrokerURL", u, err)
			continue
		}
		for _, secret := range []string{"tok3n", "s3cret", "jd0e"} {
			if strings.Contains(err.Error(), secret) {
				t.Errorf("MQ-P4-api-303: %q: error %q carries %q", u, err, secret)
			}
		}
	}
	if err := NewTCPClient(TCPConfig{BrokerURL: "ws://broker:1883", ClientID: "x"}).Connect(context.Background()); !strings.Contains(fmt.Sprint(err), `"ws"`) {
		t.Errorf("a URL without userinfo keeps its scheme in the error: %v", err)
	}
}
