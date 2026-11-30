// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// Regression tests for the findings of review phase 4, run 1, that the
// implementer wave fixed (notes/review/2026-11-28/phase-4-run1-*.md).
// Helpers carry the r9i prefix.

// TestBlockedHandlerWithProgressIsNotAStall (MQ-P4-test-142): the stall
// rule's handler clause on its own (decision 38). Bytes arrive during the
// permit wait (an inbound PUBLISH), so the read-progress clause does not
// clear the verdict; the handler that PUBLISH starts still runs when the
// wait expires, and only `|| l.handlerSince.Load() != 0` (publish.go) keeps
// the client from closing with DISCONNECT 0x80. The broker withheld the
// PUBACK of the only permit (Receive Maximum 1).
// TestBlockedHandlerIsNotAStalledQuota covers the no-progress case.
func TestBlockedHandlerWithProgressIsNotAStall(t *testing.T) {
	b := newMockBroker(t)
	one := uint16(1)
	b.SetConnackProperties(&protocol.Properties{ReceiveMaximum: &one})
	cfg := newIntegrationConfig(b.URL(), "r9i-142")
	cfg.AckTimeout = 600 * time.Millisecond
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
	b.DropNextPuback(1)
	// A: no PUBACK; it times out holding the only permit.
	if err := c.Publish(context.Background(), "t/a", []byte("a"), QoS1, false); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("A: %v, want ErrAckTimeout", err)
	}
	errB := make(chan error, 1)
	go func() { errB <- c.Publish(context.Background(), "t/b", []byte("b"), QoS1, false) }()
	// The pause only places the inbound PUBLISH inside B's wait (a third of
	// the way, far from any timer tick); the client exposes no gate for
	// "B is waiting". The synchronisation is the channels: a misplaced
	// inject can only weaken the guard (no progress seen), never fail it.
	time.Sleep(cfg.AckTimeout / 3)
	if err := b.InjectPublish("cmd", []byte("x"), 0, false, nil); err != nil {
		t.Fatal(err)
	}
	<-entered
	err := <-errB
	// The handler still blocks the read loop here; a stall verdict closed
	// the connection synchronously before B returned.
	if !c.IsConnected() {
		close(release)
		t.Fatalf("MQ-P4-test-142: B (%v) ended the connection while a handler ran; "+
			"decision 38 judges no stall while a handler runs", err)
	}
	close(release)
	r8iMarker(t, b, c)
	if rc, ok := b.LastDisconnectReason(); ok {
		t.Fatalf("MQ-P4-test-142: client sent DISCONNECT 0x%02X while a handler ran", byte(rc))
	}
	select {
	case <-c.ConnectionLost():
		t.Fatal("MQ-P4-test-142: connection closed over a running handler (send quota judged stalled)")
	default:
	}
}

// TestNoOnDisconnectAfterTheRunContextEnds (MQ-P4-test-145): the lost arm
// of the reconnect loop checks the run context before it reports the drop.
// A pending connection-lost token and an ended run context are ready
// together when the loop selects (both set from OnConnectError, which runs
// on the loop goroutine); select picks either at random, and whichever it
// picks, no OnDisconnect may fire for a loop whose run context ended.
// Without the check in the lost arm about half the runs fire one.
func TestNoOnDisconnectAfterTheRunContextEnds(t *testing.T) {
	const runs = 60
	hits := 0
	for range runs {
		g := &r7Connector{lost: make(chan struct{}, 1), firstOK: 1}
		ctx, cancel := context.WithCancel(context.Background())
		armed := make(chan struct{})
		var once sync.Once
		lc := NewLifecycle(LifecycleConfig{
			InitialBackoff: time.Hour, MaxBackoff: time.Hour, FlapWindow: -1,
			OnConnectError: func(error) {
				once.Do(func() {
					// Both select arms are ready before the loop selects again.
					g.lost <- struct{}{}
					cancel()
					close(armed)
				})
			},
		}, g)
		var afterEnd atomic.Int32
		lc.OnDisconnect(func(ctx context.Context) {
			if ctx.Err() != nil {
				afterEnd.Add(1)
			}
		})
		if err := lc.Start(ctx); err != nil {
			t.Fatal(err)
		}
		g.lost <- struct{}{} // first drop: reconnect attempt 2 fails, the callback arms the race
		<-armed
		// Stop waits for the loop to return, so the select has run.
		_ = lc.Stop(context.Background())
		if afterEnd.Load() > 0 {
			hits++
		}
	}
	if hits > 0 {
		t.Fatalf("MQ-P4-test-145: %d/%d runs fired OnDisconnect after the run context ended; want none", hits, runs)
	}
}

// r9iGatedConnector blocks each Connect on the gate of its call number and
// then answers with the ctx's error: a call whose ctx was cancelled while
// it waited fails, any other succeeds.
type r9iGatedConnector struct {
	calls   atomic.Int32
	gates   [2]chan struct{}
	entered [2]chan struct{}
}

func newR9iGatedConnector() *r9iGatedConnector {
	g := &r9iGatedConnector{}
	for i := range g.gates {
		g.gates[i] = make(chan struct{})
		g.entered[i] = make(chan struct{})
	}
	return g
}

func (g *r9iGatedConnector) Connect(ctx context.Context) error {
	n := g.calls.Add(1) - 1
	close(g.entered[n])
	<-g.gates[n]
	return ctx.Err()
}

func (g *r9iGatedConnector) Disconnect(context.Context) error { return nil }

// TestRestartBehindAnUnwindingStart (MQ-P4-conc-144): Start A is in its
// first connect when Stop runs; an explicit Start B follows (the restart
// Stop documents) and connects. A's connect then fails on its cancelled
// run context, and its error path must not clear the started state that
// belongs to B: B, whose connect succeeds and after which no Stop ran,
// returns nil and runs its reconnect loop.
func TestRestartBehindAnUnwindingStart(t *testing.T) {
	g := newR9iGatedConnector()
	lc := NewLifecycle(LifecycleConfig{InitialBackoff: time.Hour}, g)
	errA := make(chan error, 1)
	go func() { errA <- lc.Start(context.Background()) }()
	<-g.entered[0]
	_ = lc.Stop(context.Background())
	errB := make(chan error, 1)
	go func() { errB <- lc.Start(context.Background()) }()
	<-g.entered[1]
	close(g.gates[0])
	if err := <-errA; !errors.Is(err, context.Canceled) {
		t.Fatalf("A: %v, want context.Canceled (Stop ended its first connect)", err)
	}
	close(g.gates[1])
	if err := <-errB; err != nil {
		t.Fatalf("MQ-P4-conc-144: Start B after Stop returned %v although its connect succeeded and no Stop followed it; "+
			"want nil (A's unwinding error path cleared B's started state)", err)
	}
	// B owns the lifecycle: a third Start is refused, and Stop ends B's loop.
	if err := lc.Start(context.Background()); !errors.Is(err, ErrLifecycleStarted) {
		t.Fatalf("Start after B: %v, want ErrLifecycleStarted", err)
	}
	if err := lc.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}
