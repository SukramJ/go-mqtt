// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// Regression tests for the findings of review phase 4, run 2, that the
// implementer wave fixed (notes/review/2026-11-28/phase-4-run2-C.md).
// Helpers carry the r9j prefix.

// TestSupersededStartLeavesTheRestartConnected (MQ-P4-conc-240): Start A
// connects a real TCPClient and is still in its first OnConnect callback
// when Stop runs; an explicit Start B (the restart Stop documents) connects
// a fresh session and starts its loop. When A unwinds it must leave B's
// session alone: B's Start returned nil and no Stop followed it.
func TestSupersededStartLeavesTheRestartConnected(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "r9j-c240"))
	lc := NewLifecycle(LifecycleConfig{InitialBackoff: time.Hour, MaxBackoff: time.Hour, FlapWindow: -1}, c)
	entered := make(chan struct{})
	hold := make(chan struct{})
	var first sync.Once
	lc.OnConnect(func(context.Context) {
		isFirst := false
		first.Do(func() { isFirst = true })
		if isFirst {
			close(entered)
			<-hold // a slow OnConnect (announce, resubscribe) of Start A
		}
	})
	errA := make(chan error, 1)
	go func() { errA <- lc.Start(context.Background()) }()
	<-entered
	if err := lc.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := lc.Start(context.Background()); err != nil {
		t.Fatalf("Start B: %v", err)
	}
	defer func() { _ = lc.Stop(context.Background()) }()
	if !c.IsConnected() {
		t.Fatal("B not connected after its Start returned nil")
	}
	close(hold)
	if err := <-errA; !errors.Is(err, ErrLifecycleStopped) {
		t.Fatalf("A: %v, want ErrLifecycleStopped (Stop ran during its first connect)", err)
	}
	if !c.IsConnected() {
		t.Fatal("MQ-P4-conc-240: the unwinding Start A disconnected the session of the restart B " +
			"(B's Start returned nil, no Stop followed); want B's session left alone")
	}
}

// r9jGatedConnector blocks each Connect on the gate of its call number and
// answers with the error stored for that call (nil: connected), whatever
// the ctx; it counts Disconnects.
type r9jGatedConnector struct {
	calls       atomic.Int32
	disconnects atomic.Int32
	gates       [4]chan error
	entered     [4]chan struct{}
}

func newR9jGatedConnector() *r9jGatedConnector {
	g := &r9jGatedConnector{}
	for i := range g.gates {
		g.gates[i] = make(chan error, 1)
		g.entered[i] = make(chan struct{})
	}
	return g
}

func (g *r9jGatedConnector) Connect(context.Context) error {
	n := g.calls.Add(1) - 1
	close(g.entered[n])
	return <-g.gates[n]
}

func (g *r9jGatedConnector) Disconnect(context.Context) error {
	g.disconnects.Add(1)
	return nil
}

// r9jStartAsync runs lc.Start on its own goroutine and waits until it is in
// Connect call n.
func r9jStartAsync(lc *Lifecycle, g *r9jGatedConnector, n int) <-chan error {
	errc := make(chan error, 1)
	go func() { errc <- lc.Start(context.Background()) }()
	<-g.entered[n]
	return errc
}

// TestSupersededStartSucceedsBehindTheRestart (MQ-P4-conc-240): the
// gated-connector form of TestRestartBehindAnUnwindingStart where A's first
// connect succeeds. Stop runs while A connects, and then:
//   - a restart B is live: A returns ErrLifecycleStopped without
//     disconnecting and without taking B's loop; B stays the owner, and a
//     Stop after it ends B and a further restart works;
//   - no restart: A disconnects its session and returns ErrLifecycleStopped
//     (the Stop-during-Start contract);
//   - the restart B failed its first connect: no Start is live, so A
//     disconnects its orphaned session.
func TestSupersededStartSucceedsBehindTheRestart(t *testing.T) {
	t.Run("restart live", func(t *testing.T) {
		g := newR9jGatedConnector()
		lc := NewLifecycle(LifecycleConfig{InitialBackoff: time.Hour}, g)
		errA := r9jStartAsync(lc, g, 0)
		_ = lc.Stop(context.Background())
		errB := r9jStartAsync(lc, g, 1)
		g.gates[1] <- nil
		if err := <-errB; err != nil {
			t.Fatalf("B: %v, want nil", err)
		}
		g.gates[0] <- nil
		if err := <-errA; !errors.Is(err, ErrLifecycleStopped) {
			t.Fatalf("MQ-P4-conc-240: A returned %v after B took over; want ErrLifecycleStopped, B's loop left alone", err)
		}
		if n := g.disconnects.Load(); n != 1 {
			t.Fatalf("MQ-P4-conc-240: %d Disconnects after A unwound, want 1 (Stop's only; A must not tear down B's session)", n)
		}
		if err := lc.Start(context.Background()); !errors.Is(err, ErrLifecycleStarted) {
			t.Fatalf("Start after B: %v, want ErrLifecycleStarted", err)
		}
		if err := lc.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		errC := r9jStartAsync(lc, g, 2)
		g.gates[2] <- nil
		if err := <-errC; err != nil {
			t.Fatalf("restart after the second Stop: %v, want nil", err)
		}
		_ = lc.Stop(context.Background())
		if n := g.calls.Load(); n != 3 {
			t.Fatalf("%d Connect calls, want 3 (A, B, C; no second loop)", n)
		}
	})
	t.Run("no restart", func(t *testing.T) {
		g := newR9jGatedConnector()
		lc := NewLifecycle(LifecycleConfig{InitialBackoff: time.Hour}, g)
		errA := r9jStartAsync(lc, g, 0)
		_ = lc.Stop(context.Background())
		g.gates[0] <- nil
		if err := <-errA; !errors.Is(err, ErrLifecycleStopped) {
			t.Fatalf("A: %v, want ErrLifecycleStopped", err)
		}
		if n := g.disconnects.Load(); n != 2 {
			t.Fatalf("%d Disconnects, want 2 (Stop's and A's teardown of its session)", n)
		}
	})
	t.Run("restart failed", func(t *testing.T) {
		g := newR9jGatedConnector()
		lc := NewLifecycle(LifecycleConfig{InitialBackoff: time.Hour}, g)
		errA := r9jStartAsync(lc, g, 0)
		_ = lc.Stop(context.Background())
		errB := r9jStartAsync(lc, g, 1)
		g.gates[1] <- ErrAlreadyConnected
		if err := <-errB; !errors.Is(err, ErrAlreadyConnected) {
			t.Fatalf("B: %v, want its connect error", err)
		}
		g.gates[0] <- nil
		if err := <-errA; !errors.Is(err, ErrLifecycleStopped) {
			t.Fatalf("A: %v, want ErrLifecycleStopped", err)
		}
		if n := g.disconnects.Load(); n != 2 {
			t.Fatalf("%d Disconnects, want 2 (no Start is live: A tears its orphaned session down)", n)
		}
	})
}

// TestStartOnAConnectedClientIsNotAdopted (MQ-P4-conc-241, decision 52):
// the behaviour the drain comment in start states. Start on a TCPClient the
// caller already connected fails with ErrAlreadyConnected and runs no loop.
func TestStartOnAConnectedClientIsNotAdopted(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "r9j-c241"))
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	lc := NewLifecycle(LifecycleConfig{}, c)
	if err := lc.Start(context.Background()); !errors.Is(err, ErrAlreadyConnected) {
		t.Fatalf("MQ-P4-conc-241: Start on a connected client: %v, want ErrAlreadyConnected (no adoption)", err)
	}
	if err := lc.Start(context.Background()); !errors.Is(err, ErrAlreadyConnected) {
		t.Fatalf("second Start: %v, want ErrAlreadyConnected (the failed Start left the lifecycle unstarted)", err)
	}
}

// TestSubscribeWiresTheConfirmHook (MQ-P4-test-244): the guard for
// Subscribe's own wiring of the MQ-P4-sess-141 fix. A raw broker writes the
// SUBACK and a PUBLISH on the same filter in one segment; the handler, run
// by the read loop right after the SUBACK, must see the registration
// confirmed. Confirmed by the Subscribe goroutine after it wakes (the
// pre-fix order), the read loop gets there first at GOMAXPROCS=1; at higher
// GOMAXPROCS that mutation can escape, but the test never fails falsely.
func TestSubscribeWiresTheConfirmHook(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go r9jSubackThenPublish(ln)
	c := NewTCPClient(newIntegrationConfig("tcp://"+ln.Addr().String(), "r9j-t244"))
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	var pendingSeen atomic.Int32
	done := make(chan struct{}, 1)
	if _, err := c.Subscribe(context.Background(), "cmd", QoS1, func(*Message) {
		if s, ok := c.snapshotSubscription("cmd"); ok && s.pending {
			pendingSeen.Add(1)
		}
		select {
		case done <- struct{}{}:
		default:
		}
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("no PUBLISH dispatched")
	}
	if pendingSeen.Load() != 0 {
		t.Fatal("MQ-P4-test-244: the read loop dispatched after the SUBACK while the registration was still pending; " +
			"want Subscribe to hand the confirmation to the read loop (MQ-P4-sess-141)")
	}
}

// r9jSubackThenPublish accepts one MQTT 5.0 client, answers its CONNECT,
// and answers its SUBSCRIBE with the SUBACK and a QoS 0 PUBLISH on "cmd" in
// one write; it then drains the connection until the client closes it.
func r9jSubackThenPublish(ln net.Listener) {
	conn, err := ln.Accept()
	if err != nil {
		return
	}
	defer conn.Close()
	br := bufio.NewReader(conn)
	if _, err := protocol.ReadFrame(br, 1<<20); err != nil { // CONNECT
		return
	}
	if _, err := conn.Write([]byte{0x20, 0x03, 0x00, 0x00, 0x00}); err != nil { // CONNACK, no properties
		return
	}
	f, err := protocol.ReadFrame(br, 1<<20) // SUBSCRIBE
	if err != nil || len(f.Body) < 2 {
		return
	}
	out := []byte{0x90, 0x04, f.Body[0], f.Body[1], 0x00, 0x01}         // SUBACK: no properties, granted QoS 1
	out = append(out, 0x30, 0x07, 0x00, 0x03, 'c', 'm', 'd', 0x00, 'x') // PUBLISH QoS 0 "cmd", no properties
	if _, err := conn.Write(out); err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, br)
}

// TestConnectResultSessionExpiryZeroOn311 (MQ-P4-test-247): the requested
// Session Expiry Interval is a 5.0 property; on 3.1.1 ConnectResult reports
// zero whatever SessionExpirySeconds asks for (options.go).
func TestConnectResultSessionExpiryZeroOn311(t *testing.T) {
	b := newMockBroker(t)
	cfg := newIntegrationConfig(b.URL(), "r9j-t247a")
	cfg.ProtocolVersion = ProtocolV311
	cfg.SessionExpirySeconds = 300
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	if res, _ := c.ConnectResult(); res.SessionExpirySeconds != 0 {
		t.Fatalf("MQ-P4-test-247: 3.1.1 with SessionExpirySeconds 300: ConnectResult().SessionExpirySeconds = %d, want 0", res.SessionExpirySeconds)
	}
}

// TestV5SubscribeOptionsDoNotWarnOn50 (MQ-P4-test-247): the
// subscribe_options_ignored warning of TestV5OnlySubscribeOptionsWarnOnceOn311
// is a 3.1.1 one; on 5.0 the options go on the wire and nothing is logged.
func TestV5SubscribeOptionsDoNotWarnOn50(t *testing.T) {
	b := newMockBroker(t)
	var buf bytes.Buffer
	var mu sync.Mutex
	cfg := newIntegrationConfig(b.URL(), "r9j-t247b")
	cfg.Logger = slog.New(slog.NewTextHandler(lockedWriter{w: &buf, mu: &mu}, nil))
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	if _, err := c.Subscribe(context.Background(), "a", QoS1, func(*Message) {}, WithNoLocal()); err != nil {
		t.Fatalf("Subscribe(a, WithNoLocal) on 5.0: %v", err)
	}
	mu.Lock()
	n := strings.Count(buf.String(), "mqtt.tcp.subscribe_options_ignored")
	mu.Unlock()
	if n != 0 {
		t.Fatalf("MQ-P4-test-247: mqtt.tcp.subscribe_options_ignored logged %d times on 5.0, want none", n)
	}
}

// TestSchemelessBrokerURLIsBad (MQ-P4-api-249): a BrokerURL whose scheme was
// forgotten ("broker:1883" parses as scheme "broker" with no host) fails
// Connect with ErrBadBrokerURL, without a dial. The error text is not
// pinned here.
func TestSchemelessBrokerURLIsBad(t *testing.T) {
	c := NewTCPClient(TCPConfig{BrokerURL: "broker:1883", ClientID: "r9j-a249"})
	err := c.Connect(context.Background())
	if !errors.Is(err, ErrBadBrokerURL) {
		t.Fatalf("MQ-P4-api-249: Connect with BrokerURL \"broker:1883\": %v, want ErrBadBrokerURL", err)
	}
	t.Logf("error text: %v", err)
}
