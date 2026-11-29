// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// Regression tests for the findings of review phase 2 (2026-11-29,
// notes/review/2026-11-28/phase-2-*.md).

// r7Connector is a Connector + ConnectionNotifier whose first firstOK
// Connects succeed and every later one fails; it counts the Connects made
// with a context that had already ended.
type r7Connector struct {
	calls     atomic.Int32
	afterDone atomic.Int32
	firstOK   int32
	lost      chan struct{}
}

func (g *r7Connector) Connect(ctx context.Context) error {
	n := g.calls.Add(1)
	if ctx.Err() != nil {
		g.afterDone.Add(1)
	}
	if n <= g.firstOK {
		return nil
	}
	return errors.New("refused")
}
func (g *r7Connector) Disconnect(context.Context) error { return nil }
func (g *r7Connector) ConnectionLost() <-chan struct{}  { return g.lost }

// TestNoReconnectAttemptAfterTheRunContextEnds (MQ-P2-conc-106): once the
// lifecycle's run context is done the loop makes no further connect
// attempt (and fires no callback for one), even when a connection-lost
// signal is pending at the same moment.
func TestNoReconnectAttemptAfterTheRunContextEnds(t *testing.T) {
	const runs = 60
	hits := 0
	for range runs {
		g := &r7Connector{lost: make(chan struct{}, 1), firstOK: 1}
		ctx, cancel := context.WithCancel(context.Background())
		var once sync.Once
		lc := NewLifecycle(LifecycleConfig{
			InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, FlapWindow: -1,
			OnConnectError: func(error) {
				once.Do(func() {
					// Both select arms are ready before the loop selects again.
					g.lost <- struct{}{}
					cancel()
				})
			},
		}, g)
		if err := lc.Start(ctx); err != nil {
			t.Fatal(err)
		}
		g.lost <- struct{}{} // first drop: reconnect attempt 2 fails, callback runs
		_ = lc.Stop(context.Background())
		cancel()
		if g.afterDone.Load() > 0 {
			hits++
		}
	}
	if hits > 0 {
		t.Fatalf("%d/%d runs made a connect attempt after the run context ended; want none", hits, runs)
	}
}

// r7StallingTLSBroker accepts one TLS connection, answers the CONNECT with
// an MQTT 5.0 success CONNACK and then never reads again, so the client's
// send path fills the socket buffers. It returns the broker URL and the
// client TLS config that trusts it.
func r7StallingTLSBroker(t *testing.T) (string, *tls.Config) {
	t.Helper()
	cert, err := tls.X509KeyPair([]byte(selfSignedCertPEM), []byte(selfSignedKeyPEM))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM([]byte(selfSignedCertPEM)) {
		t.Fatal("cert pool")
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tln := tls.NewListener(ln, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	t.Cleanup(func() { _ = tln.Close() })
	go func() {
		conn, err := tln.Accept()
		if err != nil {
			return
		}
		t.Cleanup(func() { _ = conn.Close() })
		if _, err := protocol.ReadFrame(bufio.NewReader(conn), 1<<20); err != nil {
			return
		}
		_, _ = conn.Write([]byte{0x20, 0x03, 0x00, 0x00, 0x00})
	}()
	return "tls://" + ln.Addr().String(),
		&tls.Config{RootCAs: pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
}

// TestTLSTeardownFailsWaitersPromptly (MQ-P2-conc-104, carried
// MQ-P1-conc-57): when a write on a tls:// link fails against a peer that
// stopped reading, the teardown reports the failure and signals the lost
// connection without first waiting for a TLS close_notify the peer cannot
// take.
func TestTLSTeardownFailsWaitersPromptly(t *testing.T) {
	url, tlsCfg := r7StallingTLSBroker(t)
	cfg := newIntegrationConfig(url, "r7-tls-teardown")
	cfg.TLSConfig = tlsCfg
	cfg.AckTimeout = 300 * time.Millisecond
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	payload := make([]byte, 4<<20)
	var werr error
	var took time.Duration
	for range 64 {
		start := time.Now()
		werr = c.Publish(context.Background(), "t", payload, QoS0, false)
		took = time.Since(start)
		if werr != nil {
			break
		}
	}
	if werr == nil {
		t.Skip("the socket buffers never filled")
	}
	if errors.Is(werr, ErrNotConnected) {
		t.Skip("raced the teardown")
	}
	if took > 2*time.Second {
		t.Fatalf("failed write returned after %v (AckTimeout 300ms); the teardown must not wait for close_notify", took)
	}
	select {
	case <-c.ConnectionLost():
	default:
		t.Fatal("no connection-lost signal once the failed write returned")
	}
	if c.IsConnected() {
		t.Fatal("IsConnected still true once the failed write returned")
	}
}

// r7Raw is a raw broker: the test owns the server side of each socket once
// the CONNACK has been written.
type r7Raw struct {
	ln    net.Listener
	conns chan net.Conn
}

func newR7Raw(t *testing.T) *r7Raw {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &r7Raw{ln: ln, conns: make(chan net.Conn, 4)}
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

func (r *r7Raw) url() string { return "tcp://" + r.ln.Addr().String() }

// serveConnack accepts one connection, reads its CONNECT and answers with
// connack. The returned channel yields the socket (nil on failure).
func (r *r7Raw) serveConnack(connack []byte) <-chan net.Conn {
	out := make(chan net.Conn, 1)
	go func() {
		var c net.Conn
		select {
		case c = <-r.conns:
		case <-time.After(5 * time.Second):
			close(out)
			return
		}
		f, err := protocol.ReadFrame(bufio.NewReader(c), 1<<20)
		if err != nil || f.PacketType() != protocol.Connect {
			_ = c.Close()
			close(out)
			return
		}
		// A small, fixed receive buffer (no autotuning) lets a broker that
		// stops reading fill the client's send path with a few MB.
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetReadBuffer(64 << 10)
		}
		_, _ = c.Write(connack)
		out <- c
	}()
	return out
}

var (
	r7Connack50        = []byte{0x20, 0x03, 0x00, 0x00, 0x00}
	r7Connack50Resumed = []byte{0x20, 0x03, 0x01, 0x00, 0x00}
)

// r7StopReading connects a client to a broker that answers the CONNACK and
// then never reads, and wedges the send path with a QoS 0 PUBLISH larger
// than the socket buffers, written with no deadline but AckTimeout.
func r7StopReading(t *testing.T, ackTimeout time.Duration) *TCPClient {
	t.Helper()
	r := newR7Raw(t)
	connCh := r.serveConnack(r7Connack50)
	cfg := newIntegrationConfig(r.url(), "r7-stopread")
	cfg.AckTimeout = ackTimeout
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	conn := <-connCh
	if conn == nil {
		t.Fatal("no broker connection")
	}
	t.Cleanup(func() { _ = conn.Close() })
	big := bytes.Repeat([]byte{'x'}, 8<<20)
	go func() { _ = c.Publish(context.Background(), "big", big, QoS0, false) }()
	time.Sleep(300 * time.Millisecond) // the big write now holds the send path
	return c
}

// TestDisconnectHonoursCtxWhenBrokerStopsReading (MQ-P2-bound-04):
// Disconnect is bounded by its ctx; a broker that stopped reading must not
// hold it for the AckTimeout write deadline.
func TestDisconnectHonoursCtxWhenBrokerStopsReading(t *testing.T) {
	c := r7StopReading(t, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_ = c.Disconnect(ctx)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Disconnect with a 200ms ctx took %v (AckTimeout 5s) against a broker that stopped reading; want it bounded by ctx",
			d.Round(time.Millisecond))
	}
	if c.IsConnected() {
		t.Fatal("Disconnect left the link up")
	}
}

// TestPublishHonoursCtxWhenBrokerStopsReading (MQ-P2-bound-04): a QoS 0
// Publish is bounded by its ctx, also while another write holds the send
// path; giving up while waiting for the send path leaves the link up.
func TestPublishHonoursCtxWhenBrokerStopsReading(t *testing.T) {
	c := r7StopReading(t, 5*time.Second)
	defer func() { _ = c.Disconnect(context.Background()) }()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := c.Publish(ctx, "small", []byte("x"), QoS0, false)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("QoS 0 Publish with a 200ms ctx took %v (err %v, AckTimeout 5s) against a broker that stopped reading; want it bounded by ctx",
			d.Round(time.Millisecond), err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Publish err = %v, want context.DeadlineExceeded", err)
	}
}

// TestPublishCtxDeadlineBoundsTheWrite (MQ-P2-bound-04): a ctx deadline
// earlier than AckTimeout is the write deadline of the Publish's own
// write; the cut write still tears the link down.
func TestPublishCtxDeadlineBoundsTheWrite(t *testing.T) {
	r := newR7Raw(t)
	connCh := r.serveConnack(r7Connack50)
	cfg := newIntegrationConfig(r.url(), "r7-ctx-write")
	cfg.AckTimeout = 5 * time.Second
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	conn := <-connCh
	if conn == nil {
		t.Fatal("no broker connection")
	}
	defer func() { _ = conn.Close() }()
	big := bytes.Repeat([]byte{'x'}, 8<<20)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := c.Publish(ctx, "big", big, QoS0, false)
	// The encode of 8 MB (slow under -race) precedes the write; the bound
	// is well below AckTimeout, not the ctx itself.
	if d := time.Since(start); d > 2500*time.Millisecond {
		t.Fatalf("QoS 0 Publish with a 200ms ctx took %v (err %v, AckTimeout 5s); want the ctx deadline to bound the write",
			d.Round(time.Millisecond), err)
	}
	if err == nil {
		t.Fatal("a cut write reported success")
	}
	if !lcPoll(time.Second, func() bool { return !c.IsConnected() }) {
		t.Fatalf("a cut write (err %v) left the link up; the stream may hold a truncated frame", err)
	}
}

// TestConnectHonoursCtxDuringReplay (MQ-P2-bound-04): Connect is bounded by
// its ctx also while it replays a resumed session to a broker that stopped
// reading, and does not establish the session it could not replay.
func TestConnectHonoursCtxDuringReplay(t *testing.T) {
	r := newR7Raw(t)
	connCh := r.serveConnack(r7Connack50)
	cfg := newIntegrationConfig(r.url(), "r7-replay")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 300
	cfg.AckTimeout = 3 * time.Second
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	conn := <-connCh
	if conn == nil {
		t.Fatal("no broker connection")
	}
	go func() { _, _ = io.Copy(io.Discard, conn) }() // reads, never acknowledges
	big := bytes.Repeat([]byte{'x'}, 8<<20)
	if err := c.Publish(context.Background(), "big", big, QoS1, false); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("publish err = %v, want ErrAckTimeout", err)
	}
	if c.inflightPermits() != 1 {
		t.Fatal("the PUBLISH was not kept for replay")
	}
	_ = conn.Close()
	select {
	case <-c.ConnectionLost():
	case <-time.After(3 * time.Second):
		t.Fatal("no drop")
	}

	// Second connection: Session Present 1, then the broker never reads.
	connCh = r.serveConnack(r7Connack50Resumed)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := c.Connect(ctx)
	d := time.Since(start)
	if conn := <-connCh; conn != nil {
		defer func() { _ = conn.Close() }()
	}
	if d > 1500*time.Millisecond {
		t.Fatalf("Connect with a 200ms ctx took %v (err %v, AckTimeout 3s) replaying to a broker that stopped reading; want it bounded by ctx",
			d.Round(time.Millisecond), err)
	}
	if err == nil || c.IsConnected() {
		t.Fatalf("Connect err = %v, connected %v: a session whose replay was cut must not be established", err, c.IsConnected())
	}
	if c.inflightPermits() != 1 {
		t.Fatal("the stored PUBLISH did not survive the cut replay")
	}
}

// TestDisconnectWithAnEndedCtxStillSendsDisconnect (MQ-P2-bound-04): a ctx
// that has already ended when Disconnect is called (a shutdown passing its
// cancelled ctx) still gets the DISCONNECT on the wire, so the broker does
// not publish the will.
func TestDisconnectWithAnEndedCtxStillSendsDisconnect(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "r7-ended-ctx"))
	mustConnect(t, c)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = c.Disconnect(ctx)
	if !lcPoll(time.Second, func() bool { _, ok := b.LastDisconnectReason(); return ok }) {
		t.Fatal("no DISCONNECT reached the broker for a Disconnect with an ended ctx; want one")
	}
	if c.IsConnected() {
		t.Fatal("Disconnect left the link up")
	}
}

// r7ReadLoops counts the live goroutines running a TCPClient read loop.
func r7ReadLoops() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	count := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "(*TCPClient).readLoop") {
			count++
		}
	}
	return count
}

// TestSecondDisconnectWaitsForTheLoops (MQ-P2-conc-102, carried
// MQ-P1-conc-165): a Disconnect that finds no current link — a second
// concurrent Disconnect, or one after a drop — still waits, bounded by its
// ctx, for the loops of every earlier link, and reports a ctx that ended
// first instead of returning nil while a read loop still runs a handler.
func TestSecondDisconnectWaitsForTheLoops(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "r7-disc-twice"))
	mustConnect(t, c)

	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	if _, err := c.Subscribe(context.Background(), "cmd/#", QoS0, func(*Message) {
		entered <- struct{}{}
		<-release
	}); err != nil {
		t.Fatal(err)
	}
	if err := b.InjectPublish("cmd/x", []byte("x"), 0, false, nil); err != nil {
		t.Fatal(err)
	}
	<-entered

	first := make(chan error, 1)
	ctx1, cancel1 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel1()
	go func() { first <- c.Disconnect(ctx1) }()
	if !lcPoll(time.Second, func() bool { return !c.IsConnected() }) {
		t.Fatal("first Disconnect did not tear the link down")
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel2()
	err := c.Disconnect(ctx2)
	if loops := r7ReadLoops(); err == nil && loops > 0 {
		t.Fatalf("second Disconnect returned nil while %d read loop(s) still run; want ctx's error", loops)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second Disconnect err = %v, want context.DeadlineExceeded", err)
	}

	// Once the handler returns, a Disconnect without a link returns nil.
	close(release)
	if err := <-first; err != nil {
		t.Fatalf("first Disconnect err = %v once the handler returned", err)
	}
	ctx3, cancel3 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel3()
	if err := c.Disconnect(ctx3); err != nil {
		t.Fatalf("third Disconnect err = %v with no loop running, want nil", err)
	}
}
