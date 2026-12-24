// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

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

// What bounds a call whose peer does not cooperate, and the order in which an
// acknowledgement, a teardown and a reconnect touch the shared session state.

// firstOKConnector is a Connector + ConnectionNotifier whose first firstOK
// Connects succeed and every later one fails; it counts the Connects made
// with a context that had already ended.
type firstOKConnector struct {
	calls     atomic.Int32
	afterDone atomic.Int32
	firstOK   int32
	lost      chan struct{}
}

func (g *firstOKConnector) Connect(ctx context.Context) error {
	n := g.calls.Add(1)
	if ctx.Err() != nil {
		g.afterDone.Add(1)
	}
	if n <= g.firstOK {
		return nil
	}
	return errors.New("refused")
}
func (g *firstOKConnector) Disconnect(context.Context) error { return nil }
func (g *firstOKConnector) ConnectionLost() <-chan struct{}  { return g.lost }

// TestNoReconnectAttemptAfterTheRunContextEnds: once the lifecycle's run
// context is done the loop makes no further connect attempt (and fires no
// callback for one), even when a connection-lost signal is pending at the
// same moment.
func TestNoReconnectAttemptAfterTheRunContextEnds(t *testing.T) {
	const runs = 60
	hits := 0
	for range runs {
		g := &firstOKConnector{lost: make(chan struct{}, 1), firstOK: 1}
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
		// The loop ends ctx itself. A Stop before that would end it from
		// here, possibly between the loop's last check and its Connect.
		<-ctx.Done()
		_ = lc.Stop(context.Background())
		if g.afterDone.Load() > 0 {
			hits++
		}
	}
	if hits > 0 {
		t.Fatalf("%d/%d runs made a connect attempt after the run context ended; want none", hits, runs)
	}
}

// stallingTLSBroker accepts one TLS connection, answers the CONNECT with
// an MQTT 5.0 success CONNACK and then never reads again, so the client's
// send path fills the socket buffers. It returns the broker URL and the
// client TLS config that trusts it.
func stallingTLSBroker(t *testing.T) (string, *tls.Config) {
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

// TestTLSTeardownFailsWaitersPromptly: when a write on a tls:// link fails
// against a peer that stopped reading, the teardown reports the failure and
// signals the lost connection without first waiting for a TLS close_notify
// the peer cannot take.
func TestTLSTeardownFailsWaitersPromptly(t *testing.T) {
	url, tlsCfg := stallingTLSBroker(t)
	cfg := newIntegrationConfig(url, "tls-teardown")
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

// smallBufferBroker is a raw broker: the test owns the server side of each
// socket once the CONNACK has been written.
type smallBufferBroker struct {
	ln    net.Listener
	conns chan net.Conn
}

func newSmallBufferBroker(t *testing.T) *smallBufferBroker {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &smallBufferBroker{ln: ln, conns: make(chan net.Conn, 4)}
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

func (r *smallBufferBroker) url() string { return "tcp://" + r.ln.Addr().String() }

// serveConnack accepts one connection, reads its CONNECT and answers with
// connack. The returned channel yields the socket (nil on failure).
func (r *smallBufferBroker) serveConnack(connack []byte) <-chan net.Conn {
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
	connack50        = []byte{0x20, 0x03, 0x00, 0x00, 0x00}
	connack50Resumed = []byte{0x20, 0x03, 0x01, 0x00, 0x00}
)

// wedgedSendClient connects a client to a broker that answers the CONNACK and
// then never reads, and wedges the send path with a QoS 0 PUBLISH larger
// than the socket buffers, written with no deadline but AckTimeout.
func wedgedSendClient(t *testing.T, ackTimeout time.Duration) *TCPClient {
	t.Helper()
	r := newSmallBufferBroker(t)
	connCh := r.serveConnack(connack50)
	cfg := newIntegrationConfig(r.url(), "stopread")
	cfg.AckTimeout = ackTimeout
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	conn := <-connCh
	if conn == nil {
		t.Fatal("no broker connection")
	}
	t.Cleanup(func() { _ = conn.Close() })
	l := c.link.Load()
	big := bytes.Repeat([]byte{'x'}, 8<<20)
	go func() { _ = c.Publish(context.Background(), "big", big, QoS0, false) }()
	// Wait until the big write holds the send path instead of assuming it
	// does after 300 ms. Nothing else writes on this link meanwhile (the
	// keep-alive interval is 30 s).
	if !lcPoll(5*time.Second, func() bool {
		select {
		case l.sendMu.slot() <- struct{}{}:
			l.sendMu.Unlock()
			return false
		default:
			return true
		}
	}) {
		t.Fatal("the big write never took the send path")
	}
	return c
}

// TestDisconnectHonoursCtxWhenBrokerStopsReading: Disconnect is bounded by
// its ctx; a broker that stopped reading must not hold it for the AckTimeout
// write deadline.
func TestDisconnectHonoursCtxWhenBrokerStopsReading(t *testing.T) {
	c := wedgedSendClient(t, 5*time.Second)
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

// TestPublishHonoursCtxWhenBrokerStopsReading: a QoS 0 Publish is bounded by
// its ctx, also while another write holds the send path; giving up while
// waiting for the send path leaves the link up.
func TestPublishHonoursCtxWhenBrokerStopsReading(t *testing.T) {
	c := wedgedSendClient(t, 5*time.Second)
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

// TestPublishCtxDeadlineBoundsTheWrite: a ctx deadline earlier than
// AckTimeout is the write deadline of the Publish's own write; the cut write
// still tears the link down.
func TestPublishCtxDeadlineBoundsTheWrite(t *testing.T) {
	r := newSmallBufferBroker(t)
	connCh := r.serveConnack(connack50)
	cfg := newIntegrationConfig(r.url(), "ctx-write")
	cfg.AckTimeout = 5 * time.Second
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	conn := <-connCh
	if conn == nil {
		t.Fatal("no broker connection")
	}
	defer func() { _ = conn.Close() }()
	big := bytes.Repeat([]byte{'x'}, 8<<20)
	// Socket buffers differ per OS (a Windows loopback absorbs 8 MB at
	// once), so publish until a write blocks; that one must be cut by the
	// ctx deadline.
	var err error
	for range 16 {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		start := time.Now()
		err = c.Publish(ctx, "big", big, QoS0, false)
		d := time.Since(start)
		cancel()
		// The encode of 8 MB (slow under -race) precedes the write; the
		// bound is well below AckTimeout, not the ctx itself.
		if d > 2500*time.Millisecond {
			t.Fatalf("QoS 0 Publish with a 200ms ctx took %v (err %v, AckTimeout 5s); want the ctx deadline to bound the write",
				d.Round(time.Millisecond), err)
		}
		if err != nil {
			break
		}
	}
	if err == nil {
		t.Fatal("128 MB written to a broker that never reads, no write was cut")
	}
	if !lcPoll(time.Second, func() bool { return !c.IsConnected() }) {
		t.Fatalf("a cut write (err %v) left the link up; the stream may hold a truncated frame", err)
	}
}

// TestConnectHonoursCtxDuringReplay: Connect is bounded by its ctx also while
// it replays a resumed session to a broker that stopped reading, and does not
// establish the session it could not replay.
func TestConnectHonoursCtxDuringReplay(t *testing.T) {
	r := newSmallBufferBroker(t)
	connCh := r.serveConnack(connack50)
	cfg := newIntegrationConfig(r.url(), "replay")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 300
	cfg.AckTimeout = 5 * time.Second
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
	// More stored state than any OS's loopback buffers absorb (a Windows
	// loopback takes 8 MB at once), so the replay's writes block.
	for range 7 {
		id, _, err := c.ids.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		pub := &protocol.PublishPacket{Version: protocol.V50, Topic: "big", QoS: 1, PacketID: id, Payload: big}
		if err := c.store.Save(StoredMessage{ID: id, Kind: StoredPublish, Publish: pub}); err != nil {
			t.Fatal(err)
		}
	}
	_ = conn.Close()
	select {
	case <-c.ConnectionLost():
	case <-time.After(3 * time.Second):
		t.Fatal("no drop")
	}

	// Second connection: Session Present 1, then the broker never reads.
	connCh = r.serveConnack(connack50Resumed)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := c.Connect(ctx)
	d := time.Since(start)
	if conn := <-connCh; conn != nil {
		defer func() { _ = conn.Close() }()
	}
	if d > 3*time.Second {
		t.Fatalf("Connect with a 200ms ctx took %v (err %v, AckTimeout 5s) replaying to a broker that stopped reading; want it bounded by ctx",
			d.Round(time.Millisecond), err)
	}
	if err == nil || c.IsConnected() {
		t.Fatalf("Connect err = %v, connected %v: a session whose replay was cut must not be established", err, c.IsConnected())
	}
	if c.inflightPermits() != 8 {
		t.Fatal("the stored PUBLISHes did not survive the cut replay")
	}
}

// TestDisconnectWithAnEndedCtxStillSendsDisconnect: a ctx that has already
// ended when Disconnect is called (a shutdown passing its cancelled ctx)
// still gets the DISCONNECT on the wire, so the broker does not publish the
// will.
func TestDisconnectWithAnEndedCtxStillSendsDisconnect(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "ended-ctx"))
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

// liveReadLoops counts the live goroutines running a TCPClient read loop.
func liveReadLoops() int {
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

// TestSecondDisconnectWaitsForTheLoops: a Disconnect that finds no current
// link — a second concurrent Disconnect, or one after a drop — still waits,
// bounded by its ctx, for the loops of every earlier link, and reports a ctx
// that ended first instead of returning nil while a read loop still runs a
// handler.
func TestSecondDisconnectWaitsForTheLoops(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "disc-twice"))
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
	if loops := liveReadLoops(); err == nil && loops > 0 {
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

// bookOutbound books one outbound QoS 1 exchange on c the way publishAcked
// does — a send permit, an identifier, a waiter and the stored PUBLISH —
// and returns the identifier and the waiter's channel.
func bookOutbound(t *testing.T, c *TCPClient) (id uint16, ch chan ackResult) {
	t.Helper()
	if _, err := c.quota.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	id, _, err := c.ids.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	ch = c.registerWaiter(id, ackClassPublish)
	pub := &protocol.PublishPacket{Version: c.version, Topic: "t", QoS: 1, PacketID: id}
	if err := c.store.Save(StoredMessage{ID: id, Kind: StoredPublish, Publish: pub}); err != nil {
		t.Fatal(err)
	}
	return id, ch
}

// clientHoldsID reports whether the allocator holds id.
func clientHoldsID(c *TCPClient, id uint16) bool {
	c.ids.mu.Lock()
	defer c.ids.mu.Unlock()
	return c.ids.used[id>>6]&(uint64(1)<<(id&63)) != 0
}

// TestTerminalAckSignalsTheWaiterBeforeFreeingTheIdentifier: the read loop
// resolves an exchange's waiter before it frees the identifier and the send
// permit — the order requestAck and publishAcked use — so a Publish that
// acquires the freed identifier cannot register a waiter the old
// acknowledgement then resolves.
func TestTerminalAckSignalsTheWaiterBeforeFreeingTheIdentifier(t *testing.T) {
	for _, tc := range []struct {
		name string
		ack  func(c *TCPClient, l *link, id uint16)
	}{
		{"PUBACK", func(c *TCPClient, l *link, id uint16) {
			c.completeOutbound(l, id, StoredPublish, ackResult{})
		}},
		{"PUBREC failure", func(c *TCPClient, l *link, id uint16) {
			c.handlePubrec(l, &protocol.AckPacket{
				Version: c.version, Type: protocol.Pubrec, PacketID: id,
				ReasonCode: protocol.UnspecifiedError,
			}, "")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewTCPClient(newIntegrationConfig("tcp://127.0.0.1:1", "order"))
			c.quota.reset(1)
			l := newPipeLink(t, c, nil, nil)
			l.quotaGen, l.idGen = c.quota.generation(), c.ids.generation()
			id, ch := bookOutbound(t, c)

			// Hold the waiter table: the ack handler blocks where it signals
			// the waiter. Nothing may be freed before that point.
			c.waitersMu.Lock()
			done := make(chan struct{})
			go func() { defer close(done); tc.ack(c, l, id) }()
			freed := lcPoll(200*time.Millisecond, func() bool { return !clientHoldsID(c, id) })
			c.quota.mu.Lock()
			avail := c.quota.avail
			c.quota.mu.Unlock()
			c.waitersMu.Unlock()
			<-done
			if freed {
				t.Fatalf("identifier %d freed before its waiter was signalled; want the waiter resolved first", id)
			}
			if avail != 0 {
				t.Fatalf("send permit released before the waiter was signalled; want the waiter resolved first")
			}
			select {
			case <-ch:
			default:
				t.Fatal("waiter not signalled")
			}
			if clientHoldsID(c, id) {
				t.Fatal("identifier not freed after the waiter was signalled")
			}
		})
	}
}

// containsGatedStore blocks the first armed Contains until gate is closed, so a
// test can hold a read loop inside its store lookup.
type containsGatedStore struct {
	SessionStore
	armed   atomic.Bool
	entered chan struct{}
	gate    chan struct{}
	once    sync.Once
}

func (g *containsGatedStore) Contains(id uint16, kind StoredKind) bool {
	if g.armed.Load() {
		g.once.Do(func() {
			close(g.entered)
			<-g.gate
		})
	}
	return g.SessionStore.(containsStore).Contains(id, kind)
}

// TestStaleAckAcrossAResumedReconnectKeepsTheReplayedExchange: a read loop
// that took a PUBACK off its link and is held in the store lookup while the
// link is torn down and a reconnect resumes the session must not complete the
// exchange the new session has just replayed: the stored entry, its
// identifier and its permit belong to the new session from the moment it
// counts them.
func TestStaleAckAcrossAResumedReconnectKeepsTheReplayedExchange(t *testing.T) {
	cfg := newIntegrationConfig("tcp://127.0.0.1:1", "stale-ack")
	cfg.CleanStart = false
	cfg.SessionExpirySeconds = 300
	c := NewTCPClient(cfg)
	gs := &containsGatedStore{SessionStore: c.store, entered: make(chan struct{}), gate: make(chan struct{})}
	c.store = gs
	c.established = true
	const rm = 4
	c.quota.reset(rm)
	l1 := newPipeLink(t, c, nil, nil)
	l1.quotaGen, l1.idGen = c.quota.generation(), c.ids.generation()
	c.link.Store(l1)
	id, _ := bookOutbound(t, c)

	gs.armed.Store(true)
	acked := make(chan struct{})
	go func() { defer close(acked); c.completeOutbound(l1, id, StoredPublish, ackResult{}) }()
	<-gs.entered

	// Teardown and a resumed reconnect, as Connect runs them under connMu.
	var replayed []StoredMessage
	resumed := make(chan struct{})
	go func() {
		defer close(resumed)
		c.connMu.Lock()
		defer c.connMu.Unlock()
		c.teardownLink(l1, false)
		res := ConnectResult{SessionPresent: true, ReceiveMaximum: rm, MaximumQoS: QoS2, RetainAvailable: true}
		c.applySession(res)
		replayed, _ = c.store.All() // what replaySession puts on the wire
		l2 := newPipeLink(t, c, nil, nil)
		l2.quotaGen, l2.idGen = c.quota.generation(), c.ids.generation()
		c.link.Store(l2)
	}()
	time.Sleep(100 * time.Millisecond)
	close(gs.gate)
	<-acked
	<-resumed

	for _, m := range replayed {
		if m.Kind != StoredPublish || m.ID != id {
			continue
		}
		if !c.storeContains(id, StoredPublish) {
			t.Fatalf("the stale PUBACK deleted stored PUBLISH %d after the new session replayed it; want it kept", id)
		}
		if !clientHoldsID(c, id) {
			t.Fatalf("the stale PUBACK freed identifier %d while the new session's DUP uses it; want it held", id)
		}
	}
	c.quota.mu.Lock()
	avail := c.quota.avail
	c.quota.mu.Unlock()
	if got := avail + c.inflightPermits(); got != rm {
		t.Fatalf("free permits %d + in flight %d = %d, want Receive Maximum %d", avail, c.inflightPermits(), got, rm)
	}
}

// clientIDsInUse counts the identifiers the allocator holds.
func clientIDsInUse(c *TCPClient) int {
	c.ids.mu.Lock()
	defer c.ids.mu.Unlock()
	n := 0
	for _, w := range &c.ids.used {
		for ; w != 0; w &= w - 1 {
			n++
		}
	}
	return n
}

// TestUnansweredUnsubscribeKeepsItsIdentifierUntilTheAck: an UNSUBSCRIBE
// whose caller gave up (ctx or AckTimeout) keeps its packet identifier until
// the UNSUBACK arrives or the connection ends; reused earlier, a late
// UNSUBACK would resolve another request that holds it ([MQTT-2.2.1-3]).
func TestUnansweredUnsubscribeKeepsItsIdentifierUntilTheAck(t *testing.T) {
	for _, end := range []string{"late UNSUBACK", "connection lost"} {
		t.Run(end, func(t *testing.T) {
			b := newMockBroker(t)
			c := NewTCPClient(newIntegrationConfig(b.URL(), "unsub-id"))
			mustConnect(t, c)
			defer func() { _ = c.Disconnect(context.Background()) }()
			b.DropNextUnsuback(1)
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			defer cancel()
			if err := c.Unsubscribe(ctx, "cmd/#"); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Unsubscribe err = %v, want context.DeadlineExceeded", err)
			}
			if n := clientIDsInUse(c); n != 1 {
				t.Fatalf("%d identifiers held after the caller gave up, want 1: the UNSUBSCRIBE is still unanswered", n)
			}
			id := uint16(0)
			for i := 1; i < packetIDSpace; i++ {
				if clientHoldsID(c, uint16(i)) {
					id = uint16(i)
					break
				}
			}
			switch end {
			case "late UNSUBACK":
				if err := b.InjectRawFrame([]byte{0xB0, 0x04, byte(id >> 8), byte(id), 0x00, 0x00}); err != nil {
					t.Fatal(err)
				}
			default:
				b.InjectTCPReset()
			}
			if !lcPoll(2*time.Second, func() bool { return clientIDsInUse(c) == 0 }) {
				t.Fatalf("identifier %d still held after the %s; want it freed", id, end)
			}
		})
	}
}
