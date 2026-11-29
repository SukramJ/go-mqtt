// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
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
