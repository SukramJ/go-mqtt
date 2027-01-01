// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

import (
	"context"
	"errors"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// TestRefusedResubscribeIsTriedAgain: a broker that refuses a replayed
// SUBSCRIBE for a moment, as one whose authorization backend is still
// starting, is asked again on the same link.
func TestRefusedResubscribeIsTriedAgain(t *testing.T) {
	b := newSubackScript(t)
	cfg := newIntegrationConfig("tcp://"+b.ln.Addr().String(), "resub-retry")
	cfg.AckTimeout = 200 * time.Millisecond
	c := NewTCPClient(cfg)
	c.subs = []subscription{{filter: "cmd", options: protocol.SubscribeOptions{QoS: 1}, handler: func(*Message) {}, token: 1}}
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	b.next(t).suback(t, byte(protocol.NotAuthorized))
	select {
	case s := <-b.subs:
		if s.sub.Filter != "cmd" || s.sub.Options.QoS != 1 {
			t.Errorf("second SUBSCRIBE = %+v", s.sub)
		}
		s.suback(t, 1)
	case <-time.After(10 * time.Second):
		t.Fatalf("no second SUBSCRIBE within 10 s; the client is connected: %v", c.IsConnected())
	}
	// Granted now: no third one.
	time.Sleep(2*resubscribeRetryInitial + 500*time.Millisecond)
	b.none(t, c)
}

// TestRefusedResubscribeEndsWithTheRegistration: once Unsubscribe was called
// the refused subscription is not asked for again, neither while the
// UNSUBSCRIBE is unanswered nor after it.
func TestRefusedResubscribeEndsWithTheRegistration(t *testing.T) {
	b := newSubackScript(t)
	cfg := newIntegrationConfig("tcp://"+b.ln.Addr().String(), "resub-leave")
	cfg.AckTimeout = 1500 * time.Millisecond // the script never answers an UNSUBSCRIBE
	c := NewTCPClient(cfg)
	c.subs = []subscription{{filter: "cmd", options: protocol.SubscribeOptions{QoS: 1}, handler: func(*Message) {}, token: 1}}
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	b.next(t).suback(t, byte(protocol.NotAuthorized))
	if err := c.Unsubscribe(context.Background(), "cmd"); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("Unsubscribe = %v, want ErrAckTimeout", err)
	}
	time.Sleep(2*resubscribeRetryInitial + 500*time.Millisecond)
	b.none(t, c)
}

// TestRefusedResubscribeWaitsForANewerSubscribe: while a newer Subscribe for
// the filter is in flight the old registration is not asked for; when that
// one fails, it is again.
func TestRefusedResubscribeWaitsForANewerSubscribe(t *testing.T) {
	b := newSubackScript(t)
	cfg := newIntegrationConfig("tcp://"+b.ln.Addr().String(), "resub-newer")
	c := NewTCPClient(cfg)
	c.subs = []subscription{{filter: "cmd", options: protocol.SubscribeOptions{QoS: 1}, handler: func(*Message) {}, token: 1}}
	c.subSeq = 1
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	b.next(t).suback(t, byte(protocol.NotAuthorized))
	done := make(chan error, 1)
	go func() {
		_, err := c.Subscribe(context.Background(), "cmd", QoS2, func(*Message) {})
		done <- err
	}()
	newer := b.next(t)
	if newer.sub.Options.QoS != 2 {
		t.Fatalf("SUBSCRIBE = %+v, want the newer one", newer.sub)
	}
	select {
	case s := <-b.subs:
		t.Fatalf("SUBSCRIBE %+v while a newer one is in flight", s.sub)
	case <-time.After(resubscribeRetryInitial + 500*time.Millisecond):
	}
	newer.suback(t, byte(protocol.NotAuthorized))
	if err := assertReceive(t, done, 5*time.Second); err == nil {
		t.Fatal("the newer Subscribe succeeded")
	}
	select {
	case s := <-b.subs:
		if s.sub.Options.QoS != 1 {
			t.Errorf("SUBSCRIBE = %+v, want the old registration", s.sub)
		}
		s.suback(t, 1)
	case <-time.After(10 * time.Second):
		t.Fatal("the old registration was not asked for again")
	}
}

// TestUnansweredResubscribeIsTriedAgain: a SUBSCRIBE the broker never answers
// is followed by another one; the grant of that one ends the attempts.
func TestUnansweredResubscribeIsTriedAgain(t *testing.T) {
	b := newSubackScript(t)
	cfg := newIntegrationConfig("tcp://"+b.ln.Addr().String(), "resub-silent-retry")
	cfg.AckTimeout = 200 * time.Millisecond
	c := NewTCPClient(cfg)
	c.subs = []subscription{{filter: "cmd", options: protocol.SubscribeOptions{QoS: 1}, handler: func(*Message) {}, token: 1}}
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	first, second := b.next(t), b.next(t)
	if second.conn != first.conn || second.id == first.id || second.sub.Filter != "cmd" {
		t.Fatalf("second SUBSCRIBE = %+v after %+v", second, first)
	}
	second.suback(t, 1)
	time.Sleep(2*resubscribeRetryInitial + 500*time.Millisecond)
	b.none(t, c)
}
