// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

// A link that is torn down, or replaced, under a caller: the error a Publish
// reports and the warning about a handler that still blocks an earlier link.

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// TestPublishOnATornDownLinkReportsConnectionLost: a Publish that loaded the
// link just before a teardown closed it reports ErrConnectionLost, not the
// raw socket error, and leaves no stored entry, identifier or permit behind.
func TestPublishOnATornDownLinkReportsConnectionLost(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "stale-link"))
	mustConnect(t, c)
	l := c.link.Load()
	c.teardownLink(l, false)
	c.quota.reset(10) // as a reconnect does before the stale goroutine resumes
	for _, qos := range []byte{0, 1} {
		pkt := &protocol.PublishPacket{Version: protocol.V50, Topic: "t", QoS: qos}
		var err error
		if qos == 0 {
			err = c.writeFrame(l, pkt.Encode)
		} else {
			err = c.publishAcked(context.Background(), l, pkt)
		}
		if !errors.Is(err, ErrConnectionLost) {
			t.Errorf("QoS %d on a torn-down link: err = %v (%T), want ErrConnectionLost", qos, err, err)
		}
	}
	if got := quotaAvail(c.quota); got != 10 {
		t.Errorf("quota avail = %d, want 10", got)
	}
	if msgs, _ := c.store.All(); len(msgs) != 0 {
		t.Errorf("store holds %d entries, want 0", len(msgs))
	}
}

// TestReconnectBehindABlockedHandlerIsLogged: a connect while an earlier
// link's read loop is still inside a handler says so.
func TestReconnectBehindABlockedHandlerIsLogged(t *testing.T) {
	b := newMockBroker(t)
	logs := &syncLog{}
	cfg := newIntegrationConfig(b.URL(), "blocked")
	cfg.Logger = slog.New(slog.NewTextHandler(logs, nil))
	c := NewTCPClient(cfg)
	c.pingInterval = 40 * time.Millisecond
	mustConnect(t, c)
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	if _, err := c.Subscribe(context.Background(), "blk", QoS0, func(*Message) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if err := b.InjectPublish("blk", []byte("x"), 0, false, nil); err != nil {
		t.Fatal(err)
	}
	<-entered
	select {
	case <-c.ConnectionLost():
	case <-time.After(3 * time.Second):
		t.Fatal("the watchdog did not drop the link behind the blocked handler")
	}
	mustConnect(t, c)
	close(release)
	_ = c.Disconnect(context.Background())
	if !strings.Contains(logs.String(), "mqtt.tcp.previous_loops_running") {
		t.Fatalf("reconnect behind a running handler not logged: %q", logs.String())
	}
}
