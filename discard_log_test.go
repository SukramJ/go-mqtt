// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

import (
	"context"
	"log/slog"
	"testing"

	"sukramj.dev/go-mqtt/protocol"
)

// TestDiscardedMessagesAreLogged: unacknowledged messages a connect drops
// with the former session are counted in one log line; without any there is
// none.
func TestDiscardedMessagesAreLogged(t *testing.T) {
	b := newMockBroker(t)
	logs := &countingLog{}
	cfg := newIntegrationConfig(b.URL(), "discard-log")
	cfg.CleanStart = true
	cfg.Logger = slog.New(slog.NewTextHandler(logs, nil))
	c := NewTCPClient(cfg)
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	if n := logs.count("mqtt.tcp.unacknowledged_discarded"); n != 0 {
		t.Fatalf("logged %d times with nothing to discard", n)
	}
	p := &protocol.PublishPacket{Version: protocol.V50, Topic: "t", QoS: 1, PacketID: 9}
	if err := c.store.Save(StoredMessage{ID: 9, Kind: StoredPublish, Publish: p}); err != nil {
		t.Fatal(err)
	}
	reconnect(t, c)
	if n := logs.count("mqtt.tcp.unacknowledged_discarded messages=1"); n != 1 {
		t.Fatalf("logged %d times, want once\n%s", n, logs)
	}
}
