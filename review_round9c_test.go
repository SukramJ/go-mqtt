// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

// Review phase 4, run 1: the coordinator's regression tests. Helpers carry
// the r9c prefix (the implementer's carry r9i).

import (
	"context"
	"errors"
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
	time.Sleep(30 * time.Millisecond)
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Millisecond)
	_, stall, err = q.acquireWithin(ctx, 20*time.Millisecond)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) || !stall.stalled {
		t.Fatalf("quota without progress for 30 ms, limit 20 ms: err = %v, stall = %+v; want DeadlineExceeded, stalled", err, stall)
	}
	q.seed(1, 1, 0) // a reconnect re-seeds: progress
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Millisecond)
	_, stall, _ = q.acquireWithin(ctx, 20*time.Millisecond)
	cancel()
	if stall.stalled {
		t.Fatal("a freshly seeded quota was reported stalled")
	}
}
