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
