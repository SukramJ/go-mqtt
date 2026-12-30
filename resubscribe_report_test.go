// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// TestUnansweredResubscribeIsReported: a broker that does not answer a
// replayed SUBSCRIBE within AckTimeout is reported with ErrAckTimeout; a
// refusal that arrives later is still reported, and the identifier is held
// until then.
func TestUnansweredResubscribeIsReported(t *testing.T) {
	b := newSubackScript(t)
	reports := make(chan error, 4)
	cfg := newIntegrationConfig("tcp://"+b.ln.Addr().String(), "resub-silent")
	cfg.AckTimeout = 200 * time.Millisecond
	cfg.OnResubscribeError = func(filter string, err error) {
		if filter != "cmd" {
			t.Errorf("report for %q", filter)
		}
		reports <- err
	}
	logs := &countingLog{}
	cfg.Logger = slog.New(slog.NewTextHandler(logs, nil))
	c := NewTCPClient(cfg)
	c.subs = []subscription{{filter: "cmd", options: protocol.SubscribeOptions{QoS: 1}, handler: func(*Message) {}, token: 1}}
	mustConnect(t, c)
	defer func() { _ = c.Disconnect(context.Background()) }()
	sub := b.next(t)
	if err := assertReceive(t, reports, 5*time.Second); !errors.Is(err, ErrAckTimeout) {
		t.Fatalf("report = %v, want ErrAckTimeout", err)
	}
	if n := logs.count("mqtt.tcp.resubscribe_unanswered"); n != 1 {
		t.Fatalf("resubscribe_unanswered logged %d times, want 1", n)
	}
	if n := clientIDsInUse(c); n != 1 {
		t.Fatalf("%d identifiers in use while the SUBACK is outstanding, want 1", n)
	}
	sub.suback(t, byte(protocol.NotAuthorized))
	var re *ReasonError
	if err := assertReceive(t, reports, 5*time.Second); !errors.As(err, &re) || re.Code != protocol.NotAuthorized {
		t.Fatalf("late refusal reported as %v, want a *ReasonError with 0x87", err)
	}
	if n := clientIDsInUse(c); n != 0 {
		t.Fatalf("%d identifiers in use after the SUBACK, want 0", n)
	}
}

// TestLowerQoSAfterAReconnectIsLogged: a replayed subscription granted
// below what Subscribe was granted is logged; the same grant as before is
// not, also when it was already below the requested QoS.
func TestLowerQoSAfterAReconnectIsLogged(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, after byte
		want          int
	}{
		{"lower", 1, 0, 1},
		{"same as before", 1, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newMockBroker(t)
			logs := &countingLog{}
			cfg := newIntegrationConfig(b.URL(), "resub-qos")
			cfg.Logger = slog.New(slog.NewTextHandler(logs, nil))
			c := NewTCPClient(cfg)
			mustConnect(t, c)
			defer func() { _ = c.Disconnect(context.Background()) }()
			b.GrantQoS(tc.before)
			if _, err := c.Subscribe(context.Background(), "cmd", QoS2, func(*Message) {}); err != nil {
				t.Fatal(err)
			}
			b.GrantQoS(tc.after)
			reconnect(t, c)
			// The replay is settled once its identifier is free.
			deadline := time.Now().Add(5 * time.Second)
			for clientIDsInUse(c) != 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			_ = c.Disconnect(context.Background()) // waits for the goroutine that logs
			if n := logs.count("mqtt.tcp.resubscribe_qos_lowered"); n != tc.want {
				t.Fatalf("resubscribe_qos_lowered logged %d times, want %d\n%s", n, tc.want, logs)
			}
			if tc.want == 1 && !strings.Contains(logs.String(), "granted=0 before=1") {
				t.Fatalf("the line lacks the two QoS values:\n%s", logs)
			}
		})
	}
}
