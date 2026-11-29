// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

// Review phase 2 regressions: error values on the write path.

import (
	"context"
	"errors"
	"testing"

	"sukramj.dev/go-mqtt/protocol"
)

// TestPublishOnATornDownLinkReportsConnectionLost (MQ-P2-err-105): a
// Publish that loaded the link just before a teardown closed it reports
// ErrConnectionLost, not the raw socket error, and leaves no stored entry,
// identifier or permit behind.
func TestPublishOnATornDownLinkReportsConnectionLost(t *testing.T) {
	b := newMockBroker(t)
	c := NewTCPClient(newIntegrationConfig(b.URL(), "r7-stale-link"))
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
