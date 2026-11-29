// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

// Regression tests for the phase-3 review rows the implementer closed.

import (
	"bufio"
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// r8iLink builds a hand-made link through the production constructor
// (MQ-P3-test-04), over one end of an in-memory pipe that nothing reads:
// writes go to w (io.Discard when nil), reads come from r (the pipe when
// nil). The pipe gives writeFrame a socket to set its deadlines on, as a
// dialed link has.
func r8iLink(t testing.TB, c *TCPClient, r io.Reader, w io.Writer) *link {
	t.Helper()
	conn, peer := net.Pipe()
	t.Cleanup(func() { _ = conn.Close(); _ = peer.Close() })
	if r == nil {
		r = conn
	}
	if w == nil {
		w = io.Discard
	}
	return c.newLink(conn, bufio.NewReader(r), bufio.NewWriter(w))
}

// r8iMarkerTopic is the topic r8iMarker publishes on; tests that count
// b.Published() leave it out.
const r8iMarkerTopic = "r8i/marker"

// r8iMarker publishes a QoS 0 marker and waits until the mock recorded it.
// The mock reads one connection in order, so everything the client wrote
// before the marker has been recorded by then (barrier B2 of MQ-P3-test-09).
func r8iMarker(t *testing.T, b *mockBroker, c *TCPClient) {
	t.Helper()
	before := r8iCountTopic(b, r8iMarkerTopic)
	if err := c.Publish(context.Background(), r8iMarkerTopic, nil, QoS0, false); err != nil {
		t.Fatalf("marker publish: %v", err)
	}
	if !lcPoll(5*time.Second, func() bool { return r8iCountTopic(b, r8iMarkerTopic) > before }) {
		t.Fatal("the mock never recorded the marker PUBLISH")
	}
}

// r8iCountTopic counts the PUBLISHes the mock recorded on topic.
func r8iCountTopic(b *mockBroker, topic string) int {
	n := 0
	for _, p := range b.Published() {
		if p.Topic == topic {
			n++
		}
	}
	return n
}
