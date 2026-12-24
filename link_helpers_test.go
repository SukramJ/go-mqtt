// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

// Helpers for tests that work on a bare link or need to know when a frame has
// been handled.

import (
	"bufio"
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// newPipeLink builds a hand-made link through the production constructor, over
// one end of an in-memory pipe that nothing reads: writes go to w (io.Discard
// when nil), reads come from r (the pipe when nil). The pipe gives writeFrame
// a socket to set its deadlines on, as a dialed link has.
func newPipeLink(tb testing.TB, c *TCPClient, r io.Reader, w io.Writer) *link {
	tb.Helper()
	conn, peer := net.Pipe()
	tb.Cleanup(func() { _ = conn.Close(); _ = peer.Close() })
	if r == nil {
		r = conn
	}
	if w == nil {
		w = io.Discard
	}
	return c.newLink(conn, bufio.NewReader(r), bufio.NewWriter(w))
}

// markerTopic is the topic publishMarker publishes on; tests that count
// b.Published() leave it out.
const markerTopic = "test/marker"

// publishMarker publishes a QoS 0 marker and waits until the mock recorded it.
// The mock reads one connection in order, so everything the client wrote
// before the marker has been recorded by then.
func publishMarker(t *testing.T, b *mockBroker, c *TCPClient) {
	t.Helper()
	before := countPublished(b, markerTopic)
	if err := c.Publish(context.Background(), markerTopic, nil, QoS0, false); err != nil {
		t.Fatalf("marker publish: %v", err)
	}
	if !lcPoll(5*time.Second, func() bool { return countPublished(b, markerTopic) > before }) {
		t.Fatal("the mock never recorded the marker PUBLISH")
	}
}

// countPublished counts the PUBLISHes the mock recorded on topic.
func countPublished(b *mockBroker, topic string) int {
	n := 0
	for _, p := range b.Published() {
		if p.Topic == topic {
			n++
		}
	}
	return n
}

// readLoopBarrier returns once the client's read loop has handled every
// frame the mock sent before this call: it subscribes a handler, injects a
// QoS 0 PUBLISH behind those frames and waits for the handler (the read
// loop handles frames in order). Anything the read loop wrote while
// handling them is on the wire by then; publishMarker makes the mock record it.
func readLoopBarrier(t *testing.T, b *mockBroker, c *TCPClient) {
	t.Helper()
	const topic = "test/barrier"
	seen := make(chan struct{}, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.Subscribe(ctx, topic, QoS0, func(*Message) {
		select {
		case seen <- struct{}{}:
		default:
		}
	}); err != nil {
		t.Fatalf("barrier subscribe: %v", err)
	}
	if err := b.InjectPublish(topic, nil, 0, false, nil); err != nil {
		t.Fatalf("barrier publish: %v", err)
	}
	select {
	case <-seen:
	case <-ctx.Done():
		t.Fatal("the read loop never reached the barrier PUBLISH")
	}
}
