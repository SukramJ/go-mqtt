// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

// Regression tests for the phase-3 review rows the implementer closed.

import (
	"bufio"
	"io"
	"net"
	"testing"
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
