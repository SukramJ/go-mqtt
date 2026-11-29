// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

// Fuzz targets for the client's read path: a hostile broker (or a man in
// the middle on tcp://) controls every byte the client reads after
// CONNECT. The protocol package fuzzes the codec in isolation; these
// targets drive the client's state machine with those bytes: readLoop and
// handleFrame (pump.go), the inbound topic-alias table, the inbound QoS 2
// dedup state and PUBREL, acknowledgements for known and unknown packet
// identifiers, SUBACK/UNSUBACK waiters, DISCONNECT/AUTH, and the CONNACK
// negotiation of Connect.
//
// Invariants: no panic; the read loop never exits without tearing its
// link down, and never tears it down while reporting "carry on"; the
// alias table never exceeds the advertised Topic Alias Maximum nor holds
// an empty topic; the send quota plus the outbound exchanges still in
// flight always equals the session's Receive Maximum (no permit created or
// lost by a peer's acknowledgements); after teardown no waiter is left
// registered; the link's goroutines end after Disconnect.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

const (
	fuzzAliasMax   = 4
	fuzzReceiveMax = 8
	fuzzMaxPacket  = 1 << 16
)

// fuzzSeedIDs are the outbound packet identifiers newFuzzSession leaves in
// flight: 1, 2 QoS 1 PUBLISH; 3, 4 QoS 2 PUBLISH; 5 QoS 2 past PUBREC
// (StoredPubrel); 6 a SUBSCRIBE and 7 an UNSUBSCRIBE awaiting their acks.
const (
	fuzzIDPub1 = iota + 1
	fuzzIDPub1b
	fuzzIDPub2
	fuzzIDPub2b
	fuzzIDPubrel
	fuzzIDSub
	fuzzIDUnsub
)

func fuzzLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// newFuzzSession builds a client with an established-looking session over
// a bare link reading stream: the quota sized to fuzzReceiveMax, five
// outbound QoS>0 exchanges in flight with their waiters, two request
// waiters, and two subscriptions (one plain "#", one stamped with a
// Subscription Identifier) whose handlers check what reaches them.
func newFuzzSession(t *testing.T, v protocol.Version, stream []byte) (*TCPClient, *link) {
	t.Helper()
	c := NewTCPClient(TCPConfig{
		BrokerURL:         "tcp://127.0.0.1:1",
		ClientID:          "fuzz",
		ProtocolVersion:   v,
		CleanStart:        true,
		TopicAliasMaximum: fuzzAliasMax,
		MaximumPacketSize: fuzzMaxPacket,
		MaxInflight:       fuzzReceiveMax, // the v3.1.1 quota size
		Logger:            fuzzLogger(),
	})
	c.applySession(ConnectResult{ReceiveMaximum: fuzzReceiveMax})

	for id := uint16(fuzzIDPub1); id <= fuzzIDUnsub; id++ {
		got, _, err := c.ids.Acquire()
		if err != nil || got != id {
			t.Fatalf("seed id: got %d, %v; want %d", got, err, id)
		}
	}
	for id := uint16(fuzzIDPub1); id <= fuzzIDPubrel; id++ {
		if _, err := c.quota.acquire(context.Background()); err != nil {
			t.Fatalf("seed quota: %v", err)
		}
		msg := StoredMessage{ID: id, Kind: StoredPublish, Publish: &protocol.PublishPacket{
			Version: v, Topic: "out/t", Payload: []byte("x"), QoS: 1, PacketID: id,
		}}
		switch id {
		case fuzzIDPub2, fuzzIDPub2b:
			msg.Publish.QoS = 2
		case fuzzIDPubrel:
			msg = StoredMessage{ID: id, Kind: StoredPubrel}
		}
		if err := c.store.Save(msg); err != nil {
			t.Fatalf("seed store: %v", err)
		}
		c.registerWaiter(id, ackClassPublish)
	}
	c.registerWaiter(fuzzIDSub, ackClassSuback)
	c.registerWaiter(fuzzIDUnsub, ackClassUnsuback)

	check := func(m *Message) {
		if m == nil {
			t.Fatal("handler got a nil *Message")
		}
		if m.Topic == "" {
			t.Fatal("handler got an empty topic: an alias was not resolved")
		}
		if m.QoS > QoS2 {
			t.Fatalf("handler got QoS %d", m.QoS)
		}
	}
	c.subs = []subscription{
		{filter: "#", handler: check, token: 1},
		{filter: "s/#", handler: check, token: 2, subID: 7},
	}

	l := &link{
		r:          bufio.NewReader(bytes.NewReader(stream)),
		w:          bufio.NewWriter(io.Discard),
		stop:       make(chan struct{}),
		aliases:    make(map[uint16]string),
		inboundMax: c.inboundMax,
		quotaGen:   c.quota.generation(),
		idGen:      c.ids.generation(),
	}
	c.link.Store(l)
	return c, l
}

// fuzzVersion maps a fuzzer byte onto the two dialects.
func fuzzVersion(b byte) protocol.Version {
	if b&1 == 1 {
		return protocol.V311
	}
	return protocol.V50
}

// inflight counts the outbound exchanges that hold a send-quota permit.
func fuzzInflight(t *testing.T, c *TCPClient) int {
	t.Helper()
	all, err := c.store.All()
	if err != nil {
		t.Fatalf("store.All: %v", err)
	}
	n := 0
	for _, m := range all {
		if m.Kind == StoredPublish || m.Kind == StoredPubrel {
			n++
		}
	}
	return n
}

// checkLiveInvariants asserts what must hold while the link is up.
func checkLiveInvariants(t *testing.T, c *TCPClient, l *link) {
	t.Helper()
	if len(l.aliases) > fuzzAliasMax {
		t.Fatalf("alias table holds %d entries, advertised maximum %d", len(l.aliases), fuzzAliasMax)
	}
	for a, topic := range l.aliases {
		if a == 0 || a > fuzzAliasMax || topic == "" {
			t.Fatalf("alias table entry %d=%q is invalid", a, topic)
		}
	}
	if avail, in := quotaAvail(c.quota), fuzzInflight(t, c); avail+in != fuzzReceiveMax {
		t.Fatalf("send quota %d + in flight %d != Receive Maximum %d: a peer ack created or lost a permit",
			avail, in, fuzzReceiveMax)
	}
}

// checkTornDown asserts what must hold once the link is gone.
func checkTornDown(t *testing.T, c *TCPClient, l *link) {
	t.Helper()
	if !isStopping(l) {
		t.Fatal("read loop returned without tearing its link down")
	}
	if c.link.Load() != nil {
		t.Fatal("torn-down link is still the client's current link")
	}
	c.waitersMu.Lock()
	n := len(c.waiters)
	c.waitersMu.Unlock()
	if n != 0 {
		t.Fatalf("%d waiters left registered after teardown", n)
	}
}

// FuzzClientReadLoop feeds an arbitrary inbound byte stream through the
// production readLoop over a bare link. The stream ends in EOF, so every
// input ends in a teardown; the target checks it is complete.
func FuzzClientReadLoop(f *testing.F) {
	for _, s := range fuzzClientSeeds(f) {
		f.Add(byte(0), s)
		f.Add(byte(1), s)
	}
	f.Fuzz(func(t *testing.T, ver byte, stream []byte) {
		c, l := newFuzzSession(t, fuzzVersion(ver), stream)
		l.wg.Add(1)
		c.readLoop(l)
		if len(l.aliases) > fuzzAliasMax {
			t.Fatalf("alias table holds %d entries, advertised maximum %d", len(l.aliases), fuzzAliasMax)
		}
		checkTornDown(t, c, l)
	})
}

// FuzzClientFrameSequence steps the same stream frame by frame through
// readLoop's own sequence (ReadFrame, ValidateFlags, handleFrame) and
// checks the session invariants after every frame: handleFrame's return
// must agree with the link's state, and the quota accounting must hold.
func FuzzClientFrameSequence(f *testing.F) {
	for _, s := range fuzzClientSeeds(f) {
		f.Add(byte(0), s)
		f.Add(byte(1), s)
	}
	f.Fuzz(func(t *testing.T, ver byte, stream []byte) {
		c, l := newFuzzSession(t, fuzzVersion(ver), stream)
		checkLiveInvariants(t, c, l)
		for {
			frame, err := protocol.ReadFrame(l.r, l.inboundMax)
			if err != nil {
				return
			}
			if err := frame.ValidateFlags(); err != nil {
				return
			}
			goOn := c.handleFrame(l, frame)
			if goOn == isStopping(l) {
				t.Fatalf("handleFrame(%s) returned %v with the link stopping=%v",
					frame.PacketType(), goOn, isStopping(l))
			}
			if !goOn {
				checkTornDown(t, c, l)
				return
			}
			checkLiveInvariants(t, c, l)
		}
	})
}

// FuzzClientBrokerStream connects a real client to the scripted mock
// broker over TCP, injects the stream verbatim after CONNACK, then
// disconnects. The link's read and keep-alive goroutines must end.
func FuzzClientBrokerStream(f *testing.F) {
	for _, s := range fuzzClientSeeds(f) {
		f.Add(byte(0), s)
		f.Add(byte(1), s)
	}
	f.Fuzz(func(t *testing.T, ver byte, stream []byte) {
		b := newMockBroker(t)
		cfg := newIntegrationConfig(b.URL(), "fuzz-stream")
		cfg.ProtocolVersion = ProtocolV50
		if fuzzVersion(ver) == protocol.V311 {
			cfg.ProtocolVersion = ProtocolV311
		}
		cfg.TopicAliasMaximum = fuzzAliasMax
		cfg.MaximumPacketSize = fuzzMaxPacket
		cfg.Logger = fuzzLogger()
		c := NewTCPClient(cfg)
		mustConnect(t, c)
		l := c.link.Load()
		if l == nil {
			t.Fatal("connected client has no link")
		}
		if err := b.InjectRawFrame(stream); err != nil && !errors.Is(err, errMockNotConnected) {
			t.Logf("inject: %v", err) // the client may already have closed the socket
		}
		// Let the read loop consume what it can before the teardown races it.
		time.Sleep(time.Millisecond)
		_ = c.Disconnect(context.Background())
		waitLinkDone(t, l)
		if len(l.aliases) > fuzzAliasMax {
			t.Fatalf("alias table holds %d entries, advertised maximum %d", len(l.aliases), fuzzAliasMax)
		}
		if c.IsConnected() {
			t.Fatal("client reports connected after Disconnect")
		}
	})
}

// FuzzClientConnack answers the client's CONNECT with an arbitrary byte
// stream (a CONNACK and whatever follows) and closes the socket. Connect
// must either fail without leaving a link or succeed with a session whose
// negotiated limits are usable; either way no goroutine of the link
// survives.
func FuzzClientConnack(f *testing.F) {
	for _, s := range fuzzConnackSeeds(f) {
		f.Add(byte(0), s)
		f.Add(byte(1), s)
	}
	f.Fuzz(func(t *testing.T, ver byte, stream []byte) {
		var lc net.ListenConfig
		ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() { _ = ln.Close() }()
		served := make(chan struct{})
		go func() {
			defer close(served)
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			if _, err := protocol.ReadFrame(bufio.NewReader(conn), fuzzMaxPacket); err != nil {
				return
			}
			_, _ = conn.Write(stream)
		}()

		cfg := newIntegrationConfig("tcp://"+ln.Addr().String(), "fuzz-connack")
		cfg.ProtocolVersion = ProtocolV50
		if fuzzVersion(ver) == protocol.V311 {
			cfg.ProtocolVersion = ProtocolV311
		}
		cfg.Logger = fuzzLogger()
		c := NewTCPClient(cfg)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err = c.Connect(ctx)
		cancel()
		<-served
		if err != nil {
			if c.link.Load() != nil || c.IsConnected() {
				t.Fatalf("Connect failed (%v) but left a link behind", err)
			}
			return
		}
		res, ok := c.ConnectResult()
		if !ok {
			t.Fatal("Connect succeeded without a ConnectResult")
		}
		if res.ReceiveMaximum == 0 {
			t.Fatal("Connect accepted a Receive Maximum of 0")
		}
		l := c.link.Load()
		_ = c.Disconnect(context.Background())
		if l != nil {
			waitLinkDone(t, l)
		}
	})
}

// waitLinkDone waits for a link's read and keep-alive goroutines.
func waitLinkDone(t *testing.T, l *link) {
	t.Helper()
	done := make(chan struct{})
	go func() { l.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("link goroutines still running 5s after Disconnect")
	}
}

// ---------------------------------------------------------------------------
// Seeds: real frames, encoded by the protocol package or hand-assembled
// where it has no encoder (CONNACK, SUBACK, UNSUBACK, PINGRESP, AUTH).
// ---------------------------------------------------------------------------

func fuzzFrame(f *testing.F, enc func(io.Writer) error) []byte {
	f.Helper()
	var buf bytes.Buffer
	if err := enc(&buf); err != nil {
		f.Fatalf("seed encode: %v", err)
	}
	return buf.Bytes()
}

// rawFrame assembles a fixed header (type<<4|flags, varint length) + body.
func rawFrame(first byte, body []byte) []byte {
	out := []byte{first}
	n := len(body)
	for {
		b := byte(n % 128)
		n /= 128
		if n > 0 {
			b |= 0x80
		}
		out = append(out, b)
		if n == 0 {
			break
		}
	}
	return append(out, body...)
}

func u16(v uint16) []byte { return binary.BigEndian.AppendUint16(nil, v) }

func fuzzClientSeeds(f *testing.F) [][]byte {
	f.Helper()
	alias := uint16(1)
	var seeds [][]byte
	for _, v := range []protocol.Version{protocol.V50, protocol.V311} {
		pub := func(topic string, qos byte, id uint16, props *protocol.Properties) []byte {
			p := &protocol.PublishPacket{Version: v, Topic: topic, Payload: []byte("p"), QoS: qos, PacketID: id}
			if v == protocol.V50 {
				p.Properties = props
			}
			return fuzzFrame(f, p.Encode)
		}
		ack := func(typ protocol.PacketType, id uint16, code protocol.ReasonCode) []byte {
			a := &protocol.AckPacket{Version: v, Type: typ, PacketID: id, ReasonCode: code}
			return fuzzFrame(f, a.EncodeAck)
		}
		qos2In := append(pub("a/b", 2, 42, nil), ack(protocol.Pubrel, 42, protocol.Success)...)
		qos2Out := append(ack(protocol.Pubrec, fuzzIDPub2, protocol.Success), ack(protocol.Pubcomp, fuzzIDPub2, protocol.Success)...)
		seeds = append(seeds,
			pub("a/b", 0, 0, nil),
			pub("a/b", 1, 9, nil),
			qos2In,
			append(append([]byte{}, qos2In...), pub("a/b", 2, 42, nil)...), // duplicate after release
			ack(protocol.Puback, fuzzIDPub1, protocol.Success),
			ack(protocol.Puback, 999, protocol.Success), // unknown id
			append(ack(protocol.Puback, fuzzIDPub1, protocol.Success), ack(protocol.Puback, fuzzIDPub1, protocol.Success)...),
			qos2Out,
			ack(protocol.Pubrec, fuzzIDPub2b, protocol.UnspecifiedError),
			ack(protocol.Pubcomp, fuzzIDPubrel, protocol.Success),
			ack(protocol.Pubrel, 77, protocol.Success), // unknown inbound id
			ack(protocol.Pubrec, 500, protocol.Success),
			rawFrame(0xD0, nil), // PINGRESP
		)
		if v == protocol.V50 {
			seeds = append(seeds,
				append(pub("a/alias", 0, 0, &protocol.Properties{TopicAlias: &alias}),
					pub("", 1, 10, &protocol.Properties{TopicAlias: &alias})...),
				pub("", 0, 0, &protocol.Properties{TopicAlias: &alias}), // unknown alias
				pub("s/x", 0, 0, &protocol.Properties{SubscriptionIdentifiers: []uint32{7}}),
				rawFrame(0x90, append(u16(fuzzIDSub), 0x00, 0x01)),           // SUBACK, no props, granted QoS 1
				rawFrame(0xB0, append(u16(fuzzIDUnsub), 0x00, 0x00)),         // UNSUBACK success
				rawFrame(0xE0, []byte{byte(protocol.ServerShuttingDown), 0}), // DISCONNECT
				rawFrame(0xF0, []byte{byte(protocol.ContinueAuthentication), 0}),
			)
		} else {
			seeds = append(seeds,
				rawFrame(0x90, append(u16(fuzzIDSub), 0x01)),
				rawFrame(0xB0, u16(fuzzIDUnsub)),
				rawFrame(0xE0, nil),
			)
		}
	}
	seeds = append(seeds, rawFrame(0x20, []byte{0, 0}), []byte{0x30, 0xff, 0xff, 0xff, 0x7f}, nil)
	return seeds
}

func fuzzConnackSeeds(f *testing.F) [][]byte {
	f.Helper()
	// v5 property bytes: Receive Maximum 2, Topic Alias Maximum 3, Maximum
	// Packet Size 64, Server Keep Alive 1, Maximum QoS 1, Retain Available 0.
	props := []byte{
		0x21, 0x00, 0x02,
		0x22, 0x00, 0x03,
		0x27, 0x00, 0x00, 0x00, 0x40,
		0x13, 0x00, 0x01,
		0x24, 0x01,
		0x25, 0x00,
	}
	v5 := rawFrame(0x20, append([]byte{0x00, 0x00, byte(len(props))}, props...))
	return [][]byte{
		rawFrame(0x20, []byte{0x00, 0x00}),       // v3.1.1 accepted
		rawFrame(0x20, []byte{0x00, 0x00, 0x00}), // v5 accepted, no props
		v5,
		rawFrame(0x20, []byte{0x00, 0x00, 0x03, 0x21, 0x00, 0x00}),             // Receive Maximum 0
		rawFrame(0x20, []byte{0x00, 0x00, 0x05, 0x27, 0x00, 0x00, 0x00, 0x00}), // Maximum Packet Size 0
		rawFrame(0x20, []byte{0x01, 0x00, 0x00}),                               // Session Present on clean start
		rawFrame(0x20, []byte{0x00, 0x87, 0x00}),                               // Not authorized
		append(rawFrame(0x20, []byte{0x00, 0x00, 0x00}), rawFrame(0x20, []byte{0x00, 0x00, 0x00})...),
		append(rawFrame(0x20, []byte{0x00, 0x00, 0x00}), rawFrame(0xE0, []byte{0x8B, 0x00})...),
		{0x20},
	}
}
