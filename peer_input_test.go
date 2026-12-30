// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// What a broker can send and what the client reveals: oversized and malformed
// frames, panicking handlers, unknown identifiers, the inbound Receive
// Maximum, redaction of secrets in errors, logs and formatted configurations,
// and the error sentinels.

// countingLog is a goroutine-safe log sink.
type countingLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *countingLog) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *countingLog) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func (s *countingLog) count(key string) int { return strings.Count(s.String(), "msg="+key) }

// streamSession is a client over a bare link reading a fixed inbound stream
// and recording what it writes.
type streamSession struct {
	c   *TCPClient
	l   *link
	out *bytes.Buffer
	log *countingLog
}

const streamMaxPacket = 256

func newStreamSession(t *testing.T, v protocol.Version, mod func(*TCPConfig), stream []byte) *streamSession {
	t.Helper()
	logs := &countingLog{}
	cfg := TCPConfig{
		BrokerURL:         "tcp://127.0.0.1:1",
		ClientID:          "stream",
		ProtocolVersion:   v,
		CleanStart:        true,
		MaximumPacketSize: streamMaxPacket,
		TopicAliasMaximum: 4,
		Logger:            slog.New(slog.NewTextHandler(logs, nil)),
	}
	if mod != nil {
		mod(&cfg)
	}
	c := NewTCPClient(cfg)
	c.applySession(ConnectResult{ReceiveMaximum: 16})
	out := &bytes.Buffer{}
	l := newPipeLink(t, c, bytes.NewReader(stream), out)
	l.quotaGen = c.quota.generation()
	l.idGen = c.ids.generation()
	c.link.Store(l)
	return &streamSession{c: c, l: l, out: out, log: logs}
}

// run drives the production read loop to the end of the stream.
func (s *streamSession) run() {
	s.l.wg.Add(1)
	s.c.readLoop(s.l)
}

// written decodes every frame the client wrote.
func (s *streamSession) written(t *testing.T) []protocol.Frame {
	t.Helper()
	r := bufio.NewReader(bytes.NewReader(s.out.Bytes()))
	var frames []protocol.Frame
	for {
		f, err := protocol.ReadFrame(r, 1<<20)
		if errors.Is(err, io.EOF) {
			return frames
		}
		if err != nil {
			t.Fatalf("client wrote an unreadable frame: %v", err)
		}
		frames = append(frames, f)
	}
}

// acks lists the acknowledgements the client wrote as "PUBACK 10" etc.
func (s *streamSession) acks(t *testing.T, v protocol.Version) []string {
	t.Helper()
	var out []string
	for _, f := range s.written(t) {
		switch f.PacketType() { //nolint:exhaustive // only acknowledgements and DISCONNECT are listed
		case protocol.Puback, protocol.Pubrec, protocol.Pubcomp:
			a, err := protocol.DecodeAck(v, f.PacketType(), f.Body)
			if err != nil {
				t.Fatalf("decode %s: %v", f.PacketType(), err)
			}
			out = append(out, fmt.Sprintf("%s %d", f.PacketType(), a.PacketID))
		case protocol.Disconnect:
			d, err := protocol.DecodeDisconnect(v, f.Body)
			if err != nil {
				t.Fatalf("decode DISCONNECT: %v", err)
			}
			out = append(out, fmt.Sprintf("DISCONNECT 0x%02X", byte(d.ReasonCode)))
		}
	}
	return out
}

func publishFrame(t *testing.T, p *protocol.PublishPacket) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := p.Encode(&b); err != nil {
		t.Fatalf("encode PUBLISH: %v", err)
	}
	return b.Bytes()
}

func ackFrame(t *testing.T, v protocol.Version, typ protocol.PacketType, id uint16) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := (&protocol.AckPacket{Version: v, Type: typ, PacketID: id}).Encode(&b); err != nil {
		t.Fatalf("encode %s: %v", typ, err)
	}
	return b.Bytes()
}

func joinFrames(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

// recorder subscribes on filter and records the topics delivered.
func (s *streamSession) recorder(filter string, subID uint32) *[]string {
	got := &[]string{}
	s.c.subs = append(s.c.subs, subscription{
		filter: filter, subID: subID, token: uint64(len(s.c.subs) + 1),
		handler: func(m *Message) { *got = append(*got, m.Topic) },
	})
	return got
}

// TestOversizedPublishV311SkippedAndAcknowledged: on MQTT 3.1.1 a PUBLISH
// above the client's limit is read past and acknowledged; the connection
// stays up and no handler sees it.
func TestOversizedPublishV311SkippedAndAcknowledged(t *testing.T) {
	v := protocol.V311
	big := bytes.Repeat([]byte{'x'}, 4*streamMaxPacket)
	s := newStreamSession(t, v, nil, joinFrames(
		publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "big/1", QoS: 1, PacketID: 10, Payload: big, Retain: true}),
		publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "big/2", QoS: 2, PacketID: 11, Payload: big}),
		publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "big/2", QoS: 2, PacketID: 11, Payload: big, Dup: true}),
		ackFrame(t, v, protocol.Pubrel, 11),
		publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "big/0", Payload: big}),
		publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "ok", QoS: 1, PacketID: 12, Payload: []byte("y")}),
	))
	got := s.recorder("#", 0)
	var pingsAfterSkip []int32
	s.c.subs = append(s.c.subs, subscription{filter: "ok", token: 9, handler: func(*Message) {
		pingsAfterSkip = append(pingsAfterSkip, s.l.outstandingPings.Load())
	}})
	s.l.outstandingPings.Store(1)
	s.run()

	if fmt.Sprint(pingsAfterSkip) != "[0]" {
		t.Fatalf("outstanding pings after the skipped frames = %v, want [0]: a frame read is liveness", pingsAfterSkip)
	}
	if want := []string{"ok"}; fmt.Sprint(*got) != fmt.Sprint(want) {
		t.Fatalf("handler saw %v, want %v: an oversized PUBLISH reached it or the link died early", *got, want)
	}
	want := []string{"PUBACK 10", "PUBREC 11", "PUBREC 11", "PUBCOMP 11", "PUBACK 12"}
	if got := s.acks(t, v); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("acknowledgements %v, want %v", got, want)
	}
	if n := s.log.count("mqtt.tcp.oversized_publish_dropped"); n != 4 {
		t.Fatalf("oversized_publish_dropped logged %d times, want 4\n%s", n, s.log)
	}
	if strings.Contains(s.log.String(), "big/") {
		t.Fatal("the dropped message's topic reached the log")
	}
}

// TestOversizedNonPublishV311TearsDown: anything but a PUBLISH above the
// limit, and a PUBLISH whose variable header does not fit its length, still
// ends the link.
func TestOversizedNonPublishV311TearsDown(t *testing.T) {
	v := protocol.V311
	suback := append([]byte{0x90, 0x88, 0x04}, make([]byte, 0x208)...) // SUBACK, 520 bytes
	badHeader := []byte{0x32, 0x88, 0x04, 0xFF, 0xFF}                  // topic length 65535 > remaining
	for name, stream := range map[string][]byte{"suback": suback, "publish header overruns": badHeader} {
		t.Run(name, func(t *testing.T) {
			s := newStreamSession(t, v, nil, joinFrames(stream,
				publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "after", Payload: []byte("y")})))
			got := s.recorder("#", 0)
			s.run()
			if len(*got) != 0 {
				t.Fatalf("a frame after the oversized one was dispatched: %v", *got)
			}
			if !isStopping(s.l) {
				t.Fatal("link still up")
			}
		})
	}
}

// TestOversizedAndMalformedLengthV5SendDisconnect: on MQTT 5.0 an oversized
// packet is a Protocol Error answered with DISCONNECT 0x95, a malformed
// remaining length with 0x81 (§3.1.2.11.4, §4.13.1).
func TestOversizedAndMalformedLengthV5SendDisconnect(t *testing.T) {
	v := protocol.V50
	big := publishFrame(t, &protocol.PublishPacket{
		Version: v, Topic: "big", QoS: 1, PacketID: 3,
		Payload: bytes.Repeat([]byte{'x'}, 4*streamMaxPacket),
	})
	for name, tc := range map[string]struct {
		stream []byte
		want   string
	}{
		"too large":        {big, "DISCONNECT 0x95"},
		"malformed length": {[]byte{0x30, 0xFF, 0xFF, 0xFF, 0xFF, 0x01}, "DISCONNECT 0x81"},
	} {
		t.Run(name, func(t *testing.T) {
			s := newStreamSession(t, v, nil, tc.stream)
			got := s.recorder("#", 0)
			s.run()
			if acks := s.acks(t, v); fmt.Sprint(acks) != fmt.Sprint([]string{tc.want}) {
				t.Fatalf("client wrote %v, want [%s]", acks, tc.want)
			}
			if len(*got) != 0 || !isStopping(s.l) {
				t.Fatalf("dispatched %v, stopping %v", *got, isStopping(s.l))
			}
		})
	}
}

// TestHandlerPanicIsContained: a handler that panics is contained; the
// message is acknowledged and the next one is delivered.
func TestHandlerPanicIsContained(t *testing.T) {
	v := protocol.V50
	s := newStreamSession(t, v, nil, joinFrames(
		publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "boom", QoS: 1, PacketID: 1, Payload: []byte("x")}),
		publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "ok", QoS: 1, PacketID: 2, Payload: []byte("y")}),
	))
	var seen []string
	s.c.subs = []subscription{{filter: "#", token: 1, handler: func(m *Message) {
		seen = append(seen, m.Topic)
		if m.Topic == "boom" {
			panic("handler bug on hostile input")
		}
	}}}
	s.run()
	if fmt.Sprint(seen) != "[boom ok]" {
		t.Fatalf("handler saw %v, want [boom ok]", seen)
	}
	if got := s.acks(t, v); fmt.Sprint(got) != "[PUBACK 1 PUBACK 2]" {
		t.Fatalf("acks %v", got)
	}
	logs := s.log.String()
	if s.log.count("mqtt.handler_panic") != 1 || !strings.Contains(logs, "stack=") {
		t.Fatalf("panic not logged with its stack:\n%s", logs)
	}
	if strings.Contains(logs, "hostile input") {
		t.Fatal("the panic value reached the log")
	}
}

// TestHandlerPanicLogRate: after the first peerNoiseBurst handler panics,
// each logged with its stack, only one line without a stack is written per
// peerNoiseEvery panics, carrying the running count.
func TestHandlerPanicLogRate(t *testing.T) {
	var buf bytes.Buffer
	c := NewTCPClient(TCPConfig{BrokerURL: "tcp://127.0.0.1:1", Logger: slog.New(slog.NewTextHandler(&buf, nil))})
	h := MessageHandler(func(*Message) { panic("handler bug") })
	for range 2 * peerNoiseEvery {
		c.callHandler(h, &Message{Topic: "t"})
	}
	var withStack, without int
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		if !strings.Contains(line, "mqtt.handler_panic") {
			continue
		}
		if strings.Contains(line, "stack=") {
			withStack++
			continue
		}
		without++
		if !strings.Contains(line, fmt.Sprintf("count=%d", without*peerNoiseEvery)) {
			t.Errorf("rate line %d does not carry count=%d: %s", without, without*peerNoiseEvery, line)
		}
	}
	if withStack != peerNoiseBurst || without != 2 {
		t.Fatalf("handler_panic lines: %d with a stack, %d without; want %d and 2", withStack, without, peerNoiseBurst)
	}
}

// TestStampedPublishMustMatchFilter: a PUBLISH stamped with a subscription's
// identifier reaches that subscription only if its topic matches the filter.
func TestStampedPublishMustMatchFilter(t *testing.T) {
	v := protocol.V50
	stamp := func(topic string) []byte {
		return publishFrame(t, &protocol.PublishPacket{
			Version: v, Topic: topic, Payload: []byte("x"),
			Properties: &protocol.Properties{SubscriptionIdentifiers: []uint32{7}},
		})
	}
	s := newStreamSession(t, v, nil, joinFrames(stamp("x/y"), stamp("cmd/a/set")))
	got := s.recorder("cmd/+/set", 7)
	s.run()
	if fmt.Sprint(*got) != "[cmd/a/set]" {
		t.Fatalf("stamped handler saw %v, want [cmd/a/set]", *got)
	}
	if s.log.count("mqtt.tcp.stamped_publish_topic_mismatch") != 1 {
		t.Fatalf("mismatch not logged:\n%s", s.log)
	}
}

// TestUnknownAckWarningsAreRateLimited: acknowledgements for unknown
// identifiers are answered as before but logged at a bounded rate.
func TestUnknownAckWarningsAreRateLimited(t *testing.T) {
	v := protocol.V50
	var parts [][]byte
	for id := uint16(1); id <= 1500; id++ {
		parts = append(parts, ackFrame(t, v, protocol.Puback, id))
	}
	s := newStreamSession(t, v, nil, joinFrames(parts...))
	s.run()
	if n := s.log.count("mqtt.tcp.ack_unknown_id"); n != peerNoiseBurst+1 {
		t.Fatalf("ack_unknown_id logged %d times for 1500 frames, want %d", n, peerNoiseBurst+1)
	}
	if !strings.Contains(s.log.String(), "count=1000") {
		t.Fatal("the periodic line does not carry the running count")
	}
}

// TestInboundQoS2BeyondReceiveMaximum: on MQTT 5.0 with a configured Receive
// Maximum, a QoS 2 exchange beyond it is answered with DISCONNECT 0x93
// (§3.3.4).
func TestInboundQoS2BeyondReceiveMaximum(t *testing.T) {
	v := protocol.V50
	var parts [][]byte
	for id := uint16(1); id <= 3; id++ {
		parts = append(parts, publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "q2", QoS: 2, PacketID: id, Payload: []byte("x")}))
	}
	s := newStreamSession(t, v, func(c *TCPConfig) { c.ReceiveMaximum = 2 }, joinFrames(parts...))
	got := s.recorder("#", 0)
	s.run()
	if want := "[PUBREC 1 PUBREC 2 DISCONNECT 0x93]"; fmt.Sprint(s.acks(t, v)) != want {
		t.Fatalf("client wrote %v, want %s", s.acks(t, v), want)
	}
	if len(*got) != 2 {
		t.Fatalf("dispatched %d messages, want 2", len(*got))
	}

	// A PUBREL frees the slot again.
	parts = append(parts[:2:2], ackFrame(t, v, protocol.Pubrel, 1), parts[2])
	s = newStreamSession(t, v, func(c *TCPConfig) { c.ReceiveMaximum = 2 }, joinFrames(parts...))
	s.run()
	if want := "[PUBREC 1 PUBREC 2 PUBCOMP 1 PUBREC 3]"; fmt.Sprint(s.acks(t, v)) != want {
		t.Fatalf("client wrote %v, want %s", s.acks(t, v), want)
	}
}

// TestWatchdogNamesBlockedHandler: a watchdog that fires while a handler runs
// names the handler, not the network.
//
// The handler runs through the read loop, so the test fails if dispatch stops
// marking the link.
func TestWatchdogNamesBlockedHandler(t *testing.T) {
	v := protocol.V50
	s := newStreamSession(t, v, nil, publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "slow", Payload: []byte("x")}))
	s.l.pingInterval = 5 * time.Millisecond
	s.l.outstandingPings.Store(pingTimeoutThreshold)
	s.c.subs = []subscription{{filter: "#", token: 1, handler: func(*Message) {
		s.l.wg.Add(1)
		go s.c.keepAliveLoop(s.l)
		select {
		case <-s.l.stop: // the watchdog fired while this handler ran
		case <-time.After(5 * time.Second):
			t.Error("watchdog did not fire")
		}
	}}}
	s.run()
	s.l.wg.Wait()
	if s.log.count("mqtt.tcp.handler_blocked") != 1 || s.log.count("mqtt.tcp.ping_timeout") != 0 {
		t.Fatalf("watchdog log:\n%s", s.log)
	}
}

// TestBrokerURLErrorRedactsUserinfo: a BrokerURL that does not parse never
// puts its userinfo into the error text; the parser's error stays reachable.
func TestBrokerURLErrorRedactsUserinfo(t *testing.T) {
	c := NewTCPClient(TCPConfig{BrokerURL: "tcp://user:s3cr%zzet@broker:1883", ClientID: "x"})
	err := c.Connect(context.Background())
	if !errors.Is(err, ErrBadBrokerURL) {
		t.Fatalf("err = %v, want ErrBadBrokerURL", err)
	}
	if strings.Contains(err.Error(), "s3cr") || strings.Contains(err.Error(), "zz") {
		t.Fatalf("error text carries the userinfo: %q", err.Error())
	}
	var ue *url.Error
	if !errors.As(err, &ue) {
		t.Fatal("the parser's *url.Error is no longer reachable")
	}

	c = NewTCPClient(TCPConfig{BrokerURL: "tcp://broker:1883/%zz", ClientID: "x"})
	if err := c.Connect(context.Background()); !errors.Is(err, ErrBadBrokerURL) || !strings.Contains(err.Error(), "%zz") {
		t.Fatalf("without userinfo the parser's text should stay: %v", err)
	}
	c = NewTCPClient(TCPConfig{BrokerURL: "ws://broker:1883", ClientID: "x"})
	if err := c.Connect(context.Background()); !errors.Is(err, ErrBadBrokerURL) {
		t.Fatalf("unsupported scheme: err = %v, want ErrBadBrokerURL", err)
	}
}

// TestTCPConfigFormattingRedactsSecrets: formatting a TCPConfig, by value or
// pointer, through fmt or slog, never prints the password or the URL's
// userinfo password.
func TestTCPConfigFormattingRedactsSecrets(t *testing.T) {
	cfg := TCPConfig{
		BrokerURL: "tcp://u:urlpw@broker:1883", ClientID: "c", Username: "u", Password: "pw-secret",
		UserProperties: []UserProperty{{Key: "token", Value: "prop-secret"}},
	}
	client := NewTCPClient(cfg)
	var logs bytes.Buffer
	lg := slog.New(slog.NewTextHandler(&logs, nil))
	lg.Info("cfg", slog.Any("cfg", cfg))
	lg.Info("cfg", "cfg", &cfg)
	var jsonLogs bytes.Buffer
	slog.New(slog.NewJSONHandler(&jsonLogs, nil)).Info("cfg", slog.Any("cfg", cfg))
	// Each verb is a formatting path under test, so the Sprintf calls stay.
	outs := []string{
		fmt.Sprintf("%v", cfg),     //nolint:gocritic,staticcheck // this verb is the path under test
		fmt.Sprintf("%+v", cfg),    //nolint:gocritic,staticcheck // this verb is the path under test
		fmt.Sprintf("%#v", cfg),    //nolint:gocritic,staticcheck // this verb is the path under test
		fmt.Sprintf("%s", cfg),     //nolint:gocritic,staticcheck // this verb is the path under test
		fmt.Sprintf("%v", &cfg),    //nolint:gocritic,staticcheck // this verb is the path under test
		fmt.Sprintf("%+v", &cfg),   //nolint:gocritic,staticcheck // this verb is the path under test
		fmt.Sprintf("%v", client),  //nolint:gocritic,staticcheck // this verb is the path under test
		fmt.Sprintf("%+v", client), //nolint:gocritic,staticcheck // this verb is the path under test
		logs.String(), jsonLogs.String(),
	}
	for i, out := range outs {
		if strings.Contains(out, "pw-secret") || strings.Contains(out, "urlpw") || strings.Contains(out, "prop-secret") {
			t.Errorf("format %d leaks a secret: %s", i, out)
		}
		if !strings.Contains(out, "ClientID") {
			t.Errorf("format %d lost the non-secret fields: %s", i, out)
		}
	}
	if g := fmt.Sprintf("%#v", cfg); !strings.HasPrefix(g, "mqtt.TCPConfig{") {
		t.Errorf("GoString = %.40s…, want the exported type name", g)
	}
	if cfg.Password != "pw-secret" || cfg.UserProperties[0].Value != "prop-secret" {
		t.Fatal("formatting changed the config")
	}
}

// TestReasonErrorTextEscapesPeerReason: a broker's Reason String appears
// quoted and bounded in ReasonError's text, and unchanged in the field.
func TestReasonErrorTextEscapesPeerReason(t *testing.T) {
	reason := "line\nforged=1 \x1b[31m" + strings.Repeat("é", 40_000)
	e := &ReasonError{Packet: "PUBLISH", Code: protocol.NotAuthorized, Reason: reason}
	msg := e.Error()
	if strings.ContainsAny(msg, "\n\x1b") {
		t.Fatalf("control characters reached Error(): %q", msg[:80])
	}
	if len(msg) > maxReasonInError+128 {
		t.Fatalf("Error() is %d bytes", len(msg))
	}
	if !strings.Contains(msg, `\n`) || e.Reason != reason {
		t.Fatal("reason not escaped, or the field was changed")
	}
}

// TestCredentialTransportWarnings: a password over a plain scheme and a TLS
// configuration without verification each leave a warning, without the
// password.
func TestCredentialTransportWarnings(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	for _, tc := range []struct {
		scheme, key string
		insecure    bool
	}{
		{"tcp", "mqtt.tcp.plaintext_credentials", false},
		{"tls", "mqtt.tcp.tls_verification_disabled", true},
	} {
		logs := &countingLog{}
		cfg := TCPConfig{
			BrokerURL: tc.scheme + "://" + ln.Addr().String(), ClientID: "x", Username: "u", Password: "pw-secret",
			DialTimeout: time.Second, Logger: slog.New(slog.NewTextHandler(logs, nil)),
		}
		if tc.insecure {
			cfg.TLSConfig = NewClientTLSConfig("broker", true)
		}
		_ = NewTCPClient(cfg).Connect(context.Background())
		if logs.count(tc.key) != 1 || strings.Contains(logs.String(), "pw-secret") {
			t.Errorf("%s: want one %s without the password:\n%s", tc.scheme, tc.key, logs)
		}
	}
}

// TestInboundReceiveMaximumIgnoresCarriedOverRecords: the inbound Receive
// Maximum counts the exchanges that began on this connection (§4.9), not the
// duplicate records a resumed session carried over.
func TestInboundReceiveMaximumIgnoresCarriedOverRecords(t *testing.T) {
	v := protocol.V50
	s := newStreamSession(t, v, func(c *TCPConfig) { c.ReceiveMaximum = 2 },
		publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "q2", QoS: 2, PacketID: 9, Payload: []byte("x")}))
	for _, id := range []uint16{1, 2} { // records of the previous connection
		_ = s.c.store.Save(StoredMessage{ID: id, Kind: StoredInboundID})
	}
	s.run()
	if want := "[PUBREC 9]"; fmt.Sprint(s.acks(t, v)) != want {
		t.Fatalf("client wrote %v, want %s", s.acks(t, v), want)
	}
}

// TestEveryErrorfWrapsASentinel guards the error contract. Every error the
// module builds with fmt.Errorf wraps something with %w, so a caller can
// match it with errors.Is or errors.As instead of reading its text, and every
// errors.New is a package-level sentinel. Test files (the mock broker among
// them, mock_broker_test.go) are not checked.
func TestEveryErrorfWrapsASentinel(t *testing.T) {
	var files []string
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != "." && (d.Name() == "testdata" || strings.HasPrefix(d.Name(), ".")) {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) < 15 {
		t.Fatalf("found only %d source files: %v", len(files), files)
	}
	isCall := func(call *ast.CallExpr, pkg, name string) bool {
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != name {
			return false
		}
		id, ok := sel.X.(*ast.Ident)
		return ok && id.Name == pkg
	}
	fset := token.NewFileSet()
	calls := 0
	for _, name := range files {
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		sentinels := map[*ast.CallExpr]bool{}
		for _, decl := range f.Decls {
			if gd, ok := decl.(*ast.GenDecl); ok && gd.Tok == token.VAR {
				ast.Inspect(gd, func(n ast.Node) bool {
					if call, ok := n.(*ast.CallExpr); ok && isCall(call, "errors", "New") {
						sentinels[call] = true
					}
					return true
				})
			}
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			if isCall(call, "errors", "New") && !sentinels[call] {
				t.Errorf("%s: errors.New outside a package-level var; declare a sentinel", fset.Position(call.Pos()))
				return true
			}
			if !isCall(call, "fmt", "Errorf") {
				return true
			}
			calls++
			lit, ok := call.Args[0].(*ast.BasicLit)
			if !ok {
				t.Errorf("%s: fmt.Errorf with a non-literal format", fset.Position(call.Pos()))
				return true
			}
			format, err := strconv.Unquote(lit.Value)
			if err != nil || !strings.Contains(format, "%w") {
				t.Errorf("%s: fmt.Errorf(%s) wraps no error; add a sentinel", fset.Position(call.Pos()), lit.Value)
			}
			return true
		})
	}
	if calls == 0 {
		t.Fatal("no fmt.Errorf found; the guard reads nothing")
	}
}

// TestLifecycleAndCAFileSentinels: a second Start and a CA file without a
// certificate are matchable with errors.Is.
func TestLifecycleAndCAFileSentinels(t *testing.T) {
	l := NewLifecycle(LifecycleConfig{Logger: slog.New(slog.DiscardHandler)}, &okConnector{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := l.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = l.Stop(context.Background()) }()
	if err := l.Start(ctx); !errors.Is(err, ErrLifecycleStarted) {
		t.Fatalf("second Start: %v, want ErrLifecycleStarted", err)
	}
	if _, err := NewClientTLSConfigWithCA("b", writeCAPEM(t, "no pem here"), false); !errors.Is(err, ErrInvalidCAFile) {
		t.Fatalf("CA without PEM: %v, want ErrInvalidCAFile", err)
	}
}

type okConnector struct{}

func (*okConnector) Connect(context.Context) error    { return nil }
func (*okConnector) Disconnect(context.Context) error { return nil }

func writeCAPEM(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestKnownReasonCodeIsIdentity: knownReasonCode, the barrier for the static
// analyser, changes no code.
func TestKnownReasonCodeIsIdentity(t *testing.T) {
	for c := range 256 {
		if got := knownReasonCode(protocol.ReasonCode(c)); got != protocol.ReasonCode(c) {
			t.Fatalf("knownReasonCode(%d) = %d", c, got)
		}
	}
}

// TestMisroutedPublishWarningsAreRateLimited: a PUBLISH that names a stamped
// subscription for another topic, or none where only stamped ones match, and
// an acknowledgement of the wrong kind are logged at a bounded rate. The rate
// is per event, so many of one do not hide the first of another.
func TestMisroutedPublishWarningsAreRateLimited(t *testing.T) {
	v := protocol.V50
	const n = 1500
	mismatch := publishFrame(t, &protocol.PublishPacket{
		Version: v, Topic: "x/y", Payload: []byte("x"),
		Properties: &protocol.Properties{SubscriptionIdentifiers: []uint32{7}},
	})
	unstamped := publishFrame(t, &protocol.PublishPacket{Version: v, Topic: "cmd/a", Payload: []byte("x")})
	wrongAck := joinFrames([]byte{byte(protocol.Suback) << 4, 4, 0x10, 0x92, 0, 0}) // SUBACK 4242, granted QoS 0
	s := newStreamSession(t, v, nil, joinFrames(
		bytes.Repeat(mismatch, n), bytes.Repeat(unstamped, n), bytes.Repeat(wrongAck, n),
	))
	got := s.recorder("cmd/#", 7)
	s.c.registerWaiter(4242, ackClassPublish)
	s.run()
	if len(*got) != 0 {
		t.Fatalf("handler saw %d messages, want 0", len(*got))
	}
	for _, key := range []string{
		"mqtt.tcp.stamped_publish_topic_mismatch",
		"mqtt.tcp.unstamped_publish_dropped",
		"mqtt.tcp.ack_class_mismatch",
	} {
		if c := s.log.count(key); c != peerNoiseBurst+1 {
			t.Errorf("%s logged %d times for %d frames, want %d", key, c, n, peerNoiseBurst+1)
		}
	}
}
