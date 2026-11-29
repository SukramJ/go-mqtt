// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

// seedBytes runs enc against a fresh buffer and returns the encoded bytes.
// It is seed-corpus setup, not the fuzz target itself, so a failure here
// fails the test binary at startup rather than being reported as a crasher.
func seedBytes(tb testing.TB, enc func(w io.Writer) error) []byte {
	tb.Helper()
	var buf bytes.Buffer
	if err := enc(&buf); err != nil {
		tb.Fatalf("seed encode: %v", err)
	}
	return buf.Bytes()
}

// rawFrame hand-assembles a full frame (fixed header + remaining length +
// body) for packet shapes this package only decodes (CONNACK, SUBACK,
// UNSUBACK, AUTH) and therefore has no Encode method to drive a seed with.
func rawFrame(tb testing.TB, header byte, body []byte) []byte {
	tb.Helper()
	var buf bytes.Buffer
	if err := writePacket(&buf, header, body); err != nil {
		tb.Fatalf("seed writePacket: %v", err)
	}
	return buf.Bytes()
}

// varintBytes returns the MQTT variable-byte-integer encoding of v, for
// hand-assembling fixed-header remaining-length boundary seeds.
func varintBytes(v uint32) []byte {
	var buf bytes.Buffer
	appendVarint(&buf, v)
	return buf.Bytes()
}

// connackV5Body hand-assembles a v5 CONNACK variable header (ack flags,
// reason code, property block) since ConnackPacket has no Encode method.
func connackV5Body(tb testing.TB) []byte {
	tb.Helper()
	var buf bytes.Buffer
	// Session Present stays 0: pairing it with a failure reason code is a
	// [MQTT-3.2.2-6] violation the decoder rejects, which would make this a
	// seed that never reaches the property block.
	buf.WriteByte(0x00)
	buf.WriteByte(byte(BadUserNameOrPassword))
	if err := mergedProps(tgConnack).encode(&buf, tgConnack); err != nil {
		tb.Fatalf("connackV5Body: %v", err)
	}
	return buf.Bytes()
}

// subackV5Body hand-assembles a v5 SUBACK variable header since SubackPacket
// has no Encode method.
func subackV5Body(tb testing.TB) []byte {
	tb.Helper()
	var buf bytes.Buffer
	buf.Write([]byte{0x00, 0x09})
	if err := mergedProps(tgSuback).encode(&buf, tgSuback); err != nil {
		tb.Fatalf("subackV5Body: %v", err)
	}
	buf.WriteByte(byte(GrantedQoS1))
	return buf.Bytes()
}

// unsubackV5Body hand-assembles a v5 UNSUBACK variable header since
// UnsubackPacket has no Encode method.
func unsubackV5Body(tb testing.TB) []byte {
	tb.Helper()
	var buf bytes.Buffer
	buf.Write([]byte{0x00, 0x0A})
	if err := mergedProps(tgUnsuback).encode(&buf, tgUnsuback); err != nil {
		tb.Fatalf("unsubackV5Body: %v", err)
	}
	buf.WriteByte(byte(NoSubscriptionExisted))
	return buf.Bytes()
}

// authV5Body hand-assembles an AUTH body since AuthPacket has no Encode
// method (this client never sends AUTH).
func authV5Body(tb testing.TB) []byte {
	tb.Helper()
	var buf bytes.Buffer
	buf.WriteByte(byte(ContinueAuthentication))
	if err := mergedProps(tgAuth).encode(&buf, tgAuth); err != nil {
		tb.Fatalf("authV5Body: %v", err)
	}
	return buf.Bytes()
}

// FuzzReadFrame drives ReadFrame with arbitrary bytes and, on a successful
// parse, dispatches the body through every decoder whose packet type it
// matches, in both protocol versions. Invariant: no panic, however
// malformed the fixed header, remaining-length varint or body.
func FuzzReadFrame(f *testing.F) {
	// CONNECT (client-encode only).
	f.Add(seedBytes(f, (&ConnectPacket{Version: V311, ClientID: "c1", KeepAlive: 30}).Encode))
	f.Add(seedBytes(f, (&ConnectPacket{
		Version: V50, ClientID: "c2", KeepAlive: 60, CleanStart: true,
		Properties: &Properties{SessionExpiryInterval: new(uint32(120))},
		Will: &Will{
			Topic: "lwt", Payload: []byte("bye"), QoS: 1,
			Properties: &Properties{WillDelayInterval: new(uint32(5))},
		},
	}).Encode))

	// CONNACK (decode-only; hand-built).
	f.Add(rawFrame(f, byte(Connack)<<4, []byte{0x00, 0x00}))
	f.Add(rawFrame(f, byte(Connack)<<4, connackV5Body(f)))

	// PUBLISH: QoS 0/1/2, retain/dup, and a v5 topic-alias publish (empty
	// topic + alias, the real-world shape for aliased traffic).
	f.Add(seedBytes(f, (&PublishPacket{Version: V311, Topic: "a/b", Payload: []byte("hi"), QoS: 0}).Encode))
	f.Add(seedBytes(f, (&PublishPacket{
		Version: V311, Topic: "a/b", Payload: []byte("hi"), QoS: 1, PacketID: 7, Dup: true, Retain: true,
	}).Encode))
	f.Add(seedBytes(f, (&PublishPacket{
		Version: V50, Topic: "", Payload: []byte("aliased"), QoS: 0,
		Properties: &Properties{TopicAlias: new(uint16(3))},
	}).Encode))
	f.Add(seedBytes(f, (&PublishPacket{
		Version: V50, Topic: "a/b", Payload: []byte("hi"), QoS: 2, PacketID: 9,
		Properties: mergedProps(tgPublish),
	}).Encode))

	// Acks: PUBACK/PUBREC/PUBREL/PUBCOMP, v3 plus every v5 short/full form.
	for _, typ := range []PacketType{Puback, Pubrec, Pubrel, Pubcomp} {
		target, _ := ackTarget(typ)
		f.Add(seedBytes(f, (&AckPacket{Version: V311, Type: typ, PacketID: 5}).EncodeAck))
		f.Add(seedBytes(f, (&AckPacket{Version: V50, Type: typ, PacketID: 5}).EncodeAck))
		f.Add(seedBytes(f, (&AckPacket{Version: V50, Type: typ, PacketID: 5, ReasonCode: QuotaExceeded}).EncodeAck))
		f.Add(seedBytes(f, (&AckPacket{
			Version: V50, Type: typ, PacketID: 5, ReasonCode: QuotaExceeded, Properties: mergedProps(target),
		}).EncodeAck))
	}

	// SUBSCRIBE (client-encode only) / SUBACK (decode-only; hand-built).
	f.Add(seedBytes(f, (&SubscribePacket{
		Version: V311, PacketID: 3,
		Subscriptions: []Subscription{{Filter: "a/+", Options: SubscribeOptions{QoS: 1}}},
	}).Encode))
	f.Add(seedBytes(f, (&SubscribePacket{
		Version: V50, PacketID: 4,
		Subscriptions: []Subscription{{Filter: "a/#", Options: SubscribeOptions{QoS: 2, NoLocal: true, RetainAsPublished: true, RetainHandling: 1}}},
		Properties:    mergedProps(tgSubscribe),
	}).Encode))
	f.Add(rawFrame(f, byte(Suback)<<4, []byte{0x00, 0x03, 0x00}))
	f.Add(rawFrame(f, byte(Suback)<<4, subackV5Body(f)))

	// UNSUBSCRIBE (client-encode only) / UNSUBACK (decode-only; hand-built).
	f.Add(seedBytes(f, (&UnsubscribePacket{Version: V311, PacketID: 6, Filters: []string{"a/b"}}).Encode))
	f.Add(seedBytes(f, (&UnsubscribePacket{
		Version: V50, PacketID: 7, Filters: []string{"a/b", "c/d"}, Properties: mergedProps(tgUnsubscribe),
	}).Encode))
	f.Add(rawFrame(f, byte(Unsuback)<<4, []byte{0x00, 0x08}))
	f.Add(rawFrame(f, byte(Unsuback)<<4, unsubackV5Body(f)))

	// PINGREQ / PINGRESP.
	f.Add(seedBytes(f, EncodePingReq))
	f.Add(seedBytes(f, EncodePingResp))

	// DISCONNECT.
	f.Add(seedBytes(f, (&DisconnectPacket{Version: V311}).Encode))
	f.Add(seedBytes(f, (&DisconnectPacket{Version: V50}).Encode))
	f.Add(seedBytes(f, (&DisconnectPacket{Version: V50, ReasonCode: SessionTakenOver, Properties: mergedProps(tgDisconnect)}).Encode))

	// AUTH (decode-only; hand-built).
	f.Add(rawFrame(f, byte(Auth)<<4, nil))
	f.Add(rawFrame(f, byte(Auth)<<4, authV5Body(f)))

	// Boundary varints on the fixed-header remaining length.
	f.Add(append([]byte{0x00}, varintBytes(127)...))                               // largest 1-byte varint, empty body
	f.Add(append(append([]byte{0x00}, varintBytes(128)...), make([]byte, 3)...))   // smallest 2-byte varint, short/truncated body
	f.Add(append(append([]byte{0x00}, varintBytes(16384)...), make([]byte, 3)...)) // smallest 3-byte varint, short/truncated body
	f.Add(append([]byte{0x00}, varintBytes(2_000_000)...))                         // exceeds the 1 MiB cap below -> ErrFrameTooLarge
	f.Add([]byte{0x00, 0xFF, 0xFF, 0xFF, 0xFF})                                    // malformed varint: 4 continuation bytes, none terminating
	// Well-framed but malformed bodies, so the sentinel oracle below runs
	// on a decoder error from the seed corpus alone.
	f.Add([]byte{0x30, 0x02, 0x00, 0x05})       // PUBLISH: topic length 5, no topic bytes
	f.Add([]byte{0x30, 0x03, 0x00, 0x01, 0x00}) // PUBLISH: topic "\x00"
	f.Add([]byte{0x90, 0x01, 0x00})             // SUBACK: packet identifier truncated

	f.Fuzz(func(t *testing.T, data []byte) {
		frame, err := ReadFrame(bytes.NewReader(data), 1<<20)
		if err != nil {
			// A short reader surfaces the reader's own error; everything
			// else is one of the codec's two decode sentinels.
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) &&
				!errors.Is(err, ErrFrameTooLarge) && !errors.Is(err, ErrMalformedPacket) {
				t.Fatalf("ReadFrame(%x) = %v: not io.EOF, io.ErrUnexpectedEOF, ErrFrameTooLarge or ErrMalformedPacket", data, err)
			}
			return
		}
		// The sentinel oracle (errors.go): every decode-side failure wraps
		// ErrMalformedPacket.
		malformed := func(what string, err error) {
			t.Helper()
			if err != nil && !errors.Is(err, ErrMalformedPacket) {
				t.Fatalf("%s(%x) = %v: does not wrap ErrMalformedPacket", what, data, err)
			}
		}
		malformed("ValidateFlags", frame.ValidateFlags())

		switch frame.PacketType() {
		case Connack:
			_, err = DecodeConnack(V311, frame.Body)
			malformed("DecodeConnack/V311", err)
			_, err = DecodeConnack(V50, frame.Body)
			malformed("DecodeConnack/V50", err)
		case Publish:
			_, err = DecodePublish(V311, frame.Header, frame.Body)
			malformed("DecodePublish/V311", err)
			_, err = DecodePublish(V50, frame.Header, frame.Body)
			malformed("DecodePublish/V50", err)
		case Puback, Pubrec, Pubrel, Pubcomp:
			_, err = DecodeAck(V311, frame.PacketType(), frame.Body)
			malformed("DecodeAck/V311", err)
			_, err = DecodeAck(V50, frame.PacketType(), frame.Body)
			malformed("DecodeAck/V50", err)
		case Suback:
			_, err = DecodeSuback(V311, frame.Body)
			malformed("DecodeSuback/V311", err)
			_, err = DecodeSuback(V50, frame.Body)
			malformed("DecodeSuback/V50", err)
		case Unsuback:
			_, err = DecodeUnsuback(V311, frame.Body)
			malformed("DecodeUnsuback/V311", err)
			_, err = DecodeUnsuback(V50, frame.Body)
			malformed("DecodeUnsuback/V50", err)
		case Disconnect:
			_, err = DecodeDisconnect(V311, frame.Body)
			malformed("DecodeDisconnect/V311", err)
			_, err = DecodeDisconnect(V50, frame.Body)
			malformed("DecodeDisconnect/V50", err)
		case Auth:
			_, err = DecodeAuth(frame.Body)
			malformed("DecodeAuth", err)
		default:
			// Connect/Subscribe/Unsubscribe are client-encode-only in this
			// package (no Decode* exists); Pingreq/Pingresp carry no body;
			// any other value is a reserved/unknown packet type. Nothing to
			// dispatch, but ReadFrame + ValidateFlags above must still not
			// panic on it.
		}
	})
}

// FuzzDecodeProperties drives decodeProperties with arbitrary bytes against
// every property-block context this package defines. Invariant: no panic,
// however malformed the length prefix or property content.
func FuzzDecodeProperties(f *testing.F) {
	for _, fix := range propFixtures {
		for _, tc := range allTargets {
			var buf bytes.Buffer
			if err := fix.encode(&buf, tc.target); err != nil {
				continue // property illegal for this target: nothing to seed
			}
			f.Add(buf.Bytes())
		}
	}
	f.Add([]byte{0x00})                         // zero-length property block
	f.Add([]byte{0x01, 0xFE})                   // length 1, unknown property id 0xFE
	f.Add([]byte{0x05, 0x01})                   // length 5 overruns a 1-byte remainder
	f.Add([]byte{0x02, 0x01, 0x01})             // length 2: PayloadFormat id + value, valid on some targets
	f.Add([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF}) // malformed length varint (too long)

	f.Fuzz(func(t *testing.T, data []byte) {
		for _, tc := range allTargets {
			_, _ = decodeProperties(newCursor(data), tc.target)
		}
	})
}

// FuzzPublishRoundTrip builds a valid PUBLISH from fuzzed topic/payload/
// flags, skipping combinations the codec itself rejects (e.g. QoS 3), and
// asserts encode -> ReadFrame -> decode -> re-encode reproduces the exact
// original bytes.
func FuzzPublishRoundTrip(f *testing.F) {
	f.Add("a/b/c", []byte("hello"), byte(0x00))                      // v3 QoS0
	f.Add("a/b", []byte("hello"), byte(0x01))                        // v3 QoS1
	f.Add("a/b", []byte{}, byte(0x02))                               // v3 QoS2, empty payload
	f.Add("", []byte("aliased"), byte(0x10|0x20))                    // v5 QoS0, empty topic + alias
	f.Add("sensors/temp", []byte("23.5"), byte(0x10|0x01|0x04|0x08)) // v5 QoS1, retain+dup
	f.Add("$SYS/x", []byte{}, byte(0x03))                            // QoS 3: invalid, must be skipped

	f.Fuzz(func(t *testing.T, topic string, payload []byte, flags byte) {
		if len(topic) > maxStringLen || len(payload) > 1<<20 {
			t.Skip()
		}

		version := V311
		if flags&0x10 != 0 {
			version = V50
		}
		// The decoder rejects spec-malformed topics (wildcards; an empty
		// topic without a v5 topic alias) that the encoder — which trusts
		// its caller; the client pre-validates via ValidateTopicName —
		// happily writes. Those combinations cannot round-trip by design.
		if strings.ContainsAny(topic, "+#") {
			t.Skip()
		}
		if topic == "" && (version != V50 || flags&0x20 == 0) {
			t.Skip()
		}
		pkt := &PublishPacket{
			Version: version,
			Topic:   topic,
			Payload: payload,
			QoS:     flags & 0x03,
			Retain:  flags&0x04 != 0,
			Dup:     flags&0x08 != 0,
		}
		if pkt.QoS > 0 {
			pkt.PacketID = uint16(flags) + 1 // arithmetic on a byte: never wraps to 0
		}
		if version == V50 && flags&0x20 != 0 {
			pkt.Properties = &Properties{TopicAlias: new(uint16(flags) + 1)}
		}

		var buf1 bytes.Buffer
		if err := pkt.Encode(&buf1); err != nil {
			return // invalid combo (QoS 3): nothing to round-trip
		}
		// ReadFrame consumes buf1 as an io.Reader, draining it; keep a copy
		// of the original encoded bytes to compare against below.
		original := append([]byte(nil), buf1.Bytes()...)

		frame, err := ReadFrame(&buf1, maxVarint)
		if err != nil {
			t.Fatalf("ReadFrame: %v", err)
		}
		decoded, err := DecodePublish(version, frame.Header, frame.Body)
		if err != nil {
			t.Fatalf("DecodePublish: %v", err)
		}
		var buf2 bytes.Buffer
		if err := decoded.Encode(&buf2); err != nil {
			t.Fatalf("re-encode: %v", err)
		}
		if !bytes.Equal(original, buf2.Bytes()) {
			t.Fatalf("round trip mismatch:\n first  = %x\n second = %x", original, buf2.Bytes())
		}
	})
}

// FuzzPublishDecodeRoundTrip starts from arbitrary bytes instead of a
// struct: whatever DecodePublish accepts must encode again, and from there
// the codec must sit at a fixed point (decode -> encode -> decode ->
// encode reproduces the same bytes and the same packet fields). The first
// decode is not compared byte for byte with the input: a present-but-empty
// string or binary property is dropped on re-encode (documented on
// Properties), and the property order is the encoder's.
func FuzzPublishDecodeRoundTrip(f *testing.F) {
	for _, pkt := range []*PublishPacket{
		{Version: V311, Topic: "a/b", Payload: []byte("x")},
		{Version: V311, Topic: "a/b", QoS: 2, PacketID: 7, Dup: true, Retain: true},
		{Version: V50, Topic: "a/b", QoS: 1, PacketID: 1, Payload: []byte("y")},
		{Version: V50, Topic: "", Properties: &Properties{TopicAlias: new(uint16(3))}},
		{Version: V50, Topic: "t", Properties: &Properties{
			ContentType: "text/plain", ResponseTopic: "r", CorrelationData: []byte{1},
			SubscriptionIdentifiers: []uint32{1, 268435455},
			UserProperties:          []UserProperty{{Key: "k", Value: "v"}},
		}},
	} {
		raw := seedBytes(f, pkt.Encode)
		frame, err := ReadFrame(bytes.NewReader(raw), maxVarint)
		if err != nil {
			f.Fatalf("seed ReadFrame: %v", err)
		}
		// The flag nibble is built from the struct, not taken from the
		// encoder, so a seed still carries the flags if Encode drops one.
		header := byte(Publish)<<4 | pkt.QoS<<1
		if pkt.Dup {
			header |= 0x08
		}
		if pkt.Retain {
			header |= 0x01
		}
		f.Add(pkt.Version == V50, header, frame.Body)
	}

	f.Fuzz(func(t *testing.T, v5 bool, header byte, body []byte) {
		version := V311
		if v5 {
			version = V50
		}
		header = byte(Publish)<<4 | header&0x0F
		p1, err := DecodePublish(version, header, body)
		if err != nil {
			return
		}
		// The decoder takes a Response Topic as the string it is; the
		// encoder also applies the topic-name rules to it
		// ([MQTT-3.3.2-14], MQ-P1-wire-04). Rejecting it inbound would let
		// one publisher end every subscriber's connection, so the two stay
		// apart and such a packet has no round trip.
		if p1.Properties != nil && p1.Properties.ResponseTopic != "" && ValidateTopicName(p1.Properties.ResponseTopic) != nil {
			return
		}
		var enc1 bytes.Buffer
		if err := p1.Encode(&enc1); err != nil {
			t.Fatalf("decoded PUBLISH does not encode: %v (body %x, header %#02x)", err, body, header)
		}
		first := append([]byte(nil), enc1.Bytes()...)
		frame, err := ReadFrame(&enc1, maxVarint)
		if err != nil {
			t.Fatalf("ReadFrame of re-encoded PUBLISH: %v", err)
		}
		p2, err := DecodePublish(version, frame.Header, frame.Body)
		if err != nil {
			t.Fatalf("re-encoded PUBLISH does not decode: %v (bytes %x)", err, first)
		}
		if p1.Topic != p2.Topic || p1.QoS != p2.QoS || p1.Retain != p2.Retain ||
			p1.Dup != p2.Dup || p1.PacketID != p2.PacketID || !bytes.Equal(p1.Payload, p2.Payload) {
			t.Fatalf("packet fields changed across encode/decode:\n first  = %+v\n second = %+v", p1, p2)
		}
		var enc2 bytes.Buffer
		if err := p2.Encode(&enc2); err != nil {
			t.Fatalf("second encode: %v", err)
		}
		if !bytes.Equal(first, enc2.Bytes()) {
			t.Fatalf("no fixed point after one generation:\n first  = %x\n second = %x", first, enc2.Bytes())
		}
	})
}

// FuzzPropertiesRoundTrip decodes arbitrary bytes as a property block against
// every context, and for every context where that succeeds, checks that the
// codec has reached a stable fixed point one generation later: decoding the
// re-encoded bytes again must reproduce the same *Properties value and the
// same wire bytes.
//
// The first decode (of arbitrary, possibly adversarial bytes) is
// deliberately NOT compared directly against the second: Properties treats a
// string/[]byte property's zero value as "absent" (documented on the
// Properties type), so a wire block that explicitly carries a
// present-but-empty string or binary property (e.g. Content Type of length
// 0) decodes to the same Go zero value as "property absent" and is,
// necessarily and by design, not distinguishable after a re-encode. That
// collapse happens once, on the very first encode; every generation after
// it is lossless, which is exactly what this test asserts.
func FuzzPropertiesRoundTrip(f *testing.F) {
	for _, fix := range propFixtures {
		for _, tc := range allTargets {
			var buf bytes.Buffer
			if err := fix.encode(&buf, tc.target); err != nil {
				continue
			}
			f.Add(buf.Bytes())
		}
	}
	f.Add([]byte{0x00})

	f.Fuzz(func(t *testing.T, data []byte) {
		for _, tc := range allTargets {
			p1, err := decodeProperties(newCursor(data), tc.target)
			if err != nil {
				continue
			}
			var buf1 bytes.Buffer
			if err := p1.encode(&buf1, tc.target); err != nil {
				t.Fatalf("encode target=%s: %v", tc.name, err)
			}
			p2, err := decodeProperties(newCursor(buf1.Bytes()), tc.target)
			if err != nil {
				t.Fatalf("decode target=%s: %v", tc.name, err)
			}
			var buf2 bytes.Buffer
			if err := p2.encode(&buf2, tc.target); err != nil {
				t.Fatalf("re-encode target=%s: %v", tc.name, err)
			}
			p3, err := decodeProperties(newCursor(buf2.Bytes()), tc.target)
			if err != nil {
				t.Fatalf("re-decode target=%s: %v", tc.name, err)
			}
			if !bytes.Equal(buf1.Bytes(), buf2.Bytes()) {
				t.Fatalf("wire fixed point mismatch target=%s:\n gen1 = %x\n gen2 = %x", tc.name, buf1.Bytes(), buf2.Bytes())
			}
			if !reflect.DeepEqual(p2, p3) {
				t.Fatalf("semantic fixed point mismatch target=%s:\n gen1 = %+v\n gen2 = %+v", tc.name, p2, p3)
			}
		}
	})
}

// FuzzPublishContentErrorContract pins DecodePublish's contract for a
// content failure (MQ-P3-test-07): on V50 a *PublishContentError comes
// with a non-nil packet whose QoS, packet identifier and Topic Alias are
// the ones on the wire, and it matches ErrMalformedPacket; any other
// error comes with a nil packet; on V311 no failure is a content error.
// The receiver relies on those fields to refuse the one message with the
// right acknowledgement and keep its alias table right.
func FuzzPublishContentErrorContract(f *testing.F) {
	// Ill-formed UTF-8 in a User Property, at QoS 1 with a Topic Alias.
	f.Add(true, byte(0x32), []byte{0x00, 0x03, 'a', '/', 'b', 0x00, 0x09, 0x0B, 0x23, 0x00, 0x05, 0x26, 0x00, 0x01, 'k', 0x00, 0x02, 0xC3, 0x28})
	// U+0000 in the topic at QoS 2.
	f.Add(true, byte(0x34), []byte{0x00, 0x03, 'a', 0x00, 'b', 0x00, 0x07, 0x00})
	// A wildcard in the topic with a Topic Alias, QoS 0.
	f.Add(true, byte(0x30), []byte{0x00, 0x03, 'a', '/', '+', 0x03, 0x23, 0x00, 0x02, 'x'})
	// Payload Format Indicator above 1.
	f.Add(true, byte(0x30), []byte{0x00, 0x01, 'a', 0x02, 0x01, 0x02})
	// The same wildcard topic on V311.
	f.Add(false, byte(0x32), []byte{0x00, 0x03, 'a', '/', '#', 0x00, 0x01})
	f.Fuzz(func(t *testing.T, v5 bool, header byte, body []byte) {
		v := V311
		if v5 {
			v = V50
		}
		header = byte(Publish)<<4 | header&0x0F
		p, err := DecodePublish(v, header, body)
		var ce *PublishContentError
		switch {
		case err == nil:
			if p == nil {
				t.Fatal("nil packet without an error")
			}
		case errors.As(err, &ce):
			if v != V50 {
				t.Fatalf("content error %v on %v; every 3.1.1 failure is a plain error", err, v)
			}
			if p == nil {
				t.Fatalf("content error %v with a nil packet", err)
			}
			if !errors.Is(err, ErrMalformedPacket) {
				t.Fatalf("content error %v does not match ErrMalformedPacket", err)
			}
			qos := (header >> 1) & 3
			if p.QoS != qos {
				t.Fatalf("QoS %d, wire %d", p.QoS, qos)
			}
			n := 2 + int(binary.BigEndian.Uint16(body))
			if qos > 0 {
				if id := binary.BigEndian.Uint16(body[n:]); id != p.PacketID {
					t.Fatalf("PacketID %d, wire %d", p.PacketID, id)
				}
				n += 2
			}
			wire, ok := fuzzWireTopicAlias(body[n:])
			if !ok {
				t.Fatalf("content error %v on a property block the lenient walk cannot read", err)
			}
			var got *uint16
			if p.Properties != nil {
				got = p.Properties.TopicAlias
			}
			if (got == nil) != (wire == nil) || (got != nil && *got != *wire) {
				t.Fatalf("Topic Alias %v, wire %v", got, wire)
			}
		default:
			if p != nil {
				t.Fatalf("plain error %v with a non-nil packet", err)
			}
		}
	})
}

// fuzzWireTopicAlias walks a V50 PUBLISH property block (length varint
// first) by width alone, without checking any value, and returns the
// Topic Alias it carries (nil when none). ok is false when the block is
// not structurally readable.
func fuzzWireTopicAlias(b []byte) (alias *uint16, ok bool) {
	size, n := binary.Uvarint(b)
	if n <= 0 || n > 4 || uint64(len(b)-n) < size {
		return nil, false
	}
	b = b[n : n+int(size)]
	field := func(w int) bool {
		if len(b) < w {
			return false
		}
		b = b[w:]
		return true
	}
	lenPrefixed := func() bool {
		if len(b) < 2 {
			return false
		}
		return field(2 + int(binary.BigEndian.Uint16(b)))
	}
	for len(b) > 0 {
		id := b[0]
		b = b[1:]
		switch id {
		case 0x01, 0x17, 0x19, 0x24, 0x25, 0x28, 0x29, 0x2A:
			ok = field(1)
		case 0x13, 0x21, 0x22:
			ok = field(2)
		case 0x23:
			if len(b) >= 2 {
				a := binary.BigEndian.Uint16(b)
				alias = &a
			}
			ok = field(2)
		case 0x02, 0x11, 0x18, 0x27:
			ok = field(4)
		case 0x0B:
			_, m := binary.Uvarint(b)
			ok = m > 0 && field(m)
		case 0x03, 0x08, 0x09, 0x12, 0x15, 0x16, 0x1A, 0x1C, 0x1F:
			ok = lenPrefixed()
		case 0x26:
			// A User Property is two length-prefixed strings in a row.
			ok = lenPrefixed()
			if ok {
				ok = lenPrefixed()
			}
		default:
			ok = false
		}
		if !ok {
			return nil, false
		}
	}
	return alias, true
}

// FuzzTopicMatch drives MatchTopic with arbitrary filter/topic pairs.
// Invariants: it never panics; a spec-valid, wildcard-free topic that is not
// itself a shared-subscription filter always matches itself; wrapping a
// filter in a well-formed "$share/{ShareName}/" prefix never changes what it
// matches (MQTT 5.0 §4.8.2); and a topic whose first level begins with '$'
// never matches a filter whose (post-strip) first byte is a wildcard
// character, mirroring MatchTopic's own MQTT-4.7.2-1 guard so a regression
// there is caught here.
func FuzzTopicMatch(f *testing.F) {
	f.Add("a/b", "a/b")
	f.Add("a/+", "a/b")
	f.Add("a/#", "a/b/c")
	f.Add("#", "a/b")
	f.Add("+", "$SYS/broker")
	f.Add("#", "$SYS/broker")
	f.Add("$SYS/#", "$SYS/broker/load")
	f.Add("sport/+/player1", "sport/tennis/player1")
	f.Add("", "")
	f.Add("/", "/")
	// Shared subscriptions (§4.8.2): well-formed shapes, the wildcard and
	// '$'-protection interactions, and every degenerate prefix that must be
	// treated as an ordinary literal filter instead.
	f.Add("$share/grp/sensors/temp", "sensors/temp")
	f.Add("$share/grp/sensors/+", "sensors/temp")
	f.Add("$share/grp/#", "sensors/temp/raw")
	f.Add("$share/g/#", "$SYS/broker")
	f.Add("$share/g/+/x", "$SYS/x")
	f.Add("$share/g/$SYS/#", "$SYS/broker/load")
	f.Add("$share/grp/sensors/temp", "$share/grp/sensors/temp")
	f.Add("$share", "$share")
	f.Add("$share/", "$share/")
	f.Add("$share/name", "$share/name")
	f.Add("$share/name/", "$share/name/")
	f.Add("$share//f", "f")
	f.Add("$share/+/f", "$share/x/f")
	f.Add("$share/#/f", "f")
	f.Add("$SHARE/g/f", "f")

	f.Fuzz(func(t *testing.T, filter, topic string) {
		result := MatchTopic(filter, topic)

		// A shared-subscription filter deliberately does not match its own
		// literal spelling: the broker publishes the real topic, so only the
		// wrapped filter takes part in matching.
		if _, _, shared := splitShared(topic); !shared {
			if err := ValidateTopicName(topic); err == nil {
				if !MatchTopic(topic, topic) {
					t.Fatalf("MatchTopic(%q, %q) = false, want true (reflexive, wildcard-free)", topic, topic)
				}
			}
		}

		effective := filter
		if _, wrapped, ok := splitShared(filter); ok {
			effective = wrapped
		}

		// Wrapping an already-shared filter would nest two "$share/" levels,
		// and only the outermost is structural — so the equivalence only
		// holds for a filter that is not itself a shared subscription.
		if filter != "" && effective == filter {
			if got := MatchTopic(sharedPrefix+"grp/"+filter, topic); got != result {
				t.Fatalf("MatchTopic(%q, %q) = %v, want %v ($share wrapping must not change matching)",
					sharedPrefix+"grp/"+filter, topic, got, result)
			}
		}

		if topic != "" && topic[0] == '$' && effective != "" && (effective[0] == '#' || effective[0] == '+') {
			if result {
				t.Fatalf("MatchTopic(%q, %q) = true, want false ($ first level vs wildcard-first filter)", filter, topic)
			}
		}

		// The independent reference (spec_guards_test.go), built without
		// splitShared or either matcher's structure.
		if want, decided := topicRegexpOracle(filter, topic); decided && want != result {
			t.Fatalf("MatchTopic(%q, %q) = %v, regexp oracle %v", filter, topic, result, want)
		}
	})
}
