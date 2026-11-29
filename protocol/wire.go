// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

// PacketType is the MQTT control packet type: the high nibble of the
// fixed header's first byte.
type PacketType byte

// MQTT control packet types (MQTT 5.0 §2.1.2, MQTT 3.1.1 §2.2.1).
const (
	// Connect is the client request to connect to a server.
	Connect PacketType = 1
	// Connack is the server's connect acknowledgment.
	Connack PacketType = 2
	// Publish transports an application message.
	Publish PacketType = 3
	// Puback acknowledges a QoS 1 PUBLISH.
	Puback PacketType = 4
	// Pubrec is the first response to a QoS 2 PUBLISH (publish received).
	Pubrec PacketType = 5
	// Pubrel is the second QoS 2 handshake packet (publish release).
	Pubrel PacketType = 6
	// Pubcomp is the final QoS 2 handshake packet (publish complete).
	Pubcomp PacketType = 7
	// Subscribe is the client subscribe request.
	Subscribe PacketType = 8
	// Suback is the server's subscribe acknowledgment.
	Suback PacketType = 9
	// Unsubscribe is the client unsubscribe request.
	Unsubscribe PacketType = 10
	// Unsuback is the server's unsubscribe acknowledgment.
	Unsuback PacketType = 11
	// Pingreq is the client keep-alive ping request.
	Pingreq PacketType = 12
	// Pingresp is the server keep-alive ping response.
	Pingresp PacketType = 13
	// Disconnect notifies the peer that the connection is closing.
	Disconnect PacketType = 14
	// Auth carries enhanced-authentication exchange (MQTT 5.0 only).
	Auth PacketType = 15
)

// String returns the packet type's spec name.
func (t PacketType) String() string {
	switch t {
	case Connect:
		return "CONNECT"
	case Connack:
		return "CONNACK"
	case Publish:
		return "PUBLISH"
	case Puback:
		return "PUBACK"
	case Pubrec:
		return "PUBREC"
	case Pubrel:
		return "PUBREL"
	case Pubcomp:
		return "PUBCOMP"
	case Subscribe:
		return "SUBSCRIBE"
	case Suback:
		return "SUBACK"
	case Unsubscribe:
		return "UNSUBSCRIBE"
	case Unsuback:
		return "UNSUBACK"
	case Pingreq:
		return "PINGREQ"
	case Pingresp:
		return "PINGRESP"
	case Disconnect:
		return "DISCONNECT"
	case Auth:
		return "AUTH"
	default:
		return fmt.Sprintf("PacketType(%d)", byte(t))
	}
}

// maxVarint is the largest value the MQTT variable byte integer encoding
// can represent (four bytes): 268,435,455.
const maxVarint = 0x0FFF_FFFF

// maxStringLen is the largest byte length a two-byte-prefixed MQTT UTF-8
// string or binary field can carry.
const maxStringLen = 0xFFFF

// Frame is a decoded fixed-header byte plus the raw remaining bytes. The
// body is version-agnostic; a per-packet decoder interprets it.
type Frame struct {
	Header byte
	Body   []byte
}

// PacketType returns the control packet type carried in the fixed header.
func (f Frame) PacketType() PacketType { return PacketType(f.Header >> 4) }

// ValidateFlags checks the reserved fixed-header flag bits (the low
// nibble) against the packet type, per MQTT 5.0 §2.1.3 / 3.1.1 §2.2.2.
// PUBREL, SUBSCRIBE and UNSUBSCRIBE require the bit pattern 0b0010;
// PUBLISH carries DUP/QoS/RETAIN bits but QoS 3 is illegal and DUP must be
// 0 at QoS 0 [MQTT-3.3.1-2]; every other packet requires all flag bits
// clear. A malformed nibble (or an unknown/reserved packet type) yields an
// error wrapping [ErrMalformedPacket].
func (f Frame) ValidateFlags() error {
	flags := f.Header & 0x0F
	switch f.PacketType() {
	case Publish:
		qos := (flags >> 1) & 0x03
		if qos == 0x03 {
			return wrapMalformed("PUBLISH with QoS 3")
		}
		// [MQTT-3.3.1-2]: the DUP flag MUST be 0 for a QoS 0 PUBLISH —
		// there is no redelivery at QoS 0, so header 0x38 is malformed.
		if qos == 0 && flags&0x08 != 0 {
			return wrapMalformed("PUBLISH with DUP set at QoS 0")
		}
		return nil
	case Pubrel, Subscribe, Unsubscribe:
		if flags != 0x02 {
			return fmt.Errorf("%w: %s with reserved flags %#02x", ErrMalformedPacket, f.PacketType(), flags)
		}
		return nil
	case Connect, Connack, Puback, Pubrec, Pubcomp, Suback, Unsuback,
		Pingreq, Pingresp, Disconnect, Auth:
		if flags != 0x00 {
			return fmt.Errorf("%w: %s with reserved flags %#02x", ErrMalformedPacket, f.PacketType(), flags)
		}
		return nil
	default:
		return fmt.Errorf("%w: reserved packet type %d", ErrMalformedPacket, byte(f.PacketType()))
	}
}

// ReadFrame reads exactly one MQTT packet from r. maxPacketSize caps the
// TOTAL packet size as MQTT 5.0 §2.1.4 defines it — the fixed-header byte
// plus the remaining-length variable byte integer plus the remaining
// length itself — which is exactly the quantity the Maximum Packet Size
// property advertises, so the client can wire its negotiated value
// straight through. A frame exceeding it fails with [ErrFrameTooLarge]
// before any body buffer is allocated, so a hostile length field cannot
// force a large allocation. That error is a [*FrameTooLargeError]; the
// reader is then positioned at the first body byte, so a caller can read
// past the frame (see [FrameTooLargeError]). A reader that ends before the
// first byte surfaces its error (io.EOF on a clean close); one that ends
// anywhere inside the frame surfaces io.ErrUnexpectedEOF.
func ReadFrame(r io.Reader, maxPacketSize uint32) (Frame, error) {
	var head [1]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return Frame{}, err
	}
	length, err := readVarintFrom(r)
	if err != nil {
		return Frame{}, midFrame(err)
	}
	// The fixed header costs one byte plus the (minimal, per readVarintFrom)
	// remaining-length varint. Subtracting it from the cap rather than adding
	// it to length keeps the comparison free of overflow, and the first
	// clause guards the underflow when the cap is smaller than the header
	// itself (every packet then exceeds it).
	overhead := uint32(1 + varintLen(length)) //nolint:gosec // varintLen returns 1..4
	if maxPacketSize < overhead || length > maxPacketSize-overhead {
		return Frame{}, &FrameTooLargeError{
			Header:    head[0],
			Remaining: length,
			Size:      uint64(overhead) + uint64(length),
			Limit:     maxPacketSize,
		}
	}
	body := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, body); err != nil {
			return Frame{}, midFrame(err)
		}
	}
	return Frame{Header: head[0], Body: body}, nil
}

// midFrame maps io.EOF to io.ErrUnexpectedEOF for a read that began after
// the frame's first byte: the stream was cut inside a frame, not closed
// between two.
func midFrame(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// writePacket writes a complete control packet: the fixed-header byte,
// the variable-byte-integer remaining length, then the body. The header
// and length are buffered and written in a single call so a partial
// write never leaves a truncated fixed header on the wire.
func writePacket(w io.Writer, header byte, body []byte) error {
	if len(body) > maxVarint {
		return fmt.Errorf("%w: body %d bytes", ErrFrameTooLarge, len(body))
	}
	var hdr bytes.Buffer
	hdr.WriteByte(header)
	appendVarint(&hdr, uint32(len(body))) //nolint:gosec // len(body) bounded by maxVarint check above
	if _, err := w.Write(hdr.Bytes()); err != nil {
		return err
	}
	if len(body) == 0 {
		return nil
	}
	_, err := w.Write(body)
	return err
}

// readVarintFrom decodes an MQTT variable byte integer directly from a
// stream (used for the fixed-header remaining length). It reads at most
// four bytes; a fifth continuation bit is malformed, as is a non-minimal
// encoding (see [nonMinimalVarint]).
func readVarintFrom(r io.Reader) (uint32, error) {
	var value uint32
	var b [1]byte
	for i := range 4 {
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, err
		}
		value |= uint32(b[0]&0x7F) << (7 * i)
		if b[0]&0x80 == 0 {
			if nonMinimalVarint(i, b[0]) {
				return 0, fmt.Errorf("%w: non-minimal variable byte integer", ErrMalformedPacket)
			}
			return value, nil
		}
	}
	return 0, fmt.Errorf("%w: variable byte integer too long", ErrMalformedPacket)
}

// nonMinimalVarint reports whether a variable byte integer that terminated
// on its (zero-based) byte index i with terminating byte last used more
// bytes than necessary. [MQTT-1.5.5-1] (MQTT 5.0) fixes exactly one
// encoding per value; 3.1.1 §2.2.3 states no such rule, and this codec
// applies the 5.0 rule on both dialects. So a terminating byte
// contributing nothing (0x00) after at least one continuation byte — e.g.
// 0x81 0x00 for the value 1 — is a Malformed Packet rather than an
// alternative spelling. Shared by both varint
// readers so the stream and cursor paths cannot drift apart.
func nonMinimalVarint(i int, last byte) bool { return i > 0 && last == 0x00 }

// varintLen returns the number of bytes [appendVarint] uses for v, i.e.
// the length of its one and only legal (minimal) encoding. v must be
// <= maxVarint.
func varintLen(v uint32) int {
	switch {
	case v < 1<<7:
		return 1
	case v < 1<<14:
		return 2
	case v < 1<<21:
		return 3
	default:
		return 4
	}
}

// appendVarint appends v to buf as an MQTT variable byte integer. v must
// be <= maxVarint (callers that accept untrusted lengths check first).
func appendVarint(buf *bytes.Buffer, v uint32) {
	for {
		digit := byte(v & 0x7F)
		v >>= 7
		if v > 0 {
			digit |= 0x80
		}
		buf.WriteByte(digit)
		if v == 0 {
			return
		}
	}
}

// appendString appends s to buf as an MQTT UTF-8 string (two-byte length
// prefix + bytes). It returns [ErrStringTooLong] rather than silently
// truncating a string longer than 65535 bytes, and enforces the same
// §1.5.4 well-formedness rules [readString] checks on decode — well-formed
// UTF-8 [MQTT-1.5.4-1] (3.1.1 [MQTT-1.5.3-1]) and no embedded U+0000
// [MQTT-1.5.4-2] (3.1.1 [MQTT-1.5.3-2]) — wrapping
// [ErrProtocolViolation] so encode never silently produces wire bytes this
// codec's own decoder (or any conformant peer) would then reject as a
// Malformed Packet.
func appendString(buf *bytes.Buffer, s string) error {
	if len(s) > maxStringLen {
		return fmt.Errorf("%w: %d bytes", ErrStringTooLong, len(s))
	}
	if !utf8.ValidString(s) {
		return fmt.Errorf("%w: string is not well-formed UTF-8", ErrProtocolViolation)
	}
	if strings.IndexByte(s, 0) >= 0 {
		return fmt.Errorf("%w: string contains U+0000", ErrProtocolViolation)
	}
	var l [2]byte
	binary.BigEndian.PutUint16(l[:], uint16(len(s))) //nolint:gosec // len bounded by maxStringLen check above
	buf.Write(l[:])
	buf.WriteString(s)
	return nil
}

// appendBinary appends b to buf as MQTT binary data (two-byte length
// prefix + bytes). It returns [ErrStringTooLong] for data longer than
// 65535 bytes.
func appendBinary(buf *bytes.Buffer, b []byte) error {
	if len(b) > maxStringLen {
		return fmt.Errorf("%w: %d bytes", ErrStringTooLong, len(b))
	}
	var l [2]byte
	binary.BigEndian.PutUint16(l[:], uint16(len(b))) //nolint:gosec // len bounded by maxStringLen check above
	buf.Write(l[:])
	buf.Write(b)
	return nil
}

// cursor is a bounds-checked reader over a packet body. Every read
// validates the remaining length and returns an error wrapping
// [ErrMalformedPacket] instead of panicking, so decoders driven by
// arbitrary (fuzzed) input can never index out of range.
type cursor struct {
	buf []byte
	pos int

	// lenient selects how a content check fails: a string that is not
	// well-formed UTF-8 or carries U+0000. Off (the default), it fails the
	// read with [ErrMalformedPacket]. On, the read succeeds, the first such
	// reason is kept in content and decoding goes on, so a caller can
	// refuse one Application Message without losing the connection (see
	// [PublishContentError]). Structural failures (lengths, truncation,
	// identifiers) are never lenient.
	lenient bool
	content string
}

// contentFault records a content check that failed. It returns the error
// to report: nil in lenient mode (the first reason is kept), else the
// reason wrapped in [ErrMalformedPacket].
func (c *cursor) contentFault(reason string) error {
	if !c.lenient {
		return wrapMalformed(reason)
	}
	if c.content == "" {
		c.content = reason
	}
	return nil
}

// newCursor returns a cursor positioned at the start of b.
func newCursor(b []byte) *cursor { return &cursor{buf: b} }

// remaining reports how many unread bytes are left.
func (c *cursor) remaining() int { return len(c.buf) - c.pos }

// readByte reads one byte.
func (c *cursor) readByte() (byte, error) {
	if c.remaining() < 1 {
		return 0, wrapMalformed("truncated byte")
	}
	b := c.buf[c.pos]
	c.pos++
	return b, nil
}

// readUint16 reads a big-endian two-byte integer.
func (c *cursor) readUint16() (uint16, error) {
	if c.remaining() < 2 {
		return 0, wrapMalformed("truncated uint16")
	}
	v := binary.BigEndian.Uint16(c.buf[c.pos : c.pos+2])
	c.pos += 2
	return v, nil
}

// readUint32 reads a big-endian four-byte integer.
func (c *cursor) readUint32() (uint32, error) {
	if c.remaining() < 4 {
		return 0, wrapMalformed("truncated uint32")
	}
	v := binary.BigEndian.Uint32(c.buf[c.pos : c.pos+4])
	c.pos += 4
	return v, nil
}

// readVarint reads an MQTT variable byte integer (property length,
// subscription identifier). It consumes at most four bytes, and rejects a
// non-minimal encoding ([MQTT-1.5.5-1], see [nonMinimalVarint]) exactly as
// the stream-side [readVarintFrom] does.
func (c *cursor) readVarint() (uint32, error) {
	var value uint32
	for i := range 4 {
		b, err := c.readByte()
		if err != nil {
			return 0, err
		}
		value |= uint32(b&0x7F) << (7 * i)
		if b&0x80 == 0 {
			if nonMinimalVarint(i, b) {
				return 0, wrapMalformed("non-minimal variable byte integer")
			}
			return value, nil
		}
	}
	return 0, wrapMalformed("variable byte integer too long")
}

// readString reads a two-byte-prefixed MQTT UTF-8 string and enforces the
// well-formedness rules every MQTT UTF-8 encoded string must satisfy
// (§1.5.4): the bytes MUST be well-formed UTF-8 [MQTT-1.5.4-1] (3.1.1
// [MQTT-1.5.3-1]) and MUST NOT contain U+0000 [MQTT-1.5.4-2] (3.1.1
// [MQTT-1.5.3-2]). A receiver treats a violation as a
// Malformed Packet (§4.13), so both are surfaced wrapping
// [ErrMalformedPacket] rather than handed on as a corrupt topic/property.
func (c *cursor) readString() (string, error) {
	n, err := c.readUint16()
	if err != nil {
		return "", err
	}
	if c.remaining() < int(n) {
		return "", wrapMalformed("truncated string")
	}
	s := string(c.buf[c.pos : c.pos+int(n)])
	c.pos += int(n)
	if !utf8.ValidString(s) {
		return s, c.contentFault("string is not well-formed UTF-8")
	}
	if strings.IndexByte(s, 0) >= 0 {
		return s, c.contentFault("string contains U+0000")
	}
	return s, nil
}

// skipString consumes a two-byte-prefixed MQTT UTF-8 string with the same
// well-formedness checks as [cursor.readString] but without allocating:
// a property the decoder drops (see [MaxRepeatedProperties]) must still be
// a well-formed string, or the packet is malformed.
func (c *cursor) skipString() error {
	n, err := c.readUint16()
	if err != nil {
		return err
	}
	if c.remaining() < int(n) {
		return wrapMalformed("truncated string")
	}
	b := c.buf[c.pos : c.pos+int(n)]
	c.pos += int(n)
	if !utf8.Valid(b) {
		return c.contentFault("string is not well-formed UTF-8")
	}
	if bytes.IndexByte(b, 0) >= 0 {
		return c.contentFault("string contains U+0000")
	}
	return nil
}

// readBinary reads a two-byte-prefixed MQTT binary field. It returns a
// fresh copy so the result does not alias the frame body.
func (c *cursor) readBinary() ([]byte, error) {
	n, err := c.readUint16()
	if err != nil {
		return nil, err
	}
	if c.remaining() < int(n) {
		return nil, wrapMalformed("truncated binary data")
	}
	out := make([]byte, n)
	copy(out, c.buf[c.pos:c.pos+int(n)])
	c.pos += int(n)
	return out, nil
}
