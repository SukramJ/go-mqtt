// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package protocol

import (
	"errors"
	"fmt"
)

// Sentinel errors returned by the codec. A decode failure caused by the
// bytes wraps [ErrMalformedPacket] (or [ErrFrameTooLarge]); an encode-side
// input violation wraps [ErrProtocolViolation] or [ErrStringTooLong]. A
// [Version] other than [V311] or [V50] yields [ErrProtocolViolation],
// unless a decoder fails before on the bytes it reads ahead of the version
// check. Callers match them with [errors.Is].
var (
	// ErrMalformedPacket indicates a packet whose bytes could not be
	// decoded per the MQTT spec (truncated field, illegal length,
	// disallowed/duplicate property, ...). Every decoder returns a value
	// wrapping this sentinel for bytes it cannot decode; decoders never
	// panic on arbitrary input.
	ErrMalformedPacket = errors.New("mqtt: malformed packet")

	// ErrProtocolViolation indicates a semantically illegal packet — one
	// that is structurally decodable but forbidden by the spec (e.g. a
	// v3.1.1 CONNECT carrying a password without a username). A decoded
	// Topic Alias of 0 wraps it together with [ErrMalformedPacket] and
	// [ErrTopicAliasInvalid].
	ErrProtocolViolation = errors.New("mqtt: protocol violation")

	// ErrTopicAliasInvalid is wrapped by the error DecodePublish returns for
	// a Topic Alias of 0, together with [ErrMalformedPacket] and
	// [ErrProtocolViolation]: §3.3.4 makes it a Protocol Error with its own
	// reason code, 0x94 (Topic Alias invalid), which a receiver answers with
	// DISCONNECT.
	ErrTopicAliasInvalid = errors.New("mqtt: topic alias invalid")

	// ErrStringTooLong indicates an attempt to encode a UTF-8 string or
	// binary field longer than 65535 bytes, which the two-byte length
	// prefix cannot represent. Guards against silent uint16 truncation.
	ErrStringTooLong = errors.New("mqtt: string exceeds 65535 bytes")

	// ErrFrameTooLarge indicates a fixed header advertising a remaining
	// length beyond the caller-supplied limit (see [ReadFrame]), or an
	// outbound packet whose body exceeds the variable-byte-integer range.
	// The size is checked before any body buffer is allocated.
	ErrFrameTooLarge = errors.New("mqtt: remaining length exceeds limit")

	// ErrConnectionRefused is wrapped by every error [V3ConnackError]
	// returns for a refusing MQTT 3.1.1 CONNACK.
	//
	// Deprecated: it belongs to [V3ConnackError]; the client reports a
	// refusing CONNACK as a *mqtt.ReasonError. It will be removed in the
	// next major version.
	ErrConnectionRefused = errors.New("mqtt: connection refused")
)

// FrameTooLargeError is the error [ReadFrame] returns for an inbound frame
// whose total size exceeds the limit it was given. It matches
// [ErrFrameTooLarge] under [errors.Is] and carries what a receiver needs to
// read past the frame instead of dropping the connection: the fixed-header
// byte and the remaining length still unread on the stream. When
// [ReadFrame] returns it, the stream is positioned at the first byte of the
// frame's body — exactly Remaining bytes belong to the oversized frame.
type FrameTooLargeError struct {
	// Header is the frame's fixed-header byte (packet type and flags).
	Header byte
	// Remaining is the frame's remaining length: the body bytes that are
	// still unread on the stream.
	Remaining uint32
	// Size is the frame's total size (fixed header, length field, body),
	// the quantity the limit applies to.
	Size uint64
	// Limit is the maximum the frame was checked against.
	Limit uint32
}

// Error implements error with the same text [ReadFrame] has always used.
func (e *FrameTooLargeError) Error() string {
	return fmt.Sprintf("%s: %d > %d", ErrFrameTooLarge.Error(), e.Size, e.Limit)
}

// Is reports a match for [ErrFrameTooLarge].
func (e *FrameTooLargeError) Is(target error) bool { return target == ErrFrameTooLarge }

// PublishContentError is the error [DecodePublish] returns on an MQTT 5.0
// link for a PUBLISH whose structure is intact but whose content breaks a
// rule the publisher, not the server, controls: the topic name or a string
// property (Content Type, Response Topic, a User Property key or value)
// that is not well-formed UTF-8 or carries U+0000 (§1.5.4), a topic name
// with a wildcard character ([MQTT-3.3.2-2]), a Payload Format
// Indicator other than 0 or 1 (§3.3.2.3.2), or a Subscription Identifier
// of 0 (§3.3.2.3.8), which a broker can forward from the publisher. It matches
// [ErrMalformedPacket] under [errors.Is], so a caller that treats every
// decode failure alike keeps working.
//
// Together with this error [DecodePublish] returns the decoded packet,
// whose packet identifier, QoS and Topic Alias are reliable: a receiver can
// refuse the one Application Message with a failure code in its PUBACK or
// PUBREC, as §5.4.9.2 describes for disallowed code points, and keep its topic-alias table in step, instead
// of closing a connection that every other publisher's messages share.
// Reason names the rule that failed; it carries no bytes of the packet.
type PublishContentError struct {
	Reason string
}

// Error implements error.
func (e *PublishContentError) Error() string {
	return ErrMalformedPacket.Error() + ": PUBLISH content: " + e.Reason
}

// Is reports a match for [ErrMalformedPacket].
func (e *PublishContentError) Is(target error) bool { return target == ErrMalformedPacket }

// wrapMalformed annotates a decode failure with context while keeping
// [ErrMalformedPacket] in the error chain for [errors.Is].
func wrapMalformed(reason string) error {
	return fmt.Errorf("%w: %s", ErrMalformedPacket, reason)
}
