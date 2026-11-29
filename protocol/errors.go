// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package protocol

import (
	"errors"
	"fmt"
)

// Sentinel errors returned by the codec. All decode-side failures wrap
// [ErrMalformedPacket] (or [ErrFrameTooLarge]); all encode-side input
// violations wrap [ErrProtocolViolation] or [ErrStringTooLong]. Callers
// match them with [errors.Is].
var (
	// ErrMalformedPacket indicates a packet whose bytes could not be
	// decoded per the MQTT spec (truncated field, illegal length,
	// disallowed/duplicate property, ...). Every decoder returns a value
	// wrapping this sentinel; decoders never panic on arbitrary input.
	ErrMalformedPacket = errors.New("mqtt: malformed packet")

	// ErrProtocolViolation indicates a semantically illegal packet — one
	// that is structurally decodable but forbidden by the spec (e.g. a
	// v3.1.1 CONNECT carrying a password without a username).
	ErrProtocolViolation = errors.New("mqtt: protocol violation")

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

// wrapMalformed annotates a decode failure with context while keeping
// [ErrMalformedPacket] in the error chain for [errors.Is].
func wrapMalformed(reason string) error {
	return fmt.Errorf("%w: %s", ErrMalformedPacket, reason)
}
