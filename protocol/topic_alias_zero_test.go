// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package protocol

import (
	"errors"
	"testing"
)

// TestTopicAliasZeroWrapsProtocolViolation: a Topic Alias of 0 wraps
// ErrMalformedPacket, as every decode failure does, and also ErrProtocolViolation, so the receiver can
// answer it with 0x94 (§3.3.4, Topic Alias rule 1); any other illegal
// property value wraps only ErrMalformedPacket.
func TestTopicAliasZeroWrapsProtocolViolation(t *testing.T) {
	publish := func(props []byte) []byte {
		body := make([]byte, 0, 6+len(props))
		body = append(body, 0x00, 0x01, 'a', 0x00, 0x01, byte(len(props)))
		return append(body, props...)
	}
	_, err := DecodePublish(V50, 0x32, publish([]byte{0x23, 0x00, 0x00}))
	if !errors.Is(err, ErrMalformedPacket) || !errors.Is(err, ErrProtocolViolation) {
		t.Fatalf("Topic Alias 0: err = %v, want both ErrMalformedPacket and ErrProtocolViolation", err)
	}
	_, err = DecodePublish(V50, 0x32, publish([]byte{0x01, 0x02}))
	if !errors.Is(err, ErrMalformedPacket) || errors.Is(err, ErrProtocolViolation) {
		t.Fatalf("Payload Format Indicator 2: err = %v, want ErrMalformedPacket only", err)
	}
}
