// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package protocol

import (
	"bytes"
	"errors"
	"testing"
)

// TestTopicAliasZeroWrapsItsSentinel (MQ-P3-peer-172): a Topic Alias of 0
// wraps ErrTopicAliasInvalid next to the two sentinels it wrapped before.
func TestTopicAliasZeroWrapsItsSentinel(t *testing.T) {
	_, err := DecodePublish(V50, 0x30, []byte{0x00, 0x01, 't', 0x03, 0x23, 0x00, 0x00})
	for _, want := range []error{ErrTopicAliasInvalid, ErrMalformedPacket, ErrProtocolViolation} {
		if !errors.Is(err, want) {
			t.Errorf("alias 0: err = %v, want it to match %v", err, want)
		}
	}
	_, err = DecodePublish(V50, 0x30, []byte{0x00, 0x01, 't', 0x03, 0x23, 0x00, 0x01})
	if errors.Is(err, ErrTopicAliasInvalid) {
		t.Errorf("alias 1 decoded with ErrTopicAliasInvalid: %v", err)
	}
}

// TestAckPacketEncodeMatchesEncodeAck (MQ-P3-api-18): Encode is the new
// name; the deprecated EncodeAck writes the same bytes.
func TestAckPacketEncodeMatchesEncodeAck(t *testing.T) {
	p := &AckPacket{Version: V50, Type: Pubrec, PacketID: 7, ReasonCode: 0x10}
	var a, b bytes.Buffer
	if err := p.Encode(&a); err != nil {
		t.Fatal(err)
	}
	if err := p.EncodeAck(&b); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a.Bytes(), b.Bytes()) {
		t.Fatalf("Encode %x, EncodeAck %x", a.Bytes(), b.Bytes())
	}
}
