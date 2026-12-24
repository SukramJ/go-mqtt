// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package protocol

import (
	"encoding/binary"
	"errors"
	"strings"
	"testing"
)

func lenPrefixed(s string) []byte {
	b := make([]byte, 2, 2+len(s))
	binary.BigEndian.PutUint16(b, uint16(len(s))) //nolint:gosec // test strings are short
	return append(b, s...)
}

// qos1Body builds a QoS 1 PUBLISH body (topic, identifier 7, then on V50 a
// property block) for DecodePublish.
func qos1Body(v Version, topic string, props []byte) []byte {
	b := append(lenPrefixed(topic), 0, 7)
	if v == V50 {
		b = append(b, byte(len(props)))
		b = append(b, props...)
	}
	return append(b, 'p')
}

// TestDecodePublishContentErrors: on V50 a content failure yields the decoded packet with a
// *PublishContentError that matches ErrMalformedPacket and names no peer
// bytes; a structural failure after it, and every failure on V311, yields
// a nil packet and a plain error.
func TestDecodePublishContentErrors(t *testing.T) {
	t.Parallel()
	badUP := append(append([]byte{0x26}, lenPrefixed("k")...), lenPrefixed("\xC3\x28")...)
	alias := []byte{0x23, 0x00, 0x03}
	cases := []struct {
		name    string
		v       Version
		topic   string
		props   []byte
		content bool // want packet + *PublishContentError
		plain   bool // want nil packet + plain error
	}{
		{"user property ill-formed", V50, "a/b", badUP, true, false},
		{"content type U+0000", V50, "a/b", append([]byte{0x03}, lenPrefixed("x\x00")...), true, false},
		{"response topic ill-formed", V50, "a/b", append([]byte{0x08}, lenPrefixed("\xFF")...), true, false},
		{"payload format 2", V50, "a/b", []byte{0x01, 0x02}, true, false},
		{"topic wildcard", V50, "a/#", nil, true, false},
		{"topic ill-formed with alias", V50, "a/\xFF", alias, true, false},
		{"content then duplicate property", V50, "a/b", append(append([]byte{}, badUP...), 0x01, 0x00, 0x01, 0x01), false, true},
		{"content then unknown property", V50, "a/b", append(append([]byte{}, badUP...), 0x7F), false, true},
		{"topic alias zero", V50, "a/b", []byte{0x23, 0x00, 0x00}, false, true},
		{"v311 topic ill-formed", V311, "a/\xFF", nil, false, true},
		{"v311 topic wildcard", V311, "a/+", nil, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			body := qos1Body(tc.v, tc.topic, tc.props)
			p, err := DecodePublish(tc.v, 0x32, body)
			if !errors.Is(err, ErrMalformedPacket) {
				t.Fatalf("err = %v, want one matching ErrMalformedPacket", err)
			}
			var ce *PublishContentError
			isContent := errors.As(err, &ce)
			switch {
			case tc.content:
				if !isContent || p == nil {
					t.Fatalf("got (%v, %v), want the packet and a *PublishContentError", p, err)
				}
				if p.PacketID != 7 || p.QoS != 1 {
					t.Fatalf("packet id/qos = %d/%d, want 7/1", p.PacketID, p.QoS)
				}
				if len(tc.props) == 3 && tc.props[0] == 0x23 && (p.Properties == nil || p.Properties.TopicAlias == nil || *p.Properties.TopicAlias != 3) {
					t.Fatal("topic alias lost on a content error")
				}
				for _, peer := range []string{"\xC3\x28", "\xFF", "\x00"} {
					if strings.Contains(err.Error(), peer) {
						t.Fatalf("error text carries peer bytes: %q", err.Error())
					}
				}
			case tc.plain:
				if isContent || p != nil {
					t.Fatalf("got (%v, %v), want a nil packet and a plain error", p, err)
				}
			}
		})
	}
}
