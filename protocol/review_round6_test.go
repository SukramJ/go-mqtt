// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package protocol

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

// Regression tests for the codec findings of review phase 1 (2026-11-29,
// notes/review/2026-11-28/phase-1-P.md).

// TestEncodersApplyTheTopicRules (MQ-P1-wire-04): an encoder refuses what
// its own decoder and a conforming peer reject.
func TestEncodersApplyTheTopicRules(t *testing.T) {
	alias := uint16(1)
	bad := []struct {
		name string
		enc  func(io.Writer) error
	}{
		{"publish wildcard +", (&PublishPacket{Version: V50, Topic: "a/+"}).Encode},
		{"publish wildcard #", (&PublishPacket{Version: V311, Topic: "#"}).Encode},
		{"publish empty 3.1.1", (&PublishPacket{Version: V311, Topic: ""}).Encode},
		{"publish empty 5.0 without alias", (&PublishPacket{Version: V50, Topic: ""}).Encode},
		{"publish response topic wildcard", (&PublishPacket{Version: V50, Topic: "a", Properties: &Properties{ResponseTopic: "r/#"}}).Encode},
		{"subscribe # not last", (&SubscribePacket{Version: V50, PacketID: 1, Subscriptions: []Subscription{{Filter: "a/#/b"}}}).Encode},
		{"unsubscribe # not last", (&UnsubscribePacket{Version: V50, PacketID: 1, Filters: []string{"a/#/b"}}).Encode},
		{"will topic wildcard", (&ConnectPacket{Version: V50, ClientID: "c", Will: &Will{Topic: "w/#"}}).Encode},
	}
	for _, tc := range bad {
		if err := tc.enc(io.Discard); !errors.Is(err, ErrProtocolViolation) {
			t.Errorf("%s: err = %v, want ErrProtocolViolation", tc.name, err)
		}
	}
	var buf bytes.Buffer
	p := &PublishPacket{Version: V50, Topic: "", Properties: &Properties{TopicAlias: &alias}}
	if err := p.Encode(&buf); err != nil {
		t.Fatalf("5.0 PUBLISH with a Topic Alias and an empty topic: %v", err)
	}
}

// TestEncodeConnectEmptyClientIDNeedsCleanSession311 (MQ-P1-wire-13,
// [MQTT-3.1.3-7]).
func TestEncodeConnectEmptyClientIDNeedsCleanSession311(t *testing.T) {
	if err := (&ConnectPacket{Version: V311}).Encode(io.Discard); !errors.Is(err, ErrProtocolViolation) {
		t.Fatalf("err = %v, want ErrProtocolViolation", err)
	}
	if err := (&ConnectPacket{Version: V311, CleanStart: true}).Encode(io.Discard); err != nil {
		t.Fatalf("clean: %v", err)
	}
	if err := (&ConnectPacket{Version: V50}).Encode(io.Discard); err != nil {
		t.Fatalf("5.0 (the broker assigns one): %v", err)
	}
}

// TestSharedSubscriptionRefusesNoLocal (MQ-P1-wire-05, [MQTT-3.8.3-4]).
func TestSharedSubscriptionRefusesNoLocal(t *testing.T) {
	sub := []Subscription{{Filter: "$share/g/a", Options: SubscribeOptions{NoLocal: true}}}
	if err := (&SubscribePacket{Version: V50, PacketID: 1, Subscriptions: sub}).Encode(io.Discard); !errors.Is(err, ErrProtocolViolation) {
		t.Fatalf("5.0 err = %v, want ErrProtocolViolation", err)
	}
	// On 3.1.1 the No Local bit is not encoded, so nothing to refuse.
	if err := (&SubscribePacket{Version: V311, PacketID: 1, Subscriptions: sub}).Encode(io.Discard); err != nil {
		t.Fatalf("3.1.1 err = %v", err)
	}
	ok := []Subscription{{Filter: "a/b", Options: SubscribeOptions{NoLocal: true}}}
	if err := (&SubscribePacket{Version: V50, PacketID: 1, Subscriptions: ok}).Encode(io.Discard); err != nil {
		t.Fatalf("No Local on a plain filter: %v", err)
	}
}

// TestMatchTopicFailsClosedOnAnInvalidFilter (MQ-P1-api-10).
func TestMatchTopicFailsClosedOnAnInvalidFilter(t *testing.T) {
	for _, topic := range []string{"a/x", "a/x/b", "a"} {
		if MatchTopic("a/#/b", topic) {
			t.Errorf("MatchTopic(a/#/b, %s) = true, want false", topic)
		}
	}
	if !MatchTopic("a/#", "a/x/y") || !MatchTopic("#", "a") {
		t.Fatal("a trailing # stopped matching")
	}
}

// TestReadFrameCutInsideAFrame (MQ-P1-err-08): a stream cut after the
// first byte is io.ErrUnexpectedEOF; a close between frames stays io.EOF.
func TestReadFrameCutInsideAFrame(t *testing.T) {
	cases := []struct {
		name string
		in   []byte
		want error
	}{
		{"nothing", nil, io.EOF},
		{"header only", []byte{0xD0}, io.ErrUnexpectedEOF},
		{"mid varint", []byte{0x30, 0x80}, io.ErrUnexpectedEOF},
		{"before the body", []byte{0x30, 0x02}, io.ErrUnexpectedEOF},
		{"inside the body", []byte{0x30, 0x03, 0x00}, io.ErrUnexpectedEOF},
	}
	for _, tc := range cases {
		if _, err := ReadFrame(bytes.NewReader(tc.in), 1<<20); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", tc.name, err, tc.want)
		}
	}
}
