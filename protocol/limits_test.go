// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package protocol

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

// publishBodyWithUserProps builds a v5 QoS 0 PUBLISH body on topic "t"
// whose property block holds n empty User Properties followed by tail
// (raw property bytes, possibly malformed).
func publishBodyWithUserProps(n int, tail []byte) []byte {
	var props bytes.Buffer
	for range n {
		props.Write([]byte{0x26, 0, 0, 0, 0})
	}
	props.Write(tail)
	var body bytes.Buffer
	body.Write([]byte{0, 1, 't'})
	appendVarint(&body, uint32(props.Len())) //nolint:gosec // test sizes are small
	body.Write(props.Bytes())
	return body.Bytes()
}

// TestRepeatedPropertiesCapped guards the decoder's bound on repeatable
// properties: a well-formed block with more User Properties than
// MaxRepeatedProperties keeps the cap, counts the rest, and is not
// rejected; a malformed value past the cap still fails the packet.
func TestRepeatedPropertiesCapped(t *testing.T) {
	const n = MaxRepeatedProperties + 976
	p, err := DecodePublish(V50, 0x30, publishBodyWithUserProps(n, nil))
	if err != nil {
		t.Fatalf("DecodePublish: %v", err)
	}
	if got := len(p.Properties.UserProperties); got != MaxRepeatedProperties {
		t.Fatalf("kept %d user properties, want %d", got, MaxRepeatedProperties)
	}
	if got := p.Properties.Dropped(); got != n-MaxRepeatedProperties {
		t.Fatalf("Dropped() = %d, want %d", got, n-MaxRepeatedProperties)
	}

	bad := []byte{0x26, 0, 1, 0xFF, 0, 0} // key is not well-formed UTF-8
	if _, err := DecodePublish(V50, 0x30, publishBodyWithUserProps(n, bad)); !errors.Is(err, ErrMalformedPacket) {
		t.Fatalf("malformed user property past the cap: err = %v, want ErrMalformedPacket", err)
	}
	nul := []byte{0x26, 0, 1, 0, 0, 0} // key holds U+0000
	if _, err := DecodePublish(V50, 0x30, publishBodyWithUserProps(n, nul)); !errors.Is(err, ErrMalformedPacket) {
		t.Fatalf("U+0000 user property past the cap: err = %v, want ErrMalformedPacket", err)
	}

	var ids bytes.Buffer
	for range MaxRepeatedProperties + 10 {
		ids.Write([]byte{0x0B, 0x01})
	}
	ids.Write([]byte{0x0B, 0x00}) // identifier 0 past the cap: still malformed
	if _, err := DecodePublish(V50, 0x30, publishBodyWithUserProps(0, ids.Bytes())); !errors.Is(err, ErrMalformedPacket) {
		t.Fatalf("subscription identifier 0 past the cap: err = %v, want ErrMalformedPacket", err)
	}
	p, err = DecodePublish(V50, 0x30, publishBodyWithUserProps(0, ids.Bytes()[:ids.Len()-2]))
	if err != nil {
		t.Fatalf("DecodePublish: %v", err)
	}
	if got := len(p.Properties.SubscriptionIdentifiers); got != MaxRepeatedProperties {
		t.Fatalf("kept %d subscription identifiers, want %d", got, MaxRepeatedProperties)
	}
	if got := p.Properties.Dropped(); got != 10 {
		t.Fatalf("Dropped() = %d, want 10", got)
	}
	var none *Properties
	if none.Dropped() != 0 {
		t.Fatal("nil Properties reports dropped values")
	}
}

// TestRepeatedPropertiesAllocationBounded is the allocation guard for the
// cap: decoding a frame of empty User Properties costs a bounded multiple
// of the cap, not of the frame size.
func TestRepeatedPropertiesAllocationBounded(t *testing.T) {
	body := publishBodyWithUserProps(200_000, nil) // ~1 MB of properties
	var p *PublishPacket
	allocs := testing.AllocsPerRun(5, func() {
		var err error
		if p, err = DecodePublish(V50, 0x30, body); err != nil {
			t.Fatal(err)
		}
	})
	// One string per kept key and value plus slice growth; nothing per
	// dropped value.
	if limit := float64(3*MaxRepeatedProperties + 64); allocs > limit {
		t.Fatalf("DecodePublish allocated %.0f times for %d user properties, limit %.0f",
			allocs, 200_000, limit)
	}
	if p.Properties.Dropped() != 200_000-MaxRepeatedProperties {
		t.Fatalf("Dropped() = %d", p.Properties.Dropped())
	}
}

// matchTopicBySplit is the matcher's previous, splitting form, kept as the
// reference the in-place walk must agree with (with the fail-closed '#'
// rule of phase 1).
func matchTopicBySplit(filter, topic string) bool {
	if _, wrapped, ok := splitShared(filter); ok {
		filter = wrapped
	}
	if topic != "" && topic[0] == '$' && filter != "" && (filter[0] == '#' || filter[0] == '+') {
		return false
	}
	fl, tl := strings.Split(filter, "/"), strings.Split(topic, "/")
	for i, f := range fl {
		if f == "#" {
			// Only as the last level (MQ-P1-api-10: an invalid filter
			// matches nothing).
			return i == len(fl)-1
		}
		if i >= len(tl) {
			return false
		}
		if f == "+" {
			continue
		}
		if f != tl[i] {
			return false
		}
	}
	return len(fl) == len(tl)
}

// TestMatchTopicWalkAgreesWithSplit compares the in-place matcher with
// the splitting reference over every pair of a filter and topic corpus.
func TestMatchTopicWalkAgreesWithSplit(t *testing.T) {
	filters := []string{
		"", "#", "+", "/", "/#", "+/#", "a", "a/", "a/#", "a/+", "a/+/c", "+/+",
		"a/b/c", "a//c", "+//#", "$SYS/#", "$share/g/a/+", "$share/g/#", "a/b/#", "//", "+/+/+",
	}
	topics := []string{
		"", "/", "a", "a/", "a/b", "a/b/c", "a//c", "a/b/c/d", "/a", "//", "$SYS/x",
		"b", "a/c", "x/y/z",
	}
	for _, f := range filters {
		for _, tp := range topics {
			if got, want := MatchTopic(f, tp), matchTopicBySplit(f, tp); got != want {
				t.Errorf("MatchTopic(%q, %q) = %v, split reference says %v", f, tp, got, want)
			}
		}
	}
}

// FuzzMatchTopicWalk extends the agreement to arbitrary filter/topic pairs.
func FuzzMatchTopicWalk(f *testing.F) {
	f.Add("a/+/#", "a/b/c")
	f.Add("+/+", "/")
	f.Add("$share/g/#", "$x")
	f.Fuzz(func(t *testing.T, filter, topic string) {
		if got, want := MatchTopic(filter, topic), matchTopicBySplit(filter, topic); got != want {
			t.Fatalf("MatchTopic(%q, %q) = %v, split reference says %v", filter, topic, got, want)
		}
	})
}

// TestMatchTopicDoesNotAllocate is the allocation guard for the matcher:
// a peer-chosen topic of tens of thousands of levels costs no allocation.
func TestMatchTopicDoesNotAllocate(t *testing.T) {
	deep := strings.Repeat("a/", 30_000) + "z"
	for _, filter := range []string{"#", "a/+/#", "+/+/x", "a/a/a/b", "$share/g/a/#"} {
		if n := testing.AllocsPerRun(10, func() { MatchTopic(filter, deep) }); n != 0 {
			t.Errorf("MatchTopic(%q, deep topic) allocated %.0f times", filter, n)
		}
	}
}

// TestFrameTooLargeErrorPositionsReader guards what a receiver needs to
// read past an oversized frame: the typed error with header and remaining
// length, matching ErrFrameTooLarge, and the reader left at the body.
func TestFrameTooLargeErrorPositionsReader(t *testing.T) {
	var stream bytes.Buffer
	stream.WriteByte(0x32)
	appendVarint(&stream, 1000)
	stream.Write(bytes.Repeat([]byte{'x'}, 1000))
	stream.Write([]byte{0xD0, 0x00}) // PINGRESP
	r := bufio.NewReader(&stream)

	_, err := ReadFrame(r, 100)
	var tl *FrameTooLargeError
	if !errors.As(err, &tl) || !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("err = %v, want a *FrameTooLargeError matching ErrFrameTooLarge", err)
	}
	if tl.Header != 0x32 || tl.Remaining != 1000 || tl.Size != 1003 || tl.Limit != 100 {
		t.Fatalf("error fields = %+v", *tl)
	}
	if want := "mqtt: remaining length exceeds limit: 1003 > 100"; err.Error() != want {
		t.Fatalf("Error() = %q, want %q", err.Error(), want)
	}
	if _, err := io.CopyN(io.Discard, r, int64(tl.Remaining)); err != nil {
		t.Fatal(err)
	}
	f, err := ReadFrame(r, 100)
	if err != nil || f.PacketType() != Pingresp {
		t.Fatalf("next frame = %v, %v; want PINGRESP", f.PacketType(), err)
	}
}

// TestV3ConnackErrorWrapsSentinel guards that every refusal is matchable.
func TestV3ConnackErrorWrapsSentinel(t *testing.T) {
	for _, code := range []byte{1, 2, 3, 4, 5, 6, 0xFF} {
		if err := V3ConnackError(code); !errors.Is(err, ErrConnectionRefused) {
			t.Errorf("V3ConnackError(%d) = %v, want ErrConnectionRefused", code, err)
		}
	}
}
