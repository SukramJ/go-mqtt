// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package protocol

import (
	"errors"
	"regexp"
	"strings"
	"testing"
)

// table24 is a literal copy of MQTT 5.0 Table 2-4 (Properties): the
// identifier and the "Packet / Will Properties" column, spelled as the
// table spells it. It is deliberately not derived from propertySpec, so
// a wrong bit there fails TestPropertySpecMatchesTable24 (MQ-P1-test-09).
var table24 = map[byte][]string{
	0x01: {"PUBLISH", "Will Properties"},
	0x02: {"PUBLISH", "Will Properties"},
	0x03: {"PUBLISH", "Will Properties"},
	0x08: {"PUBLISH", "Will Properties"},
	0x09: {"PUBLISH", "Will Properties"},
	0x0B: {"PUBLISH", "SUBSCRIBE"},
	0x11: {"CONNECT", "CONNACK", "DISCONNECT"},
	0x12: {"CONNACK"},
	0x13: {"CONNACK"},
	0x15: {"CONNECT", "CONNACK", "AUTH"},
	0x16: {"CONNECT", "CONNACK", "AUTH"},
	0x17: {"CONNECT"},
	0x18: {"Will Properties"},
	0x19: {"CONNECT"},
	0x1A: {"CONNACK"},
	0x1C: {"CONNACK", "DISCONNECT"},
	0x1F: {"CONNACK", "PUBACK", "PUBREC", "PUBREL", "PUBCOMP", "SUBACK", "UNSUBACK", "DISCONNECT", "AUTH"},
	0x21: {"CONNECT", "CONNACK"},
	0x22: {"CONNECT", "CONNACK"},
	0x23: {"PUBLISH"},
	0x24: {"CONNACK"},
	0x25: {"CONNACK"},
	0x26: {
		"CONNECT", "CONNACK", "PUBLISH", "Will Properties", "PUBACK", "PUBREC", "PUBREL", "PUBCOMP",
		"SUBSCRIBE", "SUBACK", "UNSUBSCRIBE", "UNSUBACK", "DISCONNECT", "AUTH",
	},
	0x27: {"CONNECT", "CONNACK"},
	0x28: {"CONNACK"},
	0x29: {"CONNACK"},
	0x2A: {"CONNACK"},
}

func TestPropertySpecMatchesTable24(t *testing.T) {
	t.Parallel()

	slot := map[string]propTarget{
		"CONNECT": tgConnect, "CONNACK": tgConnack, "PUBLISH": tgPublish, "Will Properties": willBit,
		"PUBACK": tgPuback, "PUBREC": tgPubrec, "PUBREL": tgPubrel, "PUBCOMP": tgPubcomp,
		"SUBSCRIBE": tgSubscribe, "SUBACK": tgSuback, "UNSUBSCRIBE": tgUnsubscribe, "UNSUBACK": tgUnsuback,
		"DISCONNECT": tgDisconnect, "AUTH": tgAuth,
	}
	for id, names := range table24 {
		var want propTarget
		for _, n := range names {
			bit, ok := slot[n]
			if !ok {
				t.Fatalf("0x%02X: unknown packet name %q in table24", id, n)
			}
			want |= bit
		}
		if got, ok := propertySpec[id]; !ok {
			t.Errorf("0x%02X: in Table 2-4, missing from propertySpec", id)
		} else if got != want {
			t.Errorf("0x%02X: propertySpec = %#x, Table 2-4 = %#x (%v)", id, got, want, names)
		}
	}
	for id := range propertySpec {
		if _, ok := table24[id]; !ok {
			t.Errorf("0x%02X: in propertySpec, not in Table 2-4", id)
		}
	}
}

// TestDecodeUTF8Edges feeds the edge cases of [MQTT-1.5.4-1] (3.1.1
// [MQTT-1.5.3-1]) and [MQTT-1.5.4-2] (3.1.1 [MQTT-1.5.3-2]) (and the BOM of
// [MQTT-1.5.4-3], 3.1.1 [MQTT-1.5.3-3]) through DecodePublish,
// once as the topic name and once (MQTT 5.0) as a Content Type property
// string. The decoder checks well-formedness and U+0000 only
// (cursor.readString): an ill-formed sequence or U+0000 is malformed, a
// BOM is kept, and a noncharacter (U+FFFF) or a control character other
// than U+0000 is accepted as it stands (MQ-P1-test-09).
func TestDecodeUTF8Edges(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		s    string
		ok   bool
	}{
		{"plain", "a", true},
		{"U+0000", "a\x00b", false},
		{"surrogate U+D800", "\xed\xa0\x80", false},
		{"surrogate U+DFFF", "\xed\xbf\xbf", false},
		{"overlong '/'", "\xc0\xaf", false},
		{"overlong U+0000", "\xc0\x80", false},
		{"above U+10FFFF", "\xf4\x90\x80\x80", false},
		{"truncated sequence", "\xe2\x82", false},
		{"lone continuation byte", "\x80", false},
		{"0xFF byte", "\xff", false},
		{"BOM kept", "\xef\xbb\xbfa", true},
		{"noncharacter U+FFFF accepted", "\xef\xbf\xbf", true},
		{"control U+0001 accepted", "\x01", true},
		{"largest code point U+10FFFF", "\xf4\x8f\xbf\xbf", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			// Topic name, MQTT 3.1.1, QoS 0.
			var body []byte
			body = append(body, byte(len(tc.s)>>8), byte(len(tc.s)))
			body = append(body, tc.s...)
			body = append(body, "payload"...)
			p, err := DecodePublish(V311, byte(Publish)<<4, body)
			checkUTF8Result(t, "topic", tc.ok, err)
			if tc.ok && p.Topic != tc.s {
				t.Errorf("topic = %x, want %x (kept as received)", p.Topic, tc.s)
			}

			// Content Type (0x03), MQTT 5.0, QoS 0, topic "t".
			var prop []byte
			prop = append(prop, 0x03, byte(len(tc.s)>>8), byte(len(tc.s)))
			prop = append(prop, tc.s...)
			body = []byte{0x00, 0x01, 't', byte(len(prop))}
			body = append(body, prop...)
			p, err = DecodePublish(V50, byte(Publish)<<4, body)
			checkUTF8Result(t, "content type", tc.ok, err)
			if tc.ok && p.Properties.ContentType != tc.s {
				t.Errorf("content type = %x, want %x", p.Properties.ContentType, tc.s)
			}
		})
	}
}

func checkUTF8Result(t *testing.T, where string, ok bool, err error) {
	t.Helper()
	switch {
	case ok && err != nil:
		t.Fatalf("%s: unexpected error %v", where, err)
	case !ok && !errors.Is(err, ErrMalformedPacket):
		t.Fatalf("%s: err = %v, want ErrMalformedPacket", where, err)
	}
}

// topicRegexpOracle is a reference for MatchTopic built a third way, as a
// regular expression, so it shares neither the walk nor the split of
// matchTopicBySplit (MQ-P1-test-09). It answers only for the shapes it can
// decide without the implementation's helpers — a valid filter that either
// does not start with "$share" or is "$share/<letters or digits>/<filter>"
// with a non-empty filter that is not itself shared — and a valid topic
// name; otherwise decided is false.
func topicRegexpOracle(filter, topic string) (match, decided bool) {
	if ValidateTopicName(topic) != nil || ValidateTopicFilter(filter) != nil {
		return false, false
	}
	if strings.HasPrefix(filter, "$share") {
		parts := strings.SplitN(filter, "/", 3)
		if len(parts) != 3 || parts[0] != "$share" || !shareNameRE.MatchString(parts[1]) ||
			parts[2] == "" || strings.HasPrefix(parts[2], "$share") {
			return false, false
		}
		filter = parts[2]
	}
	levels := strings.Split(filter, "/")
	// A topic whose first character is '$' is not matched by a filter
	// whose first level is a wildcard.
	if topic[0] == '$' && (levels[0] == "+" || levels[0] == "#") {
		return false, true
	}
	var pat strings.Builder
	pat.WriteString(`(?s)\A`)
	for i, lvl := range levels {
		if lvl == "#" {
			if i == 0 {
				pat.WriteString(`.*`)
			} else {
				pat.WriteString(`(?:/.*)?`)
			}
			break
		}
		if i > 0 {
			pat.WriteString(`/`)
		}
		if lvl == "+" {
			pat.WriteString(`[^/]*`)
		} else {
			pat.WriteString(regexp.QuoteMeta(lvl))
		}
	}
	pat.WriteString(`\z`)
	return regexp.MustCompile(pat.String()).MatchString(topic), true
}

var shareNameRE = regexp.MustCompile(`\A[A-Za-z0-9]+\z`)

func TestMatchTopicRegexpOracle(t *testing.T) {
	t.Parallel()

	filters := []string{
		"#", "+", "+/#", "+/+", "a", "a/#", "a/+", "a/+/c", "a//c", "/", "/#", "//",
		"$SYS/#", "$SYS/+", "$SYS", "$x/+/#", "$", "a/$SYS/#",
		"$share/g/#", "$share/g/+", "$share/g/+/x", "$share/g/$SYS/#", "$share/g/a/+", "$share/g/a",
	}
	topics := []string{
		"a", "a/b", "a/b/c", "a//c", "/", "//", "/a", "a/", "x",
		"$SYS", "$SYS/x", "$SYS/x/y", "$x/b", "$", "a/$SYS", "a/$SYS/x",
	}
	decided := 0
	for _, f := range filters {
		for _, tp := range topics {
			want, ok := topicRegexpOracle(f, tp)
			if !ok {
				continue
			}
			decided++
			if got := MatchTopic(f, tp); got != want {
				t.Errorf("MatchTopic(%q, %q) = %v, oracle %v", f, tp, got, want)
			}
		}
	}
	if decided < len(filters)*len(topics)/2 {
		t.Fatalf("oracle decided only %d pairs", decided)
	}
}
