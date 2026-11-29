// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

import (
	"errors"
	"testing"

	"sukramj.dev/go-mqtt/protocol"
)

// TestValidateConnackLimits calls validateConnackLimits directly
// (MQ-P0-err-10). Through Connect it is unreachable: the property decoder
// already rejects a zero Receive Maximum or Maximum Packet Size (see
// TestConnectRejectsZeroReceiveMaximum), so this is the only test that
// keeps the defence-in-depth check from rotting.
func TestValidateConnackLimits(t *testing.T) {
	t.Parallel()

	zero16, one16 := uint16(0), uint16(1)
	zero32, one32, six32 := uint32(0), uint32(1), uint32(6)
	cases := []struct {
		name string
		v    protocol.Version
		p    *protocol.Properties
		bad  bool
	}{
		{"v5 no properties", protocol.V50, nil, false},
		{"v5 Receive Maximum 0", protocol.V50, &protocol.Properties{ReceiveMaximum: &zero16}, true},
		{"v5 Maximum Packet Size 0", protocol.V50, &protocol.Properties{MaximumPacketSize: &zero32}, true},
		{"v5 Receive Maximum 1, Maximum Packet Size 1", protocol.V50, &protocol.Properties{ReceiveMaximum: &one16, MaximumPacketSize: &one32}, true},
		{"v5 Receive Maximum 1, Maximum Packet Size 6", protocol.V50, &protocol.Properties{ReceiveMaximum: &one16, MaximumPacketSize: &six32}, false},
		{"v3.1.1 Receive Maximum 0 ignored", protocol.V311, &protocol.Properties{ReceiveMaximum: &zero16}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateConnackLimits(tc.v, &protocol.ConnackPacket{Properties: tc.p})
			if (err != nil) != tc.bad {
				t.Fatalf("err = %v, want refused = %v", err, tc.bad)
			}
			if tc.bad && !errors.Is(err, protocol.ErrProtocolViolation) {
				t.Fatalf("%v does not wrap protocol.ErrProtocolViolation", err)
			}
		})
	}
}
