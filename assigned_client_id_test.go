// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

import (
	"context"
	"errors"
	"testing"

	"sukramj.dev/go-mqtt/protocol"
)

// TestRefusedAssignedClientIDIsNotReused: a client identifier the broker
// assigned and later refuses with 0x85 is dropped, so the connect after
// asks for a new one with a clean start; any other refusal keeps it.
func TestRefusedAssignedClientIDIsNotReused(t *testing.T) {
	for _, tc := range []struct {
		reason    protocol.ReasonCode
		wantID    string
		wantClean bool
	}{
		{protocol.ClientIdentifierNotValid, "", true},
		{protocol.NotAuthorized, "assigned-1", false},
	} {
		t.Run(tc.reason.String(), func(t *testing.T) {
			b := newMockBroker(t)
			b.SetConnackProperties(&protocol.Properties{AssignedClientID: "assigned-1"})
			cfg := newIntegrationConfig(b.URL(), "")
			cfg.CleanStart = false
			cfg.SessionExpirySeconds = 60
			c := NewTCPClient(cfg)
			mustConnect(t, c)
			_ = c.Disconnect(context.Background())
			b.SetConnackProperties(nil)

			b.RejectNextConnect(byte(tc.reason))
			var re *ReasonError
			if err := c.Connect(context.Background()); !errors.As(err, &re) || re.Code != tc.reason {
				t.Fatalf("second connect: %v, want %s", err, tc.reason)
			}
			if b.CleanStart() {
				t.Fatal("the second connect did not ask to resume under the assigned identifier")
			}
			if got := c.buildConnectPacket().ClientID; got != tc.wantID {
				t.Fatalf("next CONNECT carries ClientID %q, want %q", got, tc.wantID)
			}
			mustConnect(t, c)
			defer func() { _ = c.Disconnect(context.Background()) }()
			if b.CleanStart() != tc.wantClean {
				t.Fatalf("third connect Clean Start = %v, want %v", b.CleanStart(), tc.wantClean)
			}
		})
	}
}
