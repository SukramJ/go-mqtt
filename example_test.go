// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt_test

import (
	"errors"
	"fmt"

	mqtt "sukramj.dev/go-mqtt"
	"sukramj.dev/go-mqtt/protocol"
)

// A refusal by the broker arrives as a *ReasonError; its Code is compared
// with the reason-code constants of the protocol package (MQ-P3-doc-55:
// the example is compiled and run, so it cannot drift from the API).
func ExampleReasonError() {
	// What Publish returns when the broker answers PUBACK 0x87.
	var err error = &mqtt.ReasonError{Packet: "PUBLISH", Code: protocol.NotAuthorized}

	var re *mqtt.ReasonError
	if errors.As(fmt.Errorf("publish state: %w", err), &re) && re.Code == protocol.NotAuthorized {
		fmt.Printf("%s refused: %s\n", re.Packet, re.Code)
	}
	// Output: PUBLISH refused: Not authorized
}
