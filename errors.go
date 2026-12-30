// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

import (
	"errors"
	"fmt"
	"unicode/utf8"
)

// Sentinel errors returned by the client. Callers match them with
// [errors.Is]; a broker-supplied failure reason surfaces as a
// *[ReasonError] matched with [errors.As].
var (
	// ErrNotConnected is returned by Publish/Subscribe/Unsubscribe when no
	// session is currently established.
	ErrNotConnected = errors.New("mqtt: not connected")

	// ErrAlreadyConnected is returned (wrapped) by Connect when a session
	// is already established; [Lifecycle] treats it as an idempotent
	// no-op rather than a reconnect trigger.
	ErrAlreadyConnected = errors.New("mqtt: already connected")

	// ErrConnectionLost is returned (possibly wrapped) by Publish,
	// Subscribe and Unsubscribe when the connection drops before the
	// acknowledgement arrives, while waiting for a send permit, or
	// during the write.
	ErrConnectionLost = errors.New("mqtt: connection lost")

	// ErrAckTimeout is returned by Publish, Subscribe and Unsubscribe when
	// the broker's acknowledgement does not arrive within
	// [TCPConfig.AckTimeout], and by a QoS 1/2 Publish when no send permit
	// (the smaller of [TCPConfig.MaxInflight] and, on MQTT 5.0, the broker's
	// Receive Maximum) frees up within AckTimeout. A QoS 1/2 PUBLISH that timed out
	// waiting for its acknowledgement stays in flight: it is still
	// completed by a late acknowledgement, or resent after a reconnect that
	// resumes the session.
	ErrAckTimeout = errors.New("mqtt/tcp: timed out waiting for acknowledgement")

	// ErrPacketTooLarge is returned when an outbound packet would exceed
	// the broker-advertised Maximum Packet Size.
	ErrPacketTooLarge = errors.New("mqtt: packet exceeds maximum packet size")

	// ErrPacketIDExhausted is returned when no MQTT packet identifier is
	// free, i.e. all 65535 non-zero identifiers are in use by in-flight
	// QoS 1/2 publishes and pending SUBSCRIBE/UNSUBSCRIBE requests.
	ErrPacketIDExhausted = errors.New("mqtt: packet identifiers exhausted")

	// ErrBadBrokerURL is returned (wrapped) by Connect when
	// [TCPConfig.BrokerURL] does not parse, names an unsupported scheme, has
	// no host or carries userinfo.
	// When the URL carries userinfo, the error leaves the URL and the
	// parser's message out, so a password in it never reaches a log.
	ErrBadBrokerURL = errors.New("mqtt: bad broker url")

	// ErrInvalidConfig is wrapped by the errors Connect returns for a
	// [TCPConfig] it can never connect with (an invalid will topic or will
	// Response Topic); [ConnectWithRetry] gives up on it at once.
	ErrInvalidConfig = errors.New("mqtt: invalid configuration")

	// ErrInvalidCAFile is wrapped by the errors [NewClientTLSConfigWithCA]
	// returns for a CA file that holds no certificate, or a PEM block that
	// is not one.
	ErrInvalidCAFile = errors.New("mqtt: tls: CA file")

	// ErrLifecycleStarted is returned by [Lifecycle.Start] on a Lifecycle
	// that is already running.
	ErrLifecycleStarted = errors.New("mqtt.lifecycle: already started")

	// ErrLifecycleStopped is returned by [Lifecycle.Start] when Stop ran
	// before the first connection attempt completed.
	ErrLifecycleStopped = errors.New("mqtt.lifecycle: stopped during start")
)

// PacketTooLargeError is the error an outbound packet above the broker's
// Maximum Packet Size returns ([MQTT-3.2.2-15]); nothing is written. It
// matches [ErrPacketTooLarge] under [errors.Is], and its text is that
// sentinel's.
type PacketTooLargeError struct {
	// Size is the encoded size of the refused packet in bytes.
	Size int
	// Limit is the broker's Maximum Packet Size.
	Limit uint32
}

func (e *PacketTooLargeError) Error() string {
	return ErrPacketTooLarge.Error()
}

// Is reports whether target is [ErrPacketTooLarge].
func (e *PacketTooLargeError) Is(target error) bool {
	return target == ErrPacketTooLarge
}

// ReasonError reports a broker's refusal of a packet the client sent, with
// the MQTT 5.0 reason code (§2.4). Connect returns it for a refusing
// CONNACK, Publish for a PUBACK/PUBREC with a code >= 0x80, Subscribe and
// Unsubscribe for a failure code in the SUBACK/UNSUBACK, and
// [TCPConfig.OnResubscribeError] receives it for a rejected restore. On
// MQTT 3.1.1 the CONNACK return code and the SUBACK failure 0x80 appear as
// their MQTT 5.0 equivalents. Match it with [errors.As]; the code constants
// are in the protocol package:
//
//	var re *mqtt.ReasonError
//	if errors.As(err, &re) && re.Code == protocol.NotAuthorized { ... }
//
// See the ReasonError example for a complete program.
type ReasonError struct {
	// Packet names the control packet the broker rejected, e.g.
	// "PUBLISH", "SUBSCRIBE".
	Packet string
	// Code is the reason code the broker returned (>= 0x80).
	Code ReasonCode
	// Reason is the optional human-readable Reason String property
	// (0x1F) the broker attached, empty when absent.
	Reason string
}

// maxReasonInError caps how much of a broker's Reason String the text of
// a [ReasonError] carries; the field itself keeps all of it.
const maxReasonInError = 256

// Error implements the error interface. The Reason String comes from the
// broker, so it appears quoted (control characters escaped, so it cannot
// forge a log line or drive a terminal) and cut at maxReasonInError bytes;
// [ReasonError.Reason] keeps the text as received.
func (e *ReasonError) Error() string {
	if e.Reason != "" {
		reason := e.Reason
		if len(reason) > maxReasonInError {
			cut := maxReasonInError
			for cut > 0 && !utf8.RuneStart(reason[cut]) {
				cut--
			}
			reason = reason[:cut] + "…"
		}
		return fmt.Sprintf("mqtt: %s rejected: %s (0x%02X): %q", e.Packet, e.Code, byte(e.Code), reason)
	}
	return fmt.Sprintf("mqtt: %s rejected: %s (0x%02X)", e.Packet, e.Code, byte(e.Code))
}
