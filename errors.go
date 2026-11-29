// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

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

	// ErrConnectionLost is returned to every in-flight Publish/Subscribe
	// waiter when the underlying connection drops before its
	// acknowledgement arrives.
	ErrConnectionLost = errors.New("mqtt: connection lost")

	// ErrAckTimeout is returned by Publish, Subscribe and Unsubscribe when
	// the broker's acknowledgement does not arrive within
	// [TCPConfig.AckTimeout], and by a QoS 1/2 Publish when no send permit
	// (the broker's Receive Maximum, or [TCPConfig.MaxInflight] on MQTT
	// 3.1.1) frees up within AckTimeout. A QoS 1/2 PUBLISH that timed out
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
	// [TCPConfig.BrokerURL] does not parse or names an unsupported scheme.
	// When the URL carries userinfo, the error leaves the URL and the
	// parser's message out, so a password in it never reaches a log.
	ErrBadBrokerURL = errors.New("mqtt: bad broker url")

	// ErrInvalidConfig is wrapped by the errors Connect returns for a
	// [TCPConfig] it can never connect with (an invalid will topic or will
	// Response Topic, an empty ClientID for a resumable MQTT 3.1.1
	// session); [ConnectWithRetry] gives up on it at once.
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

// ReasonError reports a broker-supplied MQTT 5.0 failure reason code
// (§2.4) on a packet the client sent. It is returned by Publish for a
// PUBACK/PUBREC carrying a code >= 0x80, and by Subscribe for a SUBACK
// grant that is a failure code. Match it with [errors.As]:
//
//	var re *mqtt.ReasonError
//	if errors.As(err, &re) && re.Code == mqtt.NotAuthorized { ... }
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
