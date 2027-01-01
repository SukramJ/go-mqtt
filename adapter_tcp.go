// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-mqtt Authors.

package mqtt

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// Client-side defaults, overridable through [TCPConfig], and fixed bounds.
const (
	// defaultMaxPacketSize is the inbound frame cap (and advertised
	// Maximum Packet Size) used when [TCPConfig.MaximumPacketSize] is zero.
	defaultMaxPacketSize uint32 = 1 << 20 // 1 MiB
	// keepAliveFloor is the minimum keep-alive the client will request
	// (MQTT spec §3.1.2.10 permits any value; a very small one wastes
	// bandwidth on a bridge). A broker-imposed Server Keep Alive may still
	// drive the ping schedule below this floor.
	keepAliveFloor = 30 * time.Second

	// keepAliveCeiling is the largest keep-alive the CONNECT can carry.
	keepAliveCeiling = 65535 * time.Second
	// defaultDialTimeout bounds the TCP/TLS dial plus the CONNECT/CONNACK
	// round-trip.
	defaultDialTimeout = 10 * time.Second
	// defaultAckTimeout bounds how long Publish/Subscribe wait for the
	// broker acknowledgement before giving up.
	defaultAckTimeout = 20 * time.Second
	// defaultReceiveMaximum is the 16-bit ceiling the MQTT 5.0 spec assigns
	// when the CONNACK carries no Receive Maximum (§3.2.2.3.3). It is also
	// the ceiling on MQTT 3.1.1, which has no such property.
	defaultReceiveMaximum = 65535

	// minBrokerPacketSize is the smallest broker Maximum Packet Size the
	// client accepts: the size of an MQTT 5.0 acknowledgement with a reason
	// code and an empty property block (2 + 2 + 1 + 1 bytes).
	minBrokerPacketSize = 6
)

// TCPConfig wires a [TCPClient] against a real broker. The zero value is
// not usable on its own — at least BrokerURL and ClientID must be set —
// but every timing/limit field has a sane default applied by
// [NewTCPClient].
type TCPConfig struct {
	// BrokerURL is the broker endpoint: tcp://host[:1883] or
	// tls://host[:8883] (mqtt://, ssl://, mqtts:// are accepted aliases).
	// Connect refuses a URL without a host or with userinfo
	// (user:password@): credentials go in Username and Password.
	BrokerURL string
	// ClientID is the MQTT client identifier. An empty identifier on an
	// MQTT 5.0 link asks the broker to assign one (surfaced on
	// [ConnectResult.AssignedClientID]). A reconnect that resumes the session
	// reuses the assigned identifier until a broker refuses it as not valid
	// (0x85); the connect after that starts clean and asks for a new one.
	ClientID string
	// Username is the optional CONNECT user name.
	Username string
	// Password is the optional CONNECT password. On an MQTT 3.1.1 link a
	// password without a username is rejected by the codec.
	Password string

	// ProtocolVersion selects the wire dialect. The zero value selects
	// MQTT 5.0 ([ProtocolV50]).
	ProtocolVersion ProtocolVersion
	// CleanStart is the CONNECT Clean Start bit (MQTT 3.1.1 Clean Session).
	// When true the broker discards any prior session and the client resets
	// its own stored QoS>0 state. When false, the first connect of a
	// TCPClient still starts clean — it holds no session state to resume,
	// so a process restart does not resume the broker's session — and the
	// later reconnects of the same TCPClient ask to resume. A connect with
	// nothing to resume under also starts clean: an MQTT 5.0 Session Expiry
	// of 0, or an empty ClientID the broker assigned none for (always so
	// on MQTT 3.1.1).
	CleanStart bool
	// SessionExpirySeconds is the MQTT 5.0 Session Expiry Interval (0x11)
	// requested in CONNECT. Zero requests a session that ends when the
	// connection closes (treated as a clean start for local session state).
	SessionExpirySeconds uint32
	// ReceiveMaximum is the number of unacknowledged QoS>0 PUBLISHes the
	// client will accept concurrently, advertised to the broker (MQTT 5.0
	// 0x21). Zero advertises nothing (the 65535 default).
	ReceiveMaximum uint16
	// MaximumPacketSize is the largest inbound packet the client accepts and
	// the read-frame cap (zero selects 1 MiB). On MQTT 5.0 it is advertised in
	// CONNECT and a larger packet ends the connection (DISCONNECT 0x95). MQTT
	// 3.1.1 cannot advertise it: a larger PUBLISH is read past, acknowledged
	// and dropped, any other larger packet ends the connection.
	MaximumPacketSize uint32
	// TopicAliasMaximum is the highest inbound topic alias the client
	// accepts, advertised to the broker (MQTT 5.0 0x22). Zero disables
	// inbound topic aliasing. The client keeps one topic name of up to
	// 65535 bytes per alias for the life of a connection, so the value
	// bounds that table at TopicAliasMaximum × 64 KiB (4 GiB at 65535);
	// choose the smallest value the broker needs.
	TopicAliasMaximum uint16
	// UserProperties are MQTT 5.0 User Property pairs (0x26) attached to the
	// CONNECT.
	UserProperties []UserProperty

	// KeepAlive is the requested keep-alive interval; values below the 30s
	// floor are raised to it, values above 65535s lowered to it. A broker
	// Server Keep Alive overrides the ping schedule even below the floor.
	KeepAlive time.Duration
	// DialTimeout bounds the dial and the CONNECT/CONNACK round-trip
	// (default 10s; zero or negative selects the default). The replay of a
	// resumed session is bounded by Connect's ctx and, per frame, by
	// AckTimeout.
	DialTimeout time.Duration
	// AckTimeout bounds each Publish/Subscribe/Unsubscribe acknowledgement
	// wait, and the wait of a QoS 1/2 Publish for a send permit (default
	// 20s; zero or negative selects the default). When no permit at all has
	// been granted or has come back for a whole AckTimeout, the client read
	// a whole packet from the broker since and has nothing unread (it is not
	// inside a packet, a message handler or an acknowledgement write), a
	// permit wait that ends (on AckTimeout or on its ctx) closes the
	// connection so the reconnect starts with a fresh quota
	// (mqtt.tcp.send_quota_stalled).
	// A broker that sends nothing in that time, that keeps a packet
	// half-sent, that never lets the read buffer run empty, or that
	// acknowledges some messages and withholds others, is not judged this
	// way: the withheld messages keep their permits until the connection
	// ends, and Publish returns ErrAckTimeout.
	AckTimeout time.Duration
	// MaxInflight caps concurrent in-flight outbound QoS>0 sends. On MQTT
	// 5.0 the broker's Receive Maximum applies as well, and the smaller of
	// the two counts; MQTT 3.1.1 has none. Zero sets no cap of the client's
	// own: the Receive Maximum, or 65535 on MQTT 3.1.1.
	MaxInflight uint16

	// TLSConfig is used for tls:// endpoints (tls://, ssl://, mqtts://).
	// When nil a minimal config verifying the broker hostname is built
	// automatically. A supplied config is cloned before use and, when its
	// ServerName is empty, the hostname from BrokerURL is filled in — so a
	// CA-pinning config (RootCAs only) verifies the broker identity instead
	// of failing the handshake. On a non-TLS scheme (tcp://, mqtt://) a
	// configured TLSConfig is NOT used; Connect logs a warning because the
	// connection proceeds in plaintext despite transport security having
	// been configured.
	TLSConfig *tls.Config
	// Will is the optional Last Will and Testament published by the broker
	// if the connection drops without a clean DISCONNECT.
	Will *Will
	// Logger receives structured diagnostics. Defaults to [slog.Default].
	Logger *slog.Logger
	// OnResubscribeError, when set, is told about a subscription the client
	// could not restore after a reconnect (not when the connection or the
	// connect's ctx ends before the SUBACK): with a *[ReasonError]
	// when the broker rejected it in its SUBACK, with [ErrAckTimeout] when no
	// SUBACK came within AckTimeout (the client keeps waiting: a SUBACK that
	// arrives later still counts, and a late rejection is reported as well),
	// with an error wrapping
	// [protocol.ErrProtocolViolation] when the new session's broker
	// advertised the feature the subscription needs as unavailable
	// (wildcards, Subscription Identifiers, shared subscriptions; the
	// SUBSCRIBE is then not sent), or with the write or identifier error.
	// A SUBACK that grants a lower QoS than Subscribe was granted is not
	// reported here, only logged (mqtt.tcp.resubscribe_qos_lowered).
	// The registration stays. A subscription the broker rejected or did not
	// answer is tried again on the same connection, after 1 s at first and then
	// with pauses growing to 5 minutes, and each failure is reported; the
	// others wait for the next reconnect. Call Unsubscribe to drop it. Each report runs on a goroutine of its own,
	// so reports — of one reconnect and of successive ones — arrive
	// concurrently and in no defined order; a callback that keeps "the last
	// error per filter" must order them itself. It may call any method of
	// the client.
	OnResubscribeError func(filter string, err error)
}

// String renders the configuration for logs and %v with the secrets taken
// out: Password is "[redacted]" when set, so is the password in the
// userinfo of BrokerURL (the username stays), and the values of the CONNECT User Properties (which may carry
// tokens) are "[redacted]" with their keys kept. A BrokerURL that may hold a password outside its userinfo (an '@'
// anywhere else, see [redactBrokerURL]) is "[redacted]" whole. A consumer that logs its configuration — or wraps it in an error
// — does not leak the broker credentials that way.
//
// fmt calls no method on the value of an unexported struct field: a struct
// that holds a TCPConfig in one prints the password with every verb,
// unless it has a String and a GoString method of its own.
func (c TCPConfig) String() string { return fmt.Sprintf("%+v", c.redacted()) }

// GoString is String for %#v.
func (c TCPConfig) GoString() string {
	return "mqtt.TCPConfig" + strings.TrimPrefix(fmt.Sprintf("%#v", c.redacted()), "mqtt.tcpConfigFields")
}

// LogValue implements [slog.LogValuer] with the same redaction as String.
func (c TCPConfig) LogValue() slog.Value { return slog.StringValue(c.String()) }

// tcpConfigFields is TCPConfig without its methods, so formatting it does
// not recurse into String.
type tcpConfigFields TCPConfig

func (c TCPConfig) redacted() tcpConfigFields {
	r := tcpConfigFields(c)
	if r.Password != "" {
		r.Password = "[redacted]"
	}
	r.BrokerURL = redactBrokerURL(r.BrokerURL)
	if len(r.UserProperties) > 0 {
		props := make([]UserProperty, len(r.UserProperties))
		for i, p := range r.UserProperties {
			props[i] = UserProperty{Key: p.Key, Value: "[redacted]"}
		}
		r.UserProperties = props
	}
	return r
}

// redactBrokerURL masks the password in a broker URL. A URL that may carry
// userinfo is masked whole when it does not parse, or when an '@' is left
// outside the userinfo the parser found: "user:password@host" without a
// scheme, or a password with an unescaped '/', '?' or '#', parses with the
// password in another part of the URL.
func redactBrokerURL(raw string) string {
	if !mayHoldUserinfo(raw) {
		return raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "[redacted]"
	}
	rest := *u
	rest.User = nil
	if mayHoldUserinfo(rest.String()) {
		return "[redacted]"
	}
	return u.Redacted()
}

// mayHoldUserinfo reports whether a broker URL contains an '@', literal or
// percent-encoded.
func mayHoldUserinfo(raw string) bool {
	return strings.Contains(raw, "@") || strings.Contains(raw, "%40")
}

// subscription is one registered filter: the wire options it was
// subscribed with (replayed verbatim on reconnect so the delivery
// guarantee is preserved) and the handler inbound matches route to. token
// is a monotonic stamp assigned on every registration so a failed
// SUBSCRIBE's rollback can tell whether a concurrent Subscribe for the same
// filter has since superseded it (and must not be clobbered).
type subscription struct {
	filter  string
	handler MessageHandler
	options protocol.SubscribeOptions
	token   uint64
	// subID is the MQTT 5.0 Subscription Identifier this subscription was
	// registered with, or zero for none. It is what lets dispatch attribute
	// a delivered PUBLISH to the subscription it arrived for instead of
	// re-matching its topic against every filter -- see [dispatch].
	subID uint32
	// granted is the QoS the SUBACK to Subscribe granted, which may be below
	// options.QoS.
	granted byte
	// pending marks a registration whose SUBSCRIBE has not been
	// acknowledged yet (registered early for the retained replay, see
	// Subscribe). A reconnect does not replay it: the Subscribe in flight
	// decides, and on failure rolls it back. prev is the registration it
	// replaced, if any, itself pending when Subscribe calls for the filter
	// overlap; the chain ends at the acknowledged one, which is what the
	// broker holds and what a reconnect replays meanwhile (see
	// [subscription.acknowledged]). Guarded by subsMu.
	pending bool
	prev    *subscription
	// leaving is set by Unsubscribe before its UNSUBSCRIBE goes out: a
	// refused replay is not tried again from then on, or the retry could
	// bring the subscription back behind it. The next connect clears it.
	// Guarded by subsMu.
	leaving bool
}

// acknowledged returns the newest registration in s's chain that the broker
// has acknowledged, if there is one. The caller holds subsMu.
func (s *subscription) acknowledged() (subscription, bool) {
	for n := s; n != nil; n = n.prev {
		if !n.pending {
			return *n, true
		}
	}
	return subscription{}, false
}

// ackResult is delivered to a Publish/Subscribe waiter when its
// acknowledgement (PUBACK/PUBCOMP/SUBACK/UNSUBACK, or a QoS 2 PUBREC
// failure) arrives, or when the connection drops. A non-nil err means the
// exchange did not complete; otherwise code carries the broker reason code
// and reason its optional Reason String.
type ackResult struct {
	err    error
	reason string
	code   ReasonCode
}

// ackClass is the acknowledgement family a waiter expects. Packet
// identifiers are shared across PUBLISH/SUBSCRIBE/UNSUBSCRIBE, so without
// the class a broker could complete an in-flight QoS>0 Publish with a
// forged SUBACK carrying the same identifier — reporting success for a
// message it never acknowledged (and stranding the stored entry, the
// identifier and the send-quota permit). PUBACK, PUBREC-error and PUBCOMP
// collapse into one class: a QoS 2 waiter is legitimately resolved by
// either.
type ackClass uint8

const (
	ackClassPublish ackClass = iota + 1
	ackClassSuback
	ackClassUnsuback
)

// String returns a short label for structured log fields.
func (a ackClass) String() string {
	switch a {
	case ackClassPublish:
		return "publish-ack"
	case ackClassSuback:
		return "suback"
	case ackClassUnsuback:
		return "unsuback"
	default:
		return "unknown"
	}
}

// waiter is one registered acknowledgement waiter: the buffered result
// channel and the acknowledgement class that may legitimately resolve it.
//
// An abandoned waiter belongs to a SUBSCRIBE or UNSUBSCRIBE whose caller
// gave up (ctx or AckTimeout) before the acknowledgement: it stays
// registered with no one reading ch, only to hold its packet identifier
// (acquired under generation gen) until the acknowledgement arrives or the
// connection ends — the identifier is not reusable before that
// ([MQTT-2.2.1-3]; 3.1.1 [MQTT-2.3.1-3]). See [TCPClient.abandonWaiter].
type waiter struct {
	ch        chan ackResult
	want      ackClass
	abandoned bool
	gen       uint64
	// onSuccess, when set, runs on the read loop for a successful
	// acknowledgement, with its reason code, before the waiter is signalled
	// (see [TCPClient.requestAck]).
	onSuccess func(code ReasonCode)
}

// link is the mutable per-connection state. Every field is owned by one
// connection; a reconnect builds a fresh link and swaps it in atomically,
// so the read and keep-alive loops never observe a half-torn-down
// connection through shared nil-able fields.
//
// aliases (the inbound topic-alias table) is touched only by the read loop
// and therefore needs no lock. sendMu guards buf and w so concurrent
// writers (Publish, the keep-alive ping, read-loop acks) never interleave
// a half-encoded frame on the wire.
type link struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer

	sendMu sendLock
	buf    bytes.Buffer

	stop      chan struct{}
	closeOnce sync.Once
	// settleMu orders the read loop's settling of an outbound exchange
	// against this link's teardown: teardownLink closes stop under it, and
	// settleOutbound checks stop and updates the shared session state under
	// it, so no settle for this link lands after the reconnect its teardown
	// permits.
	settleMu sync.Mutex
	wg       sync.WaitGroup
	// exited is closed once every goroutine counted in wg has returned
	// (see [TCPClient.trackLoops]); nil on a link whose loops never started.
	exited chan struct{}

	// graceful is set by Disconnect before its best-effort DISCONNECT
	// write, so any teardown of this link — the failing write inside
	// writeFrame, but equally the read loop seeing the broker close the
	// socket in response to the DISCONNECT, or the keep-alive loop failing
	// its ping — tears it down without signalling a lost connection (which
	// would trigger a spurious lifecycle reconnect after an intentional
	// shutdown). The loops and writeFrame pass l.graceful.Load() to
	// teardownLink.
	graceful atomic.Bool

	// writeFailed is set when a write or flush on this link failed (see
	// writeFrame). A TLS link in that state is closed without a
	// close_notify: the peer is not reading, so the alert could only run
	// out its own write deadline (see [link.closeSocket]).
	writeFailed atomic.Bool

	// quotaGen and idGen are the send-quota and packet-identifier
	// generations this link's session was established under (captured
	// immediately after applySession). The read loop releases terminal-ack
	// permits and identifiers against them, so a dispatch stalled in the
	// store across a teardown + reconnect cannot free an identifier the NEW
	// session owns or credit its quota past the negotiated Receive Maximum.
	quotaGen uint64
	idGen    uint64

	aliases map[uint16]string

	outboundMax      uint32 // broker Maximum Packet Size; 0 = unlimited
	inboundMax       uint32 // our advertised cap, wired to ReadFrame
	pingInterval     time.Duration
	outstandingPings atomic.Int32

	// peerNoise counts the repeatable peer events warnPeerNoise rate-limits,
	// per log key. Read loop only.
	peerNoise map[string]uint64

	// replayQueue holds the resumed-session entries not yet re-sent because
	// the new Receive Maximum is lower than what is in flight. Filled by
	// replaySession before the loops start, then owned by the read loop
	// (replayNext).
	replayQueue []StoredMessage

	// permitless holds the identifiers whose PUBREL is in flight on this
	// link without a send permit: a PUBREL replayed for a PUBLISH of an
	// earlier connection (the quota counts PUBLISHes sent on this one,
	// §4.9), or one that superseded a PUBLISH still waiting in
	// replayQueue. Their PUBCOMP frees no permit. Filled by replaySession
	// before the loops start, then owned by the read loop.
	permitless map[uint16]struct{}

	// handlerSince is the UnixNano time the read loop entered a message
	// handler, zero while none runs (see dispatchOn).
	handlerSince atomic.Int64

	// idleRead is the read byte count plus one at which the read loop
	// began waiting for a frame with nothing buffered, zero while it reads
	// a frame that was already buffered or acts on one; a frame that starts
	// arriving while it waits moves the byte count away from it; frameAt is the monotonic time (see
	// [monoNow]) it last completed a frame. The send-quota stall rule reads
	// both (see [link.idleSince]).
	idleRead atomic.Uint64
	frameAt  atomic.Int64

	// read records the bytes read from conn (see progressReader).
	// Bytes arriving are liveness for the PINGRESP watchdog and the sign
	// that the read loop is reading for the send-quota stall rule.
	read *readMeter

	// inboundQoS2 holds the inbound QoS 2 identifiers that began on this
	// link and await their PUBREL: the per-connection count the Receive
	// Maximum bounds. Read loop only.
	inboundQoS2 map[uint16]struct{}
}

// TCPClient is a reconnecting MQTT 3.1.1 / 5.0 client over TCP or TLS. It
// implements both [Client] (Publish + Subscribe/Unsubscribe) and
// [Connector] (Connect + Disconnect) so a [Lifecycle] can drive its full
// lifecycle, plus [ConnectionNotifier] for event-driven reconnects.
//
// Lock ordering. connMu, link.settleMu and waitersMu are held while
// another lock is taken; the others are leaves, released before the next
// one is taken.
//
// connMu is outermost and held across blocking work by design: it
// serialises Connect and Disconnect end to end — the dial, the CONNACK
// read, the session replay writes, Disconnect's DISCONNECT write and the
// teardown — so two concurrent Connect calls can never establish two live
// links sharing one session state. Disconnect waits for the loops after
// releasing it. It is never taken by the read or keep-alive loops or the
// publish path.
//
// link.settleMu is held by the read loop while it settles an outbound
// exchange (store.mu, then waitersMu, ids.mu and quota.mu, one after the
// other) and by teardownLink only around closing the link's stop channel.
// A store call therefore delays a teardown — and a Disconnect, under
// connMu — for as long as it runs.
//
// link.sendMu is held across one frame's Write and Flush, bounded by the
// AckTimeout write deadline and an earlier ctx deadline; only subsMu is taken
// while it is held, by the retry of a refused resubscribe. teardownLink runs once per link (closeOnce):
// settleMu, waitersMu, ids.mu, quota.mu, and the socket is closed last.
// The publish path takes quota.mu, ids.mu, waitersMu, store.mu and sendMu
// in that order, each released before the next. subsMu is released before
// handlers run, and taken under waitersMu only by a successful SUBACK's
// confirmation (waiter.onSuccess); liveMu is taken under connMu or alone.
type TCPClient struct {
	cfg     TCPConfig
	logger  *slog.Logger
	version protocol.Version

	// v5OptionsWarned makes the warning for 5.0-only subscribe options on
	// an MQTT 3.1.1 link a once-per-client event (see Subscribe).
	v5OptionsWarned atomic.Bool

	// connMu serialises Connect and Disconnect (see the lock-order note
	// above).
	connMu sync.Mutex

	inboundMax uint32
	// pingInterval, when non-zero, overrides the keep-alive-derived ping
	// schedule. It exists only so package tests can drive the watchdog
	// faster than the 30s keep-alive floor allows.
	pingInterval time.Duration

	link atomic.Pointer[link]

	// handlerPanics counts recovered handler panics (see callHandler).
	handlerPanics atomic.Uint64

	ids   idAllocator
	store SessionStore
	quota *quota

	subsMu sync.RWMutex
	subs   []subscription
	subSeq uint64 // monotonic registration stamp, guarded by subsMu

	waitersMu sync.Mutex
	waiters   map[uint16]waiter

	lostCh chan struct{}

	// liveLinks holds every link whose loops may still run — the current
	// one and any torn down while a handler still ran — so Disconnect can
	// wait for all of them, not only the current link (see
	// [TCPClient.trackLoops]). Guarded by liveMu, a leaf lock.
	liveMu    sync.Mutex
	liveLinks map[*link]struct{}

	result      atomic.Pointer[ConnectResult]
	connectedAt atomic.Pointer[time.Time]

	// established reports that a connection of this client has completed,
	// so the client holds session state of its own to resume; assignedID
	// is the broker's Assigned Client Identifier of the last connection,
	// reused by a later resumable connect of a client configured with an
	// empty ClientID until a broker refuses it with 0x85. Both are guarded by connMu.
	established bool
	assignedID  string
}

// newLink builds the per-connection state over one socket. Connect and the
// package tests that drive the loops on a hand-made link both build it
// here, so no link reaches the read loop without its stop channel, alias
// table or inbound QoS 2 set; Connect adds the negotiated
// limits and the session generations.
func (c *TCPClient) newLink(conn net.Conn, r *bufio.Reader, w *bufio.Writer) *link {
	return &link{
		conn:        conn,
		r:           r,
		w:           w,
		stop:        make(chan struct{}),
		aliases:     make(map[uint16]string),
		inboundQoS2: make(map[uint16]struct{}),
		permitless:  make(map[uint16]struct{}),
		peerNoise:   make(map[string]uint64),
		inboundMax:  c.inboundMax,
		read:        new(readMeter),
	}
}

// cleanStart is the Clean Start bit of the next CONNECT. The first connect
// of a TCPClient always starts clean: the client holds no session state
// yet, and a broker that resumed one (5.0 [MQTT-3.2.2-4]: a client
// without session state MUST close on Session Present = 1; 3.1.1
// §3.2.2.2 leaves it to the client) could pair a new exchange with an
// identifier its old session still has in flight. An MQTT 5.0 Session
// Expiry of zero ends the session with the connection, so there is never
// one to resume. The caller holds connMu.
//
// A client with no identity to resume under — an empty ClientID and no
// Assigned Client Identifier, which is always the case on MQTT 3.1.1 —
// starts clean as well ([MQTT-3.1.3-7] requires it on 3.1.1).
func (c *TCPClient) cleanStart() bool {
	return c.cfg.CleanStart || !c.established ||
		(c.version == protocol.V50 && c.cfg.SessionExpirySeconds == 0) ||
		(c.cfg.ClientID == "" && c.assignedID == "")
}

// clientID is the ClientID of the next CONNECT: the configured one, or for
// a resumable connect of a client configured with none, the identifier the
// broker assigned last time, so the session can be found again. The caller
// holds connMu.
func (c *TCPClient) clientID() string {
	if c.cfg.ClientID == "" && !c.cleanStart() {
		return c.assignedID
	}
	return c.cfg.ClientID
}

// Compile-time confirmation that TCPClient satisfies every contract a
// bridge composes it for.
var (
	_ Client             = (*TCPClient)(nil)
	_ Connector          = (*TCPClient)(nil)
	_ ConnectionNotifier = (*TCPClient)(nil)
)

// NewTCPClient constructs a client from cfg, applying defaults for any
// unset timing/limit field. It does not dial; call [TCPClient.Connect].
func NewTCPClient(cfg TCPConfig) *TCPClient {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.ProtocolVersion == 0 {
		cfg.ProtocolVersion = ProtocolV50
	}
	if cfg.KeepAlive < keepAliveFloor {
		cfg.KeepAlive = keepAliveFloor
	}
	if cfg.KeepAlive > keepAliveCeiling {
		// The CONNECT field holds at most 65535 s; the ping schedule is
		// derived from the same value, so it is clamped here once.
		cfg.KeepAlive = keepAliveCeiling
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = defaultDialTimeout
	}
	if cfg.AckTimeout <= 0 {
		cfg.AckTimeout = defaultAckTimeout
	}
	inboundMax := cfg.MaximumPacketSize
	if inboundMax == 0 {
		inboundMax = defaultMaxPacketSize
	}
	return &TCPClient{
		cfg:        cfg,
		logger:     cfg.Logger,
		version:    cfg.ProtocolVersion,
		inboundMax: inboundMax,
		store:      newMemStore(),
		quota:      newQuota(0),
		waiters:    make(map[uint16]waiter),
		lostCh:     make(chan struct{}, 1),
	}
}

// String renders the client by its configuration, redacted as
// [TCPConfig.String] does, so a %v of the client or of a struct holding it
// does not print the password the client keeps.
func (c *TCPClient) String() string { return "mqtt.TCPClient{" + c.cfg.String() + "}" }

// GoString is String for %#v.
func (c *TCPClient) GoString() string { return "&mqtt.TCPClient{" + c.cfg.GoString() + "}" }

// LogValue implements [slog.LogValuer] with the same redaction as String.
func (c *TCPClient) LogValue() slog.Value { return slog.StringValue(c.String()) }

// ConnectionLost returns a channel that receives a value whenever the
// client detects its connection dropped. It is buffered (size 1) so a drop
// is never missed by a lifecycle loop that reacts to it.
func (c *TCPClient) ConnectionLost() <-chan struct{} { return c.lostCh }

// IsConnected reports whether the client currently holds a link.
func (c *TCPClient) IsConnected() bool { return c.link.Load() != nil }

// LastConnectedAt returns the wall-clock instant of the most recent
// successful CONNECT, or the zero time when none has happened.
func (c *TCPClient) LastConnectedAt() time.Time {
	if p := c.connectedAt.Load(); p != nil {
		return *p
	}
	return time.Time{}
}

// ConnectResult returns the negotiated session state from the most recent
// successful connect. The bool is false before the first connect.
//
// "Successful" means the session was actually established: a connect that
// fails — including one that dies during the pre-publish session replay —
// leaves the previous result in place rather than reporting limits that
// never took effect. For the same reason a [TCPClient.Disconnect] does not
// clear it: the value keeps describing the last session that was live,
// which is what a caller inspecting it after a drop wants.
func (c *TCPClient) ConnectResult() (ConnectResult, bool) {
	if p := c.result.Load(); p != nil {
		return *p, true
	}
	return ConnectResult{}, false
}

// Connect implements [Connector]. It dials, sends CONNECT, waits for
// CONNACK, applies the negotiated limits, replays any resumable session
// state and prior subscriptions, and starts the read and keep-alive loops.
// A live link makes it a no-op that returns a wrapped [ErrAlreadyConnected]
// so [Lifecycle] treats it as idempotent. Connect and Disconnect are
// serialised against each other (connMu), so concurrent calls cannot
// establish two live links sharing one session state.
func (c *TCPClient) Connect(ctx context.Context) error {
	c.connMu.Lock()
	defer c.connMu.Unlock()

	if c.link.Load() != nil {
		return fmt.Errorf("mqtt/tcp: %w", ErrAlreadyConnected)
	}

	u, err := url.Parse(c.cfg.BrokerURL)
	if err != nil {
		return brokerURLError(c.cfg.BrokerURL, err)
	}
	// Credentials go in Username and Password; userinfo in the URL would be
	// dropped without a word, and the CONNECT sent without them. An empty
	// host would dial the local system. Neither error carries the URL.
	if !supportedScheme(u.Scheme) {
		if mayHoldUserinfo(c.cfg.BrokerURL) {
			// "user:password@host" parses with the user name as its
			// scheme: name no part of it.
			return fmt.Errorf("mqtt/tcp: %w: unsupported scheme (userinfo redacted)", ErrBadBrokerURL)
		}
		return fmt.Errorf("mqtt/tcp: %w: unsupported scheme %q", ErrBadBrokerURL, u.Scheme)
	}
	if u.User != nil {
		return fmt.Errorf("mqtt/tcp: %w: userinfo is not used, set Username and Password", ErrBadBrokerURL)
	}
	if u.Hostname() == "" {
		return fmt.Errorf("mqtt/tcp: %w: no host", ErrBadBrokerURL)
	}
	if c.cfg.Will != nil {
		// Fail fast on an invalid will topic instead of letting the broker
		// reject (or drop the connection over) a malformed CONNECT on every
		// reconnect attempt — a silent reconnect loop with no useful error.
		if err := protocol.ValidateTopicName(c.cfg.Will.Topic); err != nil {
			return fmt.Errorf("mqtt/tcp: %w: will topic: %w", ErrInvalidConfig, err)
		}
		if c.version == protocol.V50 && c.cfg.Will.ResponseTopic != "" {
			if err := protocol.ValidateTopicName(c.cfg.Will.ResponseTopic); err != nil {
				return fmt.Errorf("mqtt/tcp: %w: will response topic: %w", ErrInvalidConfig, err)
			}
		}
	}

	// One DialTimeout budget covers the dial, the TLS handshake AND the
	// CONNECT/CONNACK round-trip, matching the field's documented contract.
	deadline := time.Now().Add(c.cfg.DialTimeout)
	dialCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	conn, err := c.dial(dialCtx, u)
	if err != nil {
		return fmt.Errorf("mqtt/tcp: dial: %w", err)
	}

	// The absolute deadline bounds every pre-session read AND write: a
	// broker that accepts TCP but never reads cannot park the CONNECT flush
	// (or a mid-encode bufio auto-flush) forever. The AfterFunc additionally
	// propagates a caller ctx cancellation: it poisons the deadline so a
	// blocked write/read unwinds promptly instead of running out the full
	// DialTimeout on a context the caller has abandoned.
	_ = conn.SetDeadline(deadline)
	stop := context.AfterFunc(dialCtx, func() { _ = conn.SetDeadline(time.Unix(1, 0)) })
	defer stop()

	bw := bufio.NewWriter(conn)
	if err := c.buildConnectPacket().Encode(bw); err != nil {
		_ = conn.Close()
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = conn.Close()
		return fmt.Errorf("mqtt/tcp: send connect: %w", connectAbortCause(dialCtx, err))
	}

	meter := new(readMeter)
	br := bufio.NewReader(progressReader{r: conn, m: meter})
	frame, err := protocol.ReadFrame(br, c.inboundMax)
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("mqtt/tcp: read connack: %w", connectAbortCause(dialCtx, err))
	}
	if frame.PacketType() != protocol.Connack {
		_ = conn.Close()
		return fmt.Errorf("mqtt/tcp: %w: expected CONNACK, got %s", protocol.ErrProtocolViolation, frame.PacketType())
	}
	if c.version == protocol.V50 && len(frame.Body) == 2 && frame.Body[0] == 0 && frame.Body[1] == 0x01 {
		// A broker that speaks only MQTT 3.1.1 answers a level-5 CONNECT
		// with the 3.1.1 CONNACK return code 0x01, which refuses the level
		// (3.1.1 [MQTT-3.1.2-2]). A 5.0 CONNACK is never 2 bytes long (its
		// property length follows the reason code), so this frame is
		// unambiguous: report it as the 5.0 code with the same meaning
		// rather than as a malformed packet.
		_ = conn.Close()
		return &ReasonError{Packet: "CONNECT", Code: protocol.UnsupportedProtocolVersion}
	}
	ack, err := protocol.DecodeConnack(c.version, frame.Body)
	if err != nil {
		_ = conn.Close()
		return err
	}
	if ack.ReasonCode.IsError() {
		_ = conn.Close()
		if ack.ReasonCode == protocol.ClientIdentifierNotValid {
			// An identifier a broker assigned earlier and refuses now would be
			// refused on every retry: ask for a new one. The session kept under
			// it is out of reach, so the next connect starts clean.
			c.assignedID = ""
		}
		return &ReasonError{Packet: "CONNECT", Code: ack.ReasonCode, Reason: reasonStringOf(ack.Properties)}
	}
	if err := validateConnackLimits(c.version, ack); err != nil {
		// The broker advertised an MQTT 5.0 §3.2.2.3 Protocol Error (Receive
		// Maximum or Maximum Packet Size of 0). Refuse the session rather
		// than proceeding with a corrupt send quota or packet-size limit.
		return c.refuseConnack(conn, bw, err)
	}
	if c.cleanStart() && ack.SessionPresent {
		// 5.0 [MQTT-3.2.2-2] / 3.1.1 [MQTT-3.2.2-1]: a broker accepting
		// Clean Start / Clean Session = 1 MUST answer with Session Present
		// = 0. A broker that reports 1 is handing back session state
		// this client asked it to discard — and has itself discarded locally
		// (applySession resets the store, the identifiers and the quota on a
		// clean start), so any QoS>0 exchange the broker still believes is in
		// flight would be answered by acknowledgements for identifiers this
		// side no longer knows. On 5.0 the client MUST then close the
		// connection ([MQTT-3.2.2-4]); 3.1.1 lets the client choose
		// (§3.2.2.2), and this client closes on both.
		err := fmt.Errorf("mqtt/tcp: %w: broker reported Session Present=1 for a Clean Start connect",
			protocol.ErrProtocolViolation)
		return c.refuseConnack(conn, bw, err)
	}
	if !stop() {
		// The caller's ctx was cancelled (or the deadline expired) while the
		// CONNACK was in flight: the deadline may already be poisoned and the
		// caller has moved on. Never establish a session on a dead context.
		_ = conn.Close()
		return fmt.Errorf("mqtt/tcp: connect aborted: %w", context.Cause(dialCtx))
	}
	_ = conn.SetDeadline(time.Time{})

	result := c.buildConnectResult(ack)

	l := c.newLink(conn, br, bw)
	l.outboundMax = result.MaximumPacketSize
	l.pingInterval = c.effectivePingInterval(result)
	l.read = meter

	c.applySession(result)
	// Capture the session generations this link owns, AFTER applySession has
	// re-seeded them: quota.seed bumps the quota generation on every
	// connect, ids.Reset only on a discarded session, so reading both here
	// pins the right pair for a resumed and a clean session alike. The read
	// loop releases against these (see [link.quotaGen]).
	l.quotaGen = c.quota.generation()
	l.idGen = c.ids.generation()

	// Replay stored QoS>0 state and prior subscriptions BEFORE publishing
	// the link pointer: the spec requires unacknowledged PUBLISH/PUBREL
	// packets to be re-sent on a resumed session ([MQTT-4.4.0-1], both
	// versions, in their original order, [MQTT-4.6.0-1]); this client sends
	// them before any new traffic, and a concurrent Publish passes the link
	// check the instant the pointer is stored. Until then it keeps failing
	// fast with ErrNotConnected, per the documented contract.
	//
	// The replay writes are bounded by the caller's ctx (and each by
	// AckTimeout), not by DialTimeout: a large resumed backlog on a slow
	// link may take longer than the dial budget, and cutting it there would
	// fail every connect attempt the same way.
	c.replaySession(ctx, l)
	c.replaySubscriptions(ctx, l, result)
	if ctx.Err() != nil {
		// The ctx ended during the replay: some of it may not have been
		// written. Never establish a session whose replay was cut; the
		// stored state stays for the next connect.
		c.teardownLink(l, true)
		return fmt.Errorf("mqtt/tcp: connect aborted during session replay: %w", context.Cause(ctx))
	}
	if isStopping(l) {
		// A replay write failed and tore the link down before it was ever
		// published. Surface the failure instead of storing a dead link the
		// loops would never clear. c.result is deliberately still the PREVIOUS
		// session's: publishing this connect's negotiated limits here would
		// leave ConnectResult() — and the Maximum QoS / Retain Available gates
		// Publish reads from it — describing a session that never existed.
		return fmt.Errorf("mqtt/tcp: %w: connection lost during session replay", ErrConnectionLost)
	}

	// Publish the negotiated session only once it is certain to become the
	// live one. Nothing between buildConnectResult and here reads c.result:
	// applySession and effectivePingInterval take the value as a parameter,
	// and the Publish gates that do read it are unreachable until the link
	// pointer below is stored (they fail fast with ErrNotConnected).
	c.result.Store(&result)
	c.established = true
	if result.AssignedClientID != "" {
		c.assignedID = result.AssignedClientID
	}
	c.link.Store(l)
	now := time.Now()
	c.connectedAt.Store(&now)

	if n := len(c.liveLoopExits()); n > 0 {
		// An earlier link's read loop is still inside a message handler:
		// it keeps running beside this connection's deliveries (see
		// [MessageHandler]). Disconnect waits for it.
		c.logger.Warn("mqtt.tcp.previous_loops_running", slog.Int("links", n))
	}
	l.wg.Add(2)
	go c.readLoop(l)      //nolint:contextcheck // the read loop outlives Connect's ctx by design; its writes are bounded by AckTimeout
	go c.keepAliveLoop(l) //nolint:contextcheck // as the read loop: lives with the link, not with Connect's ctx
	c.trackLoops(l)

	c.logger.Info("mqtt.tcp.connected",
		slog.String("broker", redactBrokerURL(c.cfg.BrokerURL)),
		slog.String("version", c.version.String()),
		slog.Bool("session_present", result.SessionPresent))
	return nil
}

// trackLoops registers l as a link whose loops run until every goroutine
// counted in l.wg has returned, and closes l.exited then. Called by Connect
// under connMu after the last l.wg.Add, so the Wait below races no Add.
func (c *TCPClient) trackLoops(l *link) {
	l.exited = make(chan struct{})
	c.liveMu.Lock()
	if c.liveLinks == nil {
		c.liveLinks = make(map[*link]struct{})
	}
	c.liveLinks[l] = struct{}{}
	c.liveMu.Unlock()
	go func() {
		l.wg.Wait()
		c.liveMu.Lock()
		delete(c.liveLinks, l)
		c.liveMu.Unlock()
		close(l.exited)
	}()
}

// liveLoopExits returns the exited channels of every link whose loops may
// still run.
func (c *TCPClient) liveLoopExits() []chan struct{} {
	c.liveMu.Lock()
	defer c.liveMu.Unlock()
	out := make([]chan struct{}, 0, len(c.liveLinks))
	for l := range c.liveLinks {
		out = append(out, l.exited)
	}
	return out
}

// refuseConnack aborts a connect whose CONNACK this client will not
// proceed on (a §3.2.2.3 limit of 0, a Protocol Error, §4.13.1; or Session
// Present = 1 against a Clean Start, 5.0 [MQTT-3.2.2-4]). On MQTT 5.0 it sends a best-effort
// DISCONNECT(0x82 Protocol Error) so the broker learns why before the
// socket closes; MQTT 3.1.1 has no reason code and defines DISCONNECT as a
// CLEAN disconnect that disarms the will ([MQTT-3.14.4-3]), so there the
// socket is simply closed — mirroring [TCPClient.protocolError]. err is
// returned unchanged.
func (c *TCPClient) refuseConnack(conn net.Conn, bw *bufio.Writer, err error) error {
	if c.version == protocol.V50 {
		dp := &protocol.DisconnectPacket{Version: c.version, ReasonCode: protocol.ProtocolErrorReason}
		_ = dp.Encode(bw)
		_ = bw.Flush()
	}
	_ = conn.Close()
	return err
}

// connectAbortCause maps a socket error during the CONNECT/CONNACK
// round-trip back to the context cause when the caller's ctx (or the
// DialTimeout deadline) aborted it — the AfterFunc in Connect surfaces a
// cancellation as a poisoned deadline, which would otherwise read as an
// opaque i/o timeout.
func connectAbortCause(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return err
}

// applySession decides whether the resumed session state survives this
// connect. A clean start, a zero MQTT 5.0 Session Expiry, or a broker that
// did not resume the session (Session Present = 0) all discard the stored
// QoS>0 state, free the packet identifiers and resize the send quota from
// scratch. Otherwise the store and identifiers are kept for replay.
//
// The quota is seeded with the negotiated ceiling minus the number of
// PUBLISHes still in flight: on a resumed session those are exactly the
// StoredPublish entries replaySession is about to put back on the wire
// (see [TCPClient.inflightPermits]), and they must keep counting against Receive Maximum until
// their acks arrive (§4.9). On a reset session the store was just cleared,
// so the in-flight count is zero and the quota starts at the full ceiling.
//
// When more is in flight than the new ceiling allows (a broker that
// resumes the session with a lower Receive Maximum), only the first
// ceiling entries go on the wire at once; the rest are queued in the quota
// and re-sent one by one as permits come back ([MQTT-3.3.4-7]; the send
// quota is not preserved across connections, §4.9).
func (c *TCPClient) applySession(result ConnectResult) {
	reset := c.cleanStart() || !result.SessionPresent
	if reset {
		if n := c.inflightPermits(); n > 0 {
			// The broker has no session to resume, or none was asked for:
			// these messages are not sent again.
			c.logger.Warn("mqtt.tcp.unacknowledged_discarded", slog.Int("messages", n),
				slog.Bool("clean_start", c.cleanStart()), slog.Bool("session_present", result.SessionPresent))
		}
		_ = c.store.Reset()
		c.ids.Reset()
	} else {
		// Before the quota is seeded, so a dropped entry is not counted as
		// in flight and no permit has to be handed back for it.
		c.dropUncarriable(result)
	}
	ceiling, inflight := c.quotaSize(result), c.inflightPermits()
	onWire := min(inflight, ceiling)
	c.quota.seed(ceiling, onWire, inflight-onWire)
}

// quotaSize is the number of concurrent in-flight outbound QoS>0 sends: the
// configured MaxInflight, and on MQTT 5.0 no more than the broker permits with
// its Receive Maximum.
func (c *TCPClient) quotaSize(result ConnectResult) int {
	size := defaultReceiveMaximum
	if c.version == protocol.V50 {
		size = int(result.ReceiveMaximum)
	}
	if c.cfg.MaxInflight != 0 {
		size = min(size, int(c.cfg.MaxInflight))
	}
	return size
}

// inflightPermits counts the stored PUBLISHes still awaiting a terminal
// acknowledgement: each one replayed holds a send-quota permit on the new
// connection. A stored PUBREL does not: its PUBLISH was sent on an earlier
// connection, and the quota counts the PUBLISHes sent on this one (§4.9),
// so it is re-sent at once and never waits for a permit ([MQTT-3.3.4-8]).
// StoredInboundID (receiver-side state) does not count either. Used to
// seed the quota on (re)connect so the resumed-session replay set stays
// accounted for against Receive Maximum.
func (c *TCPClient) inflightPermits() int {
	msgs, err := c.store.All()
	if err != nil {
		return 0
	}
	n := 0
	for _, m := range msgs {
		if m.Kind == StoredPublish {
			n++
		}
	}
	return n
}

// replaySession retransmits the resumable QoS>0 state in ascending Seq
// order before any new traffic: an unacknowledged PUBLISH is resent with
// the DUP flag set, a PUBREL leg is resent as-is. Completions arriving for
// these have no waiter and are logged at debug by the read loop.
//
// What the new session cannot carry was dropped before (see
// [TCPClient.dropUncarriable]). Every stored PUBREL is written: it holds no
// permit on this connection (l.permitless), and [MQTT-3.3.4-8] forbids
// delaying anything but a PUBLISH for the quota. PUBLISHes
// beyond the new Receive Maximum (the quota's queued count, see
// [TCPClient.applySession]) are not written here: they wait in
// l.replayQueue, in Seq order, for the read loop to send each as a permit
// comes back ([TCPClient.replayNext]).
//
// It stops at the first write that ends the link or the ctx (Connect then
// fails); the rest stays stored for the next connect.
func (c *TCPClient) replaySession(ctx context.Context, l *link) {
	msgs, err := c.store.All()
	if err != nil {
		c.logger.Warn("mqtt.tcp.replay_load", slog.String("err", err.Error()))
		return
	}
	var send []StoredMessage
	publishes, ceiling := 0, c.quota.ceilingSize()
	for _, m := range msgs {
		switch m.Kind {
		case StoredPubrel:
			l.permitless[m.ID] = struct{}{}
			send = append(send, m)
		case StoredPublish:
			publishes++
			if publishes <= ceiling {
				send = append(send, m)
			} else {
				l.replayQueue = append(l.replayQueue, m)
			}
		case StoredInboundID:
		}
	}
	now := publishes - len(l.replayQueue)
	c.quota.requeue(l.quotaGen, now, len(l.replayQueue))
	for _, m := range send {
		if ctx.Err() != nil || isStopping(l) {
			return
		}
		c.replayOne(ctx, l, m)
	}
}

// replayOne re-sends one stored outbound entry: an unacknowledged PUBLISH
// with the DUP flag set, a PUBREL leg as it is.
func (c *TCPClient) replayOne(ctx context.Context, l *link, m StoredMessage) {
	switch m.Kind {
	case StoredPublish:
		if m.Publish == nil {
			return
		}
		p := *m.Publish
		p.Dup = true
		if err := c.writeFrameCtx(ctx, l, p.Encode); err != nil {
			c.logger.Warn("mqtt.tcp.replay_publish",
				slog.Uint64("packet_id", uint64(m.ID)), slog.String("err", err.Error()))
		}
	case StoredPubrel:
		ack := &protocol.AckPacket{Version: c.version, Type: protocol.Pubrel, PacketID: m.ID}
		if err := c.writeFrameCtx(ctx, l, ack.Encode); err != nil {
			c.logger.Warn("mqtt.tcp.replay_pubrel",
				slog.Uint64("packet_id", uint64(m.ID)), slog.String("err", err.Error()))
		}
	case StoredInboundID:
		// Receiver-side exactly-once state: nothing to retransmit.
	}
}

// replayNext writes the next resumed-session entry that waits for a send
// permit, after [quota.releaseAt] handed one to it. It runs on the read
// loop, outside l.settleMu (a failed write tears the link down, which takes
// that lock), and before any new Publish can take a permit. An entry no
// longer stored (completed in the meantime) hands the permit on in turn.
func (c *TCPClient) replayNext(l *link) {
	for len(l.replayQueue) > 0 {
		m := l.replayQueue[0]
		l.replayQueue = l.replayQueue[1:]
		if c.storeContains(m.ID, m.Kind) {
			c.replayOne(context.Background(), l, m)
			return
		}
		if !c.quota.releaseAt(l.quotaGen) {
			return
		}
	}
}

// dropUncarriable discards, before a resumed session is replayed, every
// stored PUBLISH the new session cannot carry — larger than the broker's
// Maximum Packet Size ([MQTT-3.2.2-15]), above its Maximum QoS
// ([MQTT-3.2.2-11]), or retained when Retain Available is 0
// ([MQTT-3.2.2-14]) — with its packet identifier. Sending it would cost
// the connection (and the next one, and so on); kept unsent it would hold
// an identifier and a send permit for good. Each drop is logged as
// mqtt.tcp.replay_dropped; the Publish that stored it has long returned.
func (c *TCPClient) dropUncarriable(res ConnectResult) {
	msgs, err := c.store.All()
	if err != nil {
		return
	}
	for _, m := range msgs {
		if m.Kind != StoredPublish || m.Publish == nil {
			continue
		}
		reason := ""
		switch {
		case QoS(m.Publish.QoS) > res.MaximumQoS:
			reason = "qos above the broker's maximum"
		case m.Publish.Retain && !res.RetainAvailable:
			reason = "retain not available"
		case res.MaximumPacketSize != 0:
			p := *m.Publish
			p.Dup = true
			var buf bytes.Buffer
			if p.Encode(&buf) == nil && int64(buf.Len()) > int64(res.MaximumPacketSize) {
				reason = "packet too large"
			}
		}
		if reason == "" {
			continue
		}
		c.logger.Warn("mqtt.tcp.replay_dropped",
			slog.Uint64("packet_id", uint64(m.ID)), slog.String("reason", reason))
		_ = c.store.Delete(m.ID, StoredPublish)
		c.ids.ReleaseAt(m.ID, c.ids.generation())
	}
}

// replaySubscriptions re-sends every registered subscription on a fresh
// connection. Without this a CleanStart=true reconnect silently loses every
// SUBSCRIBE from the previous socket and inbound command topics stop being
// delivered even though the broker happily accepts publishes to them.
//
// It is fire-and-log: the SUBACK is awaited in a detached goroutine that
// only surfaces a rejection, a missing answer or a lower QoS, so a slow or hostile broker cannot stall the
// connect path, and the identifier is returned once the ack (or the
// connection drop) resolves.
//
// A ctx that ends stops it: Connect then fails, and the registrations are
// replayed by the next connect.
func (c *TCPClient) replaySubscriptions(ctx context.Context, l *link, res ConnectResult) {
	c.subsMu.Lock()
	subs := make([]subscription, 0, len(c.subs))
	for i := range c.subs {
		c.subs[i].leaving = false
		// A pending registration's own Subscribe is still in flight on the
		// old link and decides; until then the broker holds what it replaced,
		// if anything.
		if s, ok := c.subs[i].acknowledged(); ok {
			subs = append(subs, s)
		}
	}
	c.subsMu.Unlock()

	for _, s := range subs {
		if ctx.Err() != nil {
			return
		}
		if err := subscribeUnsupported(res, s.filter, s.subID); err != nil {
			c.logger.Warn("mqtt.tcp.resubscribe_unsupported", slog.String("filter", s.filter), slog.String("err", err.Error()))
			c.reportResubscribeError(s.filter, err)
			continue
		}
		id, gen, err := c.ids.Acquire()
		if err != nil {
			c.logger.Warn("mqtt.tcp.resubscribe", slog.String("filter", s.filter), slog.String("err", err.Error()))
			c.reportResubscribeError(s.filter, err)
			continue
		}
		pkt := c.resubscribePacket(id, s)
		ch := c.registerWaiter(id, ackClassSuback)
		if err := c.writeFrameCtx(ctx, l, pkt.Encode); err != nil {
			c.removeWaiter(id, ch)
			c.ids.ReleaseAt(id, gen)
			if ctx.Err() != nil {
				return
			}
			c.logger.Warn("mqtt.tcp.resubscribe", slog.String("filter", s.filter), slog.String("err", err.Error()))
			c.reportResubscribeError(s.filter, err)
			continue
		}
		l.wg.Add(1)
		go func() { //nolint:contextcheck // the retry outlives the connect's ctx; the link's stop channel ends it
			defer l.wg.Done()
			c.restoreOnLink(l, id, gen, s, ch)
		}()
	}
}

// resubscribePacket builds the SUBSCRIBE that restores s.
func (c *TCPClient) resubscribePacket(id uint16, s subscription) *protocol.SubscribePacket {
	pkt := &protocol.SubscribePacket{
		Version:       c.version,
		PacketID:      id,
		Subscriptions: []protocol.Subscription{{Filter: s.filter, Options: s.options}},
	}
	// The identifier is replayed with the filter. A broker holds it as
	// part of the subscription and forgets it with the session, so a
	// replay that omitted it would leave the client re-matching topics
	// again after a reconnect -- attribution silently working before
	// the drop and silently not after it, which is worse than never
	// having it.
	if s.subID != 0 {
		pkt.Properties = &protocol.Properties{SubscriptionIdentifiers: []uint32{s.subID}}
	}
	return pkt
}

// The pauses between two attempts to restore a subscription the broker
// refuses or does not answer, and how many attempts may be unanswered at
// once: each holds an identifier and a goroutine until the link ends.
const (
	resubscribeRetryInitial  = time.Second
	resubscribeRetryMax      = 5 * time.Minute
	resubscribeMaxUnanswered = 8
)

// errResubscribeNotDue ends the write of a retry whose registration is being
// replaced or dropped.
var errResubscribeNotDue = errors.New("mqtt/tcp: resubscribe not due")

// resubscribeEvent is what became of one attempt to restore a subscription.
type resubscribeEvent uint8

const (
	// resubscribeSilent: no SUBACK within AckTimeout; another event follows.
	resubscribeSilent resubscribeEvent = iota
	// resubscribeRefused: the broker rejected it.
	resubscribeRefused
	// resubscribeOver: granted, or the link ended.
	resubscribeOver
)

// restoreOnLink follows the replayed SUBSCRIBE id for s and asks again, with
// growing pauses, until the broker grants it, the registration is gone or the
// link ends. Without it the client stays connected and publishes, while the
// messages of that filter, such as commands, do not arrive before the next
// reconnect.
func (c *TCPClient) restoreOnLink(l *link, id uint16, gen uint64, s subscription, ch chan ackResult) {
	// At most two events per open attempt, so a sender never blocks, also
	// after this function returned.
	events := make(chan resubscribeEvent, 2*resubscribeMaxUnanswered)
	await := func(id uint16, gen uint64, ch chan ackResult) {
		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			events <- c.awaitResubscribe(l, id, gen, s, ch, func() { events <- resubscribeSilent })
		}()
	}
	await(id, gen, ch)
	open, pause := 1, resubscribeRetryInitial
	timer := time.NewTimer(pause)
	timer.Stop()
	defer timer.Stop()
	armed := false
	arm := func() {
		if !armed {
			armed = true
			timer.Reset(pause)
			pause = min(2*pause, resubscribeRetryMax)
		}
	}
	for {
		select {
		case <-l.stop:
			return
		case e := <-events:
			switch e {
			case resubscribeOver:
				return
			case resubscribeRefused:
				open--
			case resubscribeSilent:
			}
			arm()
		case <-timer.C:
			armed = false
			if held, _ := c.resubscribeDue(s); !held {
				return
			}
			if open >= resubscribeMaxUnanswered {
				continue // the next answer arms the timer again
			}
			id, gen, ch, err := c.resubscribe(l, s)
			switch {
			case err == nil:
				open++
				await(id, gen, ch)
			case errors.Is(err, errResubscribeNotDue), errors.Is(err, ErrPacketIDExhausted):
				arm()
			default:
				return // the failed write has ended the link
			}
		}
	}
}

// resubscribe sends one more SUBSCRIBE for s.
func (c *TCPClient) resubscribe(l *link, s subscription) (id uint16, gen uint64, ch chan ackResult, err error) {
	id, gen, err = c.ids.Acquire()
	if err != nil {
		return 0, 0, nil, err
	}
	pkt := c.resubscribePacket(id, s)
	ch = c.registerWaiter(id, ackClassSuback)
	// Asked again under sendMu: an UNSUBSCRIBE or a newer SUBSCRIBE for the
	// filter is then either noticed here or written after this frame.
	err = c.writeFrameCtx(context.Background(), l, func(w io.Writer) error {
		if _, due := c.resubscribeDue(s); !due {
			return errResubscribeNotDue
		}
		return pkt.Encode(w)
	})
	if err != nil {
		c.removeWaiter(id, ch)
		c.ids.ReleaseAt(id, gen)
		return 0, 0, nil, err
	}
	return id, gen, ch, nil
}

// resubscribeDue reports whether the registration s was taken from still
// exists (held) and whether it is the one the broker should hold now (due):
// not while a newer Subscribe for the filter or an Unsubscribe is in flight.
func (c *TCPClient) resubscribeDue(s subscription) (held, due bool) {
	c.subsMu.RLock()
	defer c.subsMu.RUnlock()
	for i := range c.subs {
		if c.subs[i].filter != s.filter {
			continue
		}
		for n := &c.subs[i]; n != nil; n = n.prev {
			if n.token == s.token {
				return true, n == &c.subs[i] && !n.leaving
			}
		}
		return false, false
	}
	return false, false
}

// awaitResubscribe consumes the SUBACK for a replayed subscription and
// reports a rejection, then frees the identifier (generation-checked: a
// session reset in between already freed it, possibly to a new owner). A
// connection drop resolves it via the failed waiter or the link's stop
// channel.
//
// A SUBACK that does not come within AckTimeout is reported once, to silent
// as well, and the wait goes on: the identifier is not free before the SUBACK (5.0 §2.2.1,
// after [MQTT-2.2.1-4]; 3.1.1 [MQTT-2.3.1-3]), and the broker may still answer. A
// granted QoS below the one Subscribe was granted is logged.
func (c *TCPClient) awaitResubscribe(l *link, id uint16, gen uint64, s subscription, ch chan ackResult, silent func()) resubscribeEvent {
	timer := time.NewTimer(c.cfg.AckTimeout)
	defer timer.Stop()
	var res ackResult
	for answered := false; !answered; {
		select {
		case res = <-ch:
			answered = true
		case <-timer.C:
			c.logger.Warn("mqtt.tcp.resubscribe_unanswered",
				slog.String("filter", s.filter), slog.Duration("ack_timeout", c.cfg.AckTimeout))
			c.reportResubscribeError(s.filter, ErrAckTimeout)
			silent()
		case <-l.stop:
			c.removeWaiter(id, ch)
			c.ids.ReleaseAt(id, gen)
			return resubscribeOver
		}
	}
	c.ids.ReleaseAt(id, gen)
	if res.err != nil {
		return resubscribeOver
	}
	if res.code.IsError() {
		c.logger.Warn("mqtt.tcp.resubscribe_rejected",
			slog.String("filter", s.filter), slog.String("reason", res.code.String()))
		c.reportResubscribeError(s.filter, &ReasonError{Packet: "SUBSCRIBE", Code: res.code, Reason: res.reason})
		return resubscribeRefused
	}
	if byte(res.code) < s.granted {
		c.logger.Warn("mqtt.tcp.resubscribe_qos_lowered", slog.String("filter", s.filter),
			slog.Int("granted", int(knownReasonCode(res.code))), slog.Int("before", int(s.granted)))
	}
	return resubscribeOver
}

// reportResubscribeError hands a failed subscription restore to
// [TCPConfig.OnResubscribeError] on a goroutine of its own: the replay runs
// under connMu and awaitResubscribe is counted in the link's wait group, so
// a callback that calls Connect or Disconnect inline would deadlock.
func (c *TCPClient) reportResubscribeError(filter string, err error) {
	if cb := c.cfg.OnResubscribeError; cb != nil {
		go cb(filter, err)
	}
}

// Disconnect implements [Connector]. It sends a best-effort DISCONNECT,
// tears the link down gracefully (no connection-lost signal), and waits —
// bounded by ctx — for the read and keep-alive loops to exit. It is
// serialised against Connect (connMu), so it can no longer report success
// while a concurrent Connect is mid-handshake and about to establish a
// fresh link. The wait for the loops runs after connMu is released: the
// link is already torn down, and a Connect may proceed meanwhile.
//
// The DISCONNECT write is bounded by ctx as well (and by AckTimeout): a
// broker that stopped reading cannot hold Disconnect past ctx. A ctx that
// has already ended when Disconnect is called still gets the DISCONNECT
// out where the socket takes it within AckTimeout, so a shutdown passing
// its cancelled ctx does not trigger the broker's will message.
//
// Disconnect waits for the loops of every earlier link too, not only the
// current one: a link torn down by a drop (or by a concurrent Disconnect)
// while its read loop was still inside a handler keeps that loop running,
// and a Disconnect that finds no current link still waits for it. Only
// when no loop of any link runs does it return nil at once.
//
// When ctx ends before the loops have exited, Disconnect returns an error
// wrapping ctx.Err(); the link is torn down either way. A [MessageHandler]
// runs on the read loop, so a Disconnect called from inside a handler can
// only return through ctx: give it a bounded one, or call it from another
// goroutine.
func (c *TCPClient) Disconnect(ctx context.Context) error {
	c.connMu.Lock()
	l := c.link.Load()
	if l == nil {
		exits := c.liveLoopExits()
		c.connMu.Unlock()
		if len(exits) == 0 {
			return nil
		}
		return c.awaitLoops(ctx, exits)
	}
	l.graceful.Store(true)
	dp := &protocol.DisconnectPacket{Version: c.version, ReasonCode: protocol.NormalDisconnection}
	wctx := ctx
	if ctx.Err() != nil {
		wctx = context.WithoutCancel(ctx)
	}
	_ = c.writeFrameCtx(wctx, l, dp.Encode)
	c.teardownLink(l, true)
	exits := c.liveLoopExits()
	c.connMu.Unlock()
	return c.awaitLoops(ctx, exits)
}

// awaitLoops waits, bounded by ctx, until every channel in exits is
// closed (see [TCPClient.liveLoopExits]).
func (c *TCPClient) awaitLoops(ctx context.Context, exits []chan struct{}) error {
	for _, ch := range exits {
		select {
		case <-ch:
		case <-ctx.Done():
			c.logger.Info("mqtt.tcp.disconnected", slog.Bool("loops_exited", false))
			return fmt.Errorf("mqtt/tcp: disconnect: loops still running: %w", ctx.Err())
		}
	}
	c.logger.Info("mqtt.tcp.disconnected")
	return nil
}

// writeFrame is [TCPClient.writeFrameCtx] with no ctx: the client's own
// writes (acknowledgements, PINGREQ, protocol-error DISCONNECT), bounded by
// AckTimeout alone.
func (c *TCPClient) writeFrame(l *link, encode func(io.Writer) error) error {
	return c.writeFrameCtx(context.Background(), l, encode)
}

// writeFrameCtx encodes one packet fully into the link's scratch buffer
// under sendMu, enforces the negotiated outbound size limit, then writes
// and flushes it in a single pass so a partial write never leaves a
// truncated fixed header on the wire. A nil link (already disconnected)
// yields [ErrNotConnected].
//
// Every write is bounded by an AckTimeout write deadline: a broker (or a
// half-open NAT path) that stops reading fills the kernel send buffer and
// would otherwise park the writer — holding sendMu — for the TCP
// retransmission timeout (~15 min), freezing every Publish AND the
// keep-alive watchdog (whose PINGREQ blocks on the same lock). A failed
// write or flush tears the link down here rather than in the callers: the
// deadline may have expired mid-write, leaving a truncated frame on the
// wire and a poisoned bufio.Writer, so the link is unusable for any
// subsequent frame. Pre-wire failures (encode errors, ErrPacketTooLarge)
// leave the link intact.
//
// ctx bounds the call too. The wait for sendMu ends with ctx.Err() and
// nothing written (the link stays up); once writing, a ctx deadline earlier
// than AckTimeout is the write deadline, and a ctx cancelled mid-write
// poisons it. A write cut that way is a failed write like any other: it
// tears the link down, and the error wraps both ctx.Err() and the socket
// error.
func (c *TCPClient) writeFrameCtx(ctx context.Context, l *link, encode func(io.Writer) error) error {
	if l == nil {
		return ErrNotConnected
	}
	if err := l.sendMu.lockCtx(ctx); err != nil {
		return err
	}
	l.buf.Reset()
	if err := encode(&l.buf); err != nil {
		l.sendMu.Unlock()
		return err
	}
	// [MQTT-3.2.2-15]: never send a packet above the broker's Maximum
	// Packet Size.
	if l.outboundMax != 0 && uint32(l.buf.Len()) > l.outboundMax { //nolint:gosec // buf length is non-negative
		l.sendMu.Unlock()
		return &PacketTooLargeError{Size: l.buf.Len(), Limit: l.outboundMax}
	}
	var poisoned chan struct{}
	stopPoison := func() bool { return true }
	deadline := time.Now().Add(c.cfg.AckTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = l.conn.SetWriteDeadline(deadline)
	if ctx.Done() != nil {
		conn := l.conn
		poisoned = make(chan struct{})
		stopPoison = context.AfterFunc(ctx, func() {
			_ = conn.SetWriteDeadline(time.Unix(1, 0))
			close(poisoned)
		})
	}
	_, err := l.w.Write(l.buf.Bytes())
	if err == nil {
		err = l.w.Flush()
	}
	if !stopPoison() {
		// The cancel poisoned (or is poisoning) the deadline: let it
		// finish before the next writer sets its own.
		<-poisoned
	}
	if err == nil {
		_ = l.conn.SetWriteDeadline(time.Time{})
	}
	// sendMu is a leaf lock: release it before teardownLink acquires
	// waitersMu and quota.mu.
	l.sendMu.Unlock()
	if err != nil {
		l.writeFailed.Store(true)
		c.teardownLink(l, l.graceful.Load())
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("mqtt/tcp: write cut short: %w: %w", ctxErr, err)
		}
		// The link is gone either way (a socket closed by a concurrent
		// teardown, a write deadline the broker let expire): report it as
		// the connection loss it is, with the socket error kept.
		return fmt.Errorf("mqtt/tcp: %w: %w", ErrConnectionLost, err)
	}
	return nil
}

// sendLock is link.sendMu: a mutex whose Lock can also give up when a ctx
// ends (a one-slot channel). The zero value is unlocked and ready to use.
type sendLock struct {
	once sync.Once
	ch   chan struct{}
}

func (s *sendLock) slot() chan struct{} {
	s.once.Do(func() { s.ch = make(chan struct{}, 1) })
	return s.ch
}

// Lock takes the lock, waiting as long as it takes.
func (s *sendLock) Lock() { s.slot() <- struct{}{} }

// lockCtx takes the lock unless ctx ends first; it never returns holding
// the lock with an error, and never takes it for a ctx already done.
func (s *sendLock) lockCtx(ctx context.Context) error {
	select {
	case s.slot() <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		s.Unlock()
		return err
	}
	return nil
}

// Unlock releases the lock.
func (s *sendLock) Unlock() { <-s.slot() }

// teardownLink closes a connection exactly once. It stops the loops, closes
// the socket, clears the link pointer if it is still current, fails every
// in-flight waiter with [ErrConnectionLost] and marks the quota failed so
// parked sends unblock immediately. The stored session state, inbound
// dedup set and in-flight identifiers are deliberately KEPT so a resumed
// session can complete them. When graceful is false (a detected drop, not a
// caller Disconnect) it signals the connection-lost channel so a lifecycle
// loop reconnects.
//
// When l is not (or no longer) the current link — it failed during the
// pre-publish session replay, or a newer connection has since been
// established — only the socket is closed: failing the shared waiters and
// quota, or signalling a lost connection, would sabotage the healthy
// current link. Connect reaches that state when the replay fails, where the
// link exists but was never published.
//
// The socket is closed last, after the waiters, the quota, the link pointer
// and the lost signal: closing a TLS connection can block (see
// [link.closeSocket]), and none of the shared state may wait for it. The
// stop channel, closed first, already makes the loops drop anything the
// socket still yields.
func (c *TCPClient) teardownLink(l *link, graceful bool) {
	l.closeOnce.Do(func() {
		l.settleMu.Lock()
		close(l.stop)
		l.settleMu.Unlock()
		defer l.closeSocket(graceful)
		if c.link.Load() != l {
			return
		}
		// Poison the shared session state BEFORE clearing the link pointer.
		// The pointer is the only gate Connect checks: cleared first, a
		// Connect landing between the clear and the fail calls below would
		// establish a healthy new session whose quota this stale teardown
		// then marks failed — permanently rejecting every QoS>0 publish on
		// a link that reports IsConnected, with no reconnect to repair it
		// (Connect keeps returning ErrAlreadyConnected). While the pointer
		// still reads l, Connect refuses with ErrAlreadyConnected, so the
		// order below closes that window. The pointer cannot change under
		// us: Connect only stores over nil, and every other teardown of l
		// is serialised by closeOnce.
		c.failAllWaiters()
		c.quota.fail()
		c.link.Store(nil)
		if !graceful {
			select {
			case c.lostCh <- struct{}{}:
			default:
			}
		}
	})
}

// closeSocket closes the link's connection. A TLS connection's Close sends
// a close_notify alert under a write deadline of its own (5 s in
// crypto/tls); against a peer that stopped reading that is 5 s of nothing.
// Unless the teardown is graceful and every write so far succeeded, the
// TLS layer is skipped and the underlying connection closed directly.
func (l *link) closeSocket(graceful bool) {
	if tc, ok := l.conn.(*tls.Conn); ok && (!graceful || l.writeFailed.Load()) {
		if raw := tc.NetConn(); raw != nil {
			_ = raw.Close()
			return
		}
	}
	_ = l.conn.Close()
}

// registerWaiter installs a buffered result channel for the packet
// identifier so the read loop can hand the acknowledgement back to the
// blocked Publish/Subscribe caller. want records which acknowledgement
// class may resolve the waiter (see [ackClass]).
func (c *TCPClient) registerWaiter(id uint16, want ackClass) chan ackResult {
	return c.registerWaiterOn(id, want, nil)
}

// registerWaiterOn is [TCPClient.registerWaiter] with an onSuccess hook
// (see [waiter]).
func (c *TCPClient) registerWaiterOn(id uint16, want ackClass, onSuccess func(code ReasonCode)) chan ackResult {
	ch := make(chan ackResult, 1)
	c.waitersMu.Lock()
	c.waiters[id] = waiter{ch: ch, want: want, onSuccess: onSuccess}
	c.waitersMu.Unlock()
	return ch
}

// removeWaiter drops the waiter for id, but only while ch is still the
// registered channel. Safe to call for an already-removed id. The channel
// check keeps a stale goroutine — one whose waiter was already failed and
// cleared by a teardown, after which a reconnected session may have handed
// the same identifier to a new request — from deleting the new owner's
// waiter and stranding that request until its AckTimeout.
func (c *TCPClient) removeWaiter(id uint16, ch chan ackResult) {
	c.waitersMu.Lock()
	if w, ok := c.waiters[id]; ok && w.ch == ch {
		delete(c.waiters, id)
	}
	c.waitersMu.Unlock()
}

// signalWaiter delivers res to the waiter for id (removing it) and reports
// whether one was registered. The send is non-blocking: the channel is
// buffered and each waiter is signalled at most once.
//
// got is the acknowledgement class carrying the signal. A registered waiter
// expecting a different class is a protocol violation (e.g. a SUBACK
// carrying the packet identifier of an in-flight QoS>0 PUBLISH); the waiter
// is left registered — it resolves through the real acknowledgement, its
// AckTimeout/ctx, or the connection dropping — and the mismatch is
// warn-logged at the warnPeerNoise rate of l, the link it was read on. It still reports true so callers do not double-log an
// unknown identifier.
func (c *TCPClient) signalWaiter(l *link, id uint16, got ackClass, res ackResult) bool {
	c.waitersMu.Lock()
	w, ok := c.waiters[id]
	if ok && w.want == got {
		delete(c.waiters, id)
		if !w.abandoned && w.onSuccess != nil && res.err == nil && !res.code.IsError() {
			// Before the waiter leaves the table, under waitersMu: a
			// teardown fails the waiters under the same lock, so a reconnect
			// sees either the waiter failed or its hook run, never the gap
			// between. Lock order waitersMu → subsMu.
			w.onSuccess(res.code)
		}
	}
	c.waitersMu.Unlock()
	if !ok {
		return false
	}
	if w.want == got && w.abandoned {
		// The late acknowledgement of a request whose caller gave up: the
		// identifier it held is free from now on.
		c.ids.ReleaseAt(id, w.gen)
		c.logger.Debug("mqtt.tcp.late_ack",
			slog.Uint64("packet_id", uint64(id)), slog.String("kind", got.String()))
		return true
	}
	if w.want != got {
		c.warnPeerNoise(l, "mqtt.tcp.ack_class_mismatch",
			slog.Uint64("packet_id", uint64(id)),
			slog.String("got", got.String()), slog.String("want", w.want.String()))
		return true
	}
	select {
	case w.ch <- res:
	default:
	}
	return true
}

// failAllWaiters resolves every outstanding waiter with [ErrConnectionLost]
// and clears the table. Called from teardownLink so no Publish/Subscribe
// parks forever on a dead socket.
//
// The identifiers of abandoned waiters are freed here (generation-checked):
// an acknowledgement cannot arrive for them any more.
func (c *TCPClient) failAllWaiters() {
	var abandoned []waiter
	var abandonedIDs []uint16
	c.waitersMu.Lock()
	for id, w := range c.waiters {
		if w.abandoned {
			abandoned = append(abandoned, w)
			abandonedIDs = append(abandonedIDs, id)
		}
		select {
		case w.ch <- ackResult{err: ErrConnectionLost}:
		default:
		}
		delete(c.waiters, id)
	}
	c.waitersMu.Unlock()
	for i, w := range abandoned {
		c.ids.ReleaseAt(abandonedIDs[i], w.gen)
	}
}

// abandonWaiter is the give-up path of a SUBSCRIBE/UNSUBSCRIBE caller (ctx
// or AckTimeout) whose identifier id was acquired under generation gen.
// While its waiter is still registered, the waiter is marked abandoned and
// keeps the identifier until the acknowledgement or the connection's end
// frees it (see [waiter]). When it is gone — the acknowledgement or a
// teardown resolved it meanwhile — the identifier is freed here.
func (c *TCPClient) abandonWaiter(id uint16, ch chan ackResult, gen uint64) {
	c.waitersMu.Lock()
	if w, ok := c.waiters[id]; ok && w.ch == ch {
		w.abandoned = true
		w.gen = gen
		c.waiters[id] = w
		c.waitersMu.Unlock()
		return
	}
	c.waitersMu.Unlock()
	c.ids.ReleaseAt(id, gen)
}

// addSubscription registers or replaces (in place, preserving order) the
// handler and wire options for filter, and returns the fresh monotonic
// token stamped on the registration so the caller can later detect whether
// its registration is still current.
func (c *TCPClient) addSubscription(
	filter string, options protocol.SubscribeOptions, handler MessageHandler, subID uint32,
) uint64 {
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	c.subSeq++
	token := c.subSeq
	for i := range c.subs {
		if c.subs[i].filter != filter {
			continue
		}
		replaced := c.subs[i]
		c.subs[i] = subscription{
			filter: filter, handler: handler, options: options, token: token, subID: subID,
			pending: true, prev: &replaced,
		}
		return token
	}
	c.subs = append(c.subs, subscription{
		filter: filter, handler: handler, options: options, token: token, subID: subID,
		pending: true,
	})
	return token
}

// confirmSubscription marks the registration made under token as
// acknowledged by the broker, also when a later Subscribe for the filter has
// replaced it meanwhile: should that one fail, this is the registration the
// broker holds. What it replaced itself is forgotten. granted is the QoS the
// broker granted.
func (c *TCPClient) confirmSubscription(filter string, token uint64, granted byte) {
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	for i := range c.subs {
		if c.subs[i].filter != filter {
			continue
		}
		for n := &c.subs[i]; n != nil; n = n.prev {
			if n.token == token {
				n.pending = false
				n.granted = granted
				n.prev = nil
				return
			}
		}
		return
	}
}

// snapshotSubscription returns the current registration for filter, if
// any, whose token tells Unsubscribe later whether it is still the current
// one.
func (c *TCPClient) snapshotSubscription(filter string) (subscription, bool) {
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	for i := range c.subs {
		if c.subs[i].filter == filter {
			return c.subs[i], true
		}
	}
	return subscription{}, false
}

// restoreSubscription undoes a provisional addSubscription (identified by
// token) after a failed SUBSCRIBE: while the registration is still the
// current one, what it replaced takes its place again (or the entry is
// removed). A concurrent Subscribe for the same filter that registered after
// ours stays current — rolling it back would delete a subscription the
// broker may have accepted and be delivering to, silently dropping its
// inbound messages — and only loses ours from the registrations it falls
// back to.
func (c *TCPClient) restoreSubscription(filter string, token uint64) {
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	for i := range c.subs {
		if c.subs[i].filter != filter {
			continue
		}
		if c.subs[i].token == token {
			if prev := c.subs[i].prev; prev != nil {
				c.subs[i] = *prev
			} else {
				c.subs = append(c.subs[:i], c.subs[i+1:]...)
			}
			return
		}
		for n := &c.subs[i]; n.prev != nil; n = n.prev {
			if n.prev.token == token {
				n.prev = n.prev.prev
				return
			}
		}
		return
	}
}

// markLeaving stops the retry of a refused resubscribe for the registration
// made under token (see subscription.leaving).
func (c *TCPClient) markLeaving(filter string, token uint64) {
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	for i := range c.subs {
		if c.subs[i].filter == filter && c.subs[i].token == token {
			c.subs[i].leaving = true
			return
		}
	}
}

// removeSubscriptionIfCurrent drops the registration for filter only while
// its token still matches the snapshot the caller took before its
// UNSUBSCRIBE hit the wire. This mirrors restoreSubscription's guard: a
// concurrent Subscribe for the same filter that registered after the
// snapshot bumped the token, and its live registration — which the broker
// is delivering to — must not be clobbered by the older Unsubscribe
// resolving late. A residual window remains for a Subscribe whose token was
// bumped before the snapshot but whose SUBSCRIBE frame serialised after the
// UNSUBSCRIBE on the wire; closing it fully would require stamping tokens
// under link.sendMu at write time, which is not worth the coupling.
func (c *TCPClient) removeSubscriptionIfCurrent(filter string, token uint64) {
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	for i := range c.subs {
		if c.subs[i].filter == filter {
			if c.subs[i].token != token {
				return
			}
			c.subs = append(c.subs[:i], c.subs[i+1:]...)
			return
		}
	}
}

// buildConnectPacket assembles the CONNECT for the configured version,
// including the MQTT 5.0 property block advertising the client's limits and
// the Last Will and Testament.
func (c *TCPClient) buildConnectPacket() *protocol.ConnectPacket {
	pkt := &protocol.ConnectPacket{
		Version:    c.version,
		ClientID:   c.clientID(),
		KeepAlive:  c.keepAliveSeconds(),
		Username:   c.cfg.Username,
		Password:   c.cfg.Password,
		CleanStart: c.cleanStart(),
	}
	if c.cfg.Will != nil {
		pkt.Will = buildWill(c.version, c.cfg.Will)
	}
	if c.version == protocol.V50 {
		props := &protocol.Properties{}
		if c.cfg.SessionExpirySeconds != 0 {
			v := c.cfg.SessionExpirySeconds
			props.SessionExpiryInterval = &v
		}
		if c.cfg.ReceiveMaximum != 0 {
			v := c.cfg.ReceiveMaximum
			props.ReceiveMaximum = &v
		}
		maxPkt := c.inboundMax
		props.MaximumPacketSize = &maxPkt
		if c.cfg.TopicAliasMaximum != 0 {
			v := c.cfg.TopicAliasMaximum
			props.TopicAliasMaximum = &v
		}
		props.UserProperties = c.cfg.UserProperties
		pkt.Properties = props
	}
	return pkt
}

// keepAliveSeconds is the CONNECT keep-alive value in whole seconds.
func (c *TCPClient) keepAliveSeconds() uint16 {
	s := c.cfg.KeepAlive / time.Second
	if s > 0xFFFF {
		return 0xFFFF
	}
	return uint16(s) //nolint:gosec // clamped to uint16 range above
}

// buildWill translates the public [Will] into the wire form, attaching the
// MQTT 5.0 will property block only on a v5 link.
func buildWill(v protocol.Version, w *Will) *protocol.Will {
	pw := &protocol.Will{
		Topic:   w.Topic,
		Payload: w.Payload,
		QoS:     byte(w.QoS),
		Retain:  w.Retain,
	}
	if v != protocol.V50 {
		return pw
	}
	props := &protocol.Properties{
		ContentType:     w.ContentType,
		ResponseTopic:   w.ResponseTopic,
		CorrelationData: w.CorrelationData,
		UserProperties:  w.UserProperties,
	}
	if w.PayloadFormatUTF8 {
		one := byte(1)
		props.PayloadFormat = &one
	}
	if w.MessageExpirySeconds != 0 {
		v := w.MessageExpirySeconds
		props.MessageExpiryInterval = &v
	}
	if w.DelayIntervalSeconds != 0 {
		v := w.DelayIntervalSeconds
		props.WillDelayInterval = &v
	}
	pw.Properties = props
	return pw
}

// validateConnackLimits rejects the MQTT 5.0 CONNACK limits the spec
// declares a Protocol Error — a Receive Maximum of 0 (§3.2.2.3.3), which
// would starve the send quota and hang every QoS>0 Publish, and a Maximum
// Packet Size of 0 (§3.2.2.3.6); the client SHOULD close on a Protocol
// Error (§4.13.1) and does. Both surface an
// error wrapping [protocol.ErrProtocolViolation]. On an MQTT 3.1.1 link (no
// property block) it is always a no-op.
//
// Since the property decoder validates these value ranges itself
// (ErrMalformedPacket from DecodeConnack), the two checks for 0 below are
// unreachable through Connect and remain purely as defence in depth for a
// future decode path that bypasses the property table.
func validateConnackLimits(v protocol.Version, ack *protocol.ConnackPacket) error {
	if v != protocol.V50 || ack.Properties == nil {
		return nil
	}
	p := ack.Properties
	if p.ReceiveMaximum != nil && *p.ReceiveMaximum == 0 {
		return fmt.Errorf("mqtt/tcp: %w: broker CONNACK Receive Maximum is 0", protocol.ErrProtocolViolation)
	}
	if p.MaximumPacketSize != nil && *p.MaximumPacketSize == 0 {
		return fmt.Errorf("mqtt/tcp: %w: broker CONNACK Maximum Packet Size is 0", protocol.ErrProtocolViolation)
	}
	if p.MaximumPacketSize != nil && *p.MaximumPacketSize < minBrokerPacketSize {
		// Not a Protocol Error, but a session this client does not run: an
		// acknowledgement with a reason code may not fit in it.
		return fmt.Errorf("mqtt/tcp: %w: broker CONNACK Maximum Packet Size %d is below %d",
			protocol.ErrProtocolViolation, *p.MaximumPacketSize, minBrokerPacketSize)
	}
	return nil
}

// buildConnectResult decodes the negotiated session state from the CONNACK,
// filling in the spec defaults for every limit the broker left unset.
func (c *TCPClient) buildConnectResult(ack *protocol.ConnackPacket) ConnectResult {
	res := ConnectResult{
		SessionPresent:  ack.SessionPresent,
		ReasonCode:      ack.ReasonCode,
		ReceiveMaximum:  defaultReceiveMaximum,
		MaximumQoS:      QoS2,
		RetainAvailable: true,

		WildcardSubAvailable:    true,
		SubscriptionIDAvailable: true,
		SharedSubAvailable:      true,
	}
	if c.version == protocol.V50 {
		res.SessionExpirySeconds = c.cfg.SessionExpirySeconds
	}
	p := ack.Properties
	if p == nil {
		return res
	}
	if p.SessionExpiryInterval != nil {
		res.SessionExpirySeconds = *p.SessionExpiryInterval
	}
	res.AssignedClientID = p.AssignedClientID
	if p.ServerKeepAlive != nil {
		// ServerKeepAliveSet distinguishes an absent property from a present
		// zero, which §3.1.2.10 defines as "keep-alive off" — see
		// [ConnectResult.ServerKeepAliveSet].
		res.ServerKeepAlive = time.Duration(*p.ServerKeepAlive) * time.Second
		res.ServerKeepAliveSet = true
	}
	if p.ReceiveMaximum != nil {
		res.ReceiveMaximum = *p.ReceiveMaximum
	}
	if p.MaximumQoS != nil {
		res.MaximumQoS = QoS(*p.MaximumQoS)
	}
	if p.RetainAvailable != nil {
		res.RetainAvailable = *p.RetainAvailable != 0
	}
	if p.MaximumPacketSize != nil {
		res.MaximumPacketSize = *p.MaximumPacketSize
	}
	if p.TopicAliasMaximum != nil {
		res.TopicAliasMaximum = *p.TopicAliasMaximum
	}
	if p.WildcardSubAvailable != nil {
		res.WildcardSubAvailable = *p.WildcardSubAvailable != 0
	}
	if p.SubIDAvailable != nil {
		res.SubscriptionIDAvailable = *p.SubIDAvailable != 0
	}
	if p.SharedSubAvailable != nil {
		res.SharedSubAvailable = *p.SharedSubAvailable != 0
	}
	res.UserProperties = p.UserProperties
	return res
}

// effectivePingInterval is the interval between PINGREQs, or zero when the
// keep-alive mechanism is off.
//
// A broker Server Keep Alive wins even below the client floor (MQTT 5.0
// §3.2.2.3.14, [MQTT-3.2.2-21]: the client MUST use the Server Keep
// Alive). A Server Keep Alive of exactly 0 is not "absent": per
// §3.1.2.10 a zero keep-alive turns the mechanism off entirely, so the
// client must stop pinging — hence the [ConnectResult.ServerKeepAliveSet]
// check, and hence that case outranks even the package-test override
// (which exists only to drive the watchdog faster than the 30s keep-alive
// floor, never to ping a broker that asked for silence). Otherwise the
// interval is half the effective keep-alive.
//
// A zero result leaves keepAliveLoop parked on the link's stop channel for
// the connection's lifetime: no PINGREQ is sent, so the PINGRESP watchdog
// is inert too. The loop is still started so the link's wait-group
// accounting (and therefore Disconnect's shutdown wait) stays uniform.
func (c *TCPClient) effectivePingInterval(result ConnectResult) time.Duration {
	if result.ServerKeepAliveSet && result.ServerKeepAlive == 0 {
		return 0
	}
	if c.pingInterval > 0 {
		return c.pingInterval
	}
	ka := c.cfg.KeepAlive
	if result.ServerKeepAlive > 0 {
		ka = result.ServerKeepAlive
	}
	return ka / 2
}

// reasonStringOf extracts the optional Reason String property, empty when
// absent.
func reasonStringOf(p *protocol.Properties) string {
	if p == nil {
		return ""
	}
	return p.ReasonString
}

// supportedScheme reports whether dial knows the BrokerURL scheme.
func supportedScheme(s string) bool {
	switch s {
	case "tls", "ssl", "mqtts", "tcp", "mqtt", "":
		return true
	}
	return false
}

// dial opens the TCP (optionally TLS) connection for u, defaulting the port
// to 1883 (plain) or 8883 (TLS) when the URL omits it.
func (c *TCPClient) dial(ctx context.Context, u *url.URL) (net.Conn, error) {
	host := u.Host
	tlsScheme := false
	switch u.Scheme {
	case "tls", "ssl", "mqtts":
		tlsScheme = true
	case "tcp", "mqtt", "":
	default:
		return nil, fmt.Errorf("mqtt/tcp: %w: unsupported scheme %q", ErrBadBrokerURL, u.Scheme)
	}
	if u.Port() == "" {
		port := "1883"
		if tlsScheme {
			port = "8883"
		}
		host = net.JoinHostPort(u.Hostname(), port)
	}

	if !tlsScheme && c.cfg.TLSConfig != nil {
		// The scheme selects the transport, so the configured TLSConfig is
		// unused and the connection — including the CONNECT credentials —
		// crosses the wire in plaintext. Make the trust downgrade visible
		// instead of silently ignoring an explicit security configuration.
		c.logger.Warn("mqtt.tcp.tls_config_ignored",
			slog.String("scheme", u.Scheme),
			slog.String("hint", "use tls://, ssl:// or mqtts:// to enable TLS"))
	}
	if !tlsScheme && c.cfg.Password != "" {
		// The CONNECT packet carries the password in clear on a plain
		// scheme; anyone on the path reads it. Said once per connection
		// attempt, without the value.
		c.logger.Warn("mqtt.tcp.plaintext_credentials",
			slog.String("scheme", u.Scheme),
			slog.String("hint", "use tls://, ssl:// or mqtts:// to protect the password"))
	}

	dialer := &net.Dialer{}
	conn, err := dialer.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, err
	}
	if !tlsScheme {
		return conn, nil
	}

	// Clone the caller's config so per-connection adjustments never mutate
	// shared state across reconnects; Clone(nil) is nil, covering the
	// build-a-default case. An empty ServerName is filled from the broker
	// URL: tls.Client does not infer it from the dialed address, and the
	// natural CA-pinning config (RootCAs only) would otherwise fail every
	// handshake with an error that steers operators toward
	// InsecureSkipVerify — the exact trap NewClientTLSConfig documents as
	// closed. With InsecureSkipVerify set this still restores SNI for
	// virtual-hosting brokers, with no verification downside.
	tlsCfg := c.cfg.TLSConfig.Clone()
	if tlsCfg == nil {
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if tlsCfg.ServerName == "" {
		tlsCfg.ServerName = u.Hostname()
	}
	if tlsCfg.InsecureSkipVerify && tlsCfg.VerifyPeerCertificate == nil && tlsCfg.VerifyConnection == nil {
		// The caller's choice, but one that makes the broker's identity —
		// and with it the CONNECT credentials — unprotected; leave a trace
		// of it in every connection attempt's log.
		c.logger.Warn("mqtt.tcp.tls_verification_disabled",
			slog.String("server_name", tlsCfg.ServerName))
	}
	tlsConn := tls.Client(conn, tlsCfg)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return tlsConn, nil
}

// brokerURLError reports a BrokerURL that does not parse. The parser's
// error quotes the whole URL — and a fragment of it even when unwrapped —
// so for a URL that may carry userinfo (see [mayHoldUserinfo]) the text says
// only that the URL is bad: Connect's error is logged on every retry by
// [Lifecycle], and the userinfo may hold a password. The parser's error
// stays reachable with [errors.As] for a caller that wants it.
func brokerURLError(raw string, err error) error {
	if mayHoldUserinfo(raw) {
		return &redactedError{msg: "mqtt/tcp: " + ErrBadBrokerURL.Error() + " (userinfo redacted)", errs: []error{ErrBadBrokerURL, err}}
	}
	return fmt.Errorf("mqtt/tcp: %w: %w", ErrBadBrokerURL, err)
}

// redactedError wraps errs for [errors.Is] and [errors.As] while its text
// is msg alone.
type redactedError struct {
	msg  string
	errs []error
}

func (e *redactedError) Error() string   { return e.msg }
func (e *redactedError) Unwrap() []error { return e.errs }

// isStopping reports whether the link has begun tearing down, so the read
// and keep-alive loops can suppress warnings for the expected close.
func isStopping(l *link) bool {
	select {
	case <-l.stop:
		return true
	default:
		return false
	}
}
