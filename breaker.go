// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

import (
	"context"
	"errors"
	"sync"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// ErrCircuitOpen is returned by [Breaker.Publish] while the circuit is
// open: the broker link has produced too many consecutive failures and
// callers fail fast instead of each blocking on the AckTimeout.
var ErrCircuitOpen = errors.New("mqtt: circuit open")

// BreakerState is the circuit state of a [Breaker].
type BreakerState int

// Breaker states.
const (
	// BreakerClosed passes every publish through (healthy).
	BreakerClosed BreakerState = iota
	// BreakerOpen fails every publish fast with [ErrCircuitOpen].
	BreakerOpen
	// BreakerHalfOpen lets a bounded number of probe publishes through
	// to test whether the broker recovered.
	BreakerHalfOpen
)

// String returns the lowercase state name.
func (s BreakerState) String() string {
	switch s {
	case BreakerClosed:
		return "closed"
	case BreakerOpen:
		return "open"
	case BreakerHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// BreakerConfig tunes a [Breaker]. The zero value is usable: 5
// consecutive failures open the circuit, recovery is probed after 30
// seconds with a single in-flight probe.
type BreakerConfig struct {
	// FailureThreshold is the number of consecutive countable publish
	// failures that opens the circuit. Zero or negative uses 5.
	FailureThreshold int
	// RecoveryTimeout is how long an open circuit rejects publishes
	// before the next attempt is admitted as a half-open probe. Zero
	// or negative uses 30 seconds.
	RecoveryTimeout time.Duration
	// HalfOpenMax bounds the number of concurrent probe publishes in
	// the half-open state; excess publishes keep failing fast. Zero or
	// negative uses 1.
	HalfOpenMax int
	// SlowPublish, when positive, makes a publish that ends with the
	// caller's context deadline ([context.DeadlineExceeded]) after it ran
	// for at least SlowPublish a countable failure, measured by the Breaker
	// from admission — the time includes the client's wait for a send
	// permit and for the connection's write lock, so a burst against a
	// healthy broker can reach it too. Zero or negative (the default) keeps a deadline
	// neutral. Set it for callers whose publish deadline is shorter than
	// the client's AckTimeout: their publishes against a broker that stops
	// acknowledging end on the deadline, never with [ErrAckTimeout], and
	// the circuit would otherwise never open. Choose it well above the
	// broker's normal acknowledgement time, or a merely slow broker opens
	// the circuit. A cancelled context ([context.Canceled]) is always
	// neutral.
	SlowPublish time.Duration
	// OnStateChange, when non-nil, is called synchronously after every
	// state transition, outside the breaker's lock. Wire metrics or
	// logging here.
	//
	// Calls are globally serialised and delivered in transition order, so
	// the (from, to) pairs form an unbroken chain: every from equals the
	// previous to, and a gauge driven from `to` can never be left showing
	// a state the breaker has already left. Achieving that ordering means
	// a callback is not necessarily invoked on the goroutine whose publish
	// caused it: transitions are queued, and one goroutine drains the
	// queue while the others carry on, so a publish may deliver another's
	// transition — or see its own delivered by someone else and return
	// before the callback has run. Callbacks never overlap.
	//
	// No breaker lock is held during the call: a callback may read
	// [Breaker.State] or publish through this same Breaker without
	// deadlocking (a transition it causes that way is queued and delivered
	// after it returns, in order). Keep it quick anyway — it runs inline
	// on a publish path.
	//
	// A panic in the callback unwinds into the Publish or Reset that was
	// delivering it, and the transitions queued behind it are delivered only
	// with the next transition; recover inside the callback.
	OnStateChange func(from, to BreakerState)
}

// Breaker is a circuit-breaking [Publisher] decorator.
//
// It addresses the degraded-broker case the reconnect loop cannot see:
// the TCP link is up, but the broker stops acknowledging, so every
// QoS >= 1 publish blocks for the full AckTimeout. After
// FailureThreshold consecutive countable failures the circuit opens
// and publishes return [ErrCircuitOpen] immediately; after
// RecoveryTimeout a bounded number of probes is let through, and one
// success closes the circuit again.
//
// The Breaker sees a broker that stops acknowledging through
// [ErrAckTimeout]. A caller whose context deadline is shorter than the
// client's AckTimeout gets [context.DeadlineExceeded] instead, which is
// neutral: set AckTimeout at or below the publish deadline, or
// [BreakerConfig.SlowPublish].
//
// Countable failures are broker-side symptoms: [ErrAckTimeout],
// [ErrConnectionLost], and a *[ReasonError] whose code says the broker
// itself is in trouble — 0x80 Unspecified error, 0x83 Implementation
// specific error, 0x97 Quota exceeded. Everything else stays neutral:
//
//   - [ErrNotConnected]: the publish failed fast before any bytes reached
//     the wire, and a link that is down is the reconnect loop's business.
//     Counting it would open the circuit during every outage and refuse
//     the first publishes after the reconnect.
//   - a *[ReasonError] with any other failure code (0x87 Not authorized,
//     0x90 Topic Name invalid, 0x99 Payload format invalid, ...): an
//     immediate answer about one message or topic, which costs no
//     AckTimeout and says nothing about the other topics.
//   - the caller's context ending, cancelled or past its deadline (a
//     deadline counts only with [BreakerConfig.SlowPublish]), [ErrPacketTooLarge],
//     [ErrPacketIDExhausted], and client-side limit violations (a
//     [protocol.ErrProtocolViolation], [protocol.ErrMalformedPacket] or
//     [protocol.ErrStringTooLong] raised before any bytes reach the wire).
//
// A connection drop fails every QoS 1/2 publish in flight with
// [ErrConnectionLost] at once, and each counts: with FailureThreshold or
// more publishes in flight, one drop opens the circuit even when the
// reconnect follows at once. Call [Breaker.Reset] from
// [Lifecycle.OnConnect] to close it after a reconnect.
//
// [Breaker.Reset] closes the circuit, for a caller that knows the broker
// is healthy again — after a reconnect, say.
//
// A Breaker is safe for concurrent use and adds no overhead beyond one
// mutex acquisition per publish.
type Breaker struct {
	pub Publisher
	cfg BreakerConfig

	mu       sync.Mutex
	state    BreakerState
	epoch    uint64
	failures int
	openedAt time.Time
	probes   int
	// pending is the FIFO queue of transitions awaiting their
	// OnStateChange call, in the order they happened. Guarded by mu.
	pending []stateChange
	// draining marks that one goroutine is currently delivering the queue,
	// making it the only one that may. Guarded by mu; see
	// [Breaker.fireStateChanges].
	draining bool
}

// stateChange is one queued (from, to) transition awaiting its
// OnStateChange call.
type stateChange struct {
	from BreakerState
	to   BreakerState
}

// admission is what a single admitted publish carries from admit to
// record: the epoch it was let through under, and whether it holds one of
// the half-open probe slots.
//
// The epoch makes stragglers harmless. A publish blocks for as long as the
// broker takes (up to the full AckTimeout), so its outcome routinely lands
// in a state the breaker has already left — and booking it against the new
// state is wrong in both directions: a neutral outcome from a closed-state
// publish would decrement a half-open probe count it never contributed to
// (admitting more than HalfOpenMax concurrent probes), and a success from
// before the trip would close the circuit on evidence that predates it.
// Every transition bumps the epoch and re-seeds failures/probes
// absolutely, so an outcome whose epoch no longer matches is simply
// discarded.
type admission struct {
	epoch uint64
	probe bool
}

// Compile-time contract: a Breaker is a drop-in Publisher.
var _ Publisher = (*Breaker)(nil)

// NewBreaker wraps pub in a circuit breaker. pub must not be nil.
func NewBreaker(pub Publisher, cfg BreakerConfig) *Breaker {
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.RecoveryTimeout <= 0 {
		cfg.RecoveryTimeout = 30 * time.Second
	}
	if cfg.HalfOpenMax <= 0 {
		cfg.HalfOpenMax = 1
	}
	return &Breaker{pub: pub, cfg: cfg}
}

// Reset closes the circuit and clears the failure count, for a caller that
// knows the broker is healthy again — after a reconnect, say. Publishes
// still in flight from before the reset no longer count (see the epoch on
// [Breaker]). A transition out of open or half-open is reported to
// OnStateChange like any other.
func (b *Breaker) Reset() {
	b.mu.Lock()
	if b.state == BreakerClosed {
		// No transition to bump the epoch: still retire the publishes
		// admitted before the reset.
		b.epoch++
	}
	fire := b.transitionLocked(BreakerClosed)
	b.failures = 0
	b.probes = 0
	b.mu.Unlock()
	if fire != nil {
		fire()
	}
}

// State returns the current circuit state.
func (b *Breaker) State() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Publish implements [Publisher] with circuit gating.
func (b *Breaker) Publish(ctx context.Context, topic string, payload []byte, qos QoS, retain bool, opts ...PublishOption) error {
	adm, admitted, transition := b.admit()
	if !admitted {
		return ErrCircuitOpen
	}
	if transition != nil {
		transition()
	}
	start := time.Now()
	err := b.pub.Publish(ctx, topic, payload, qos, retain, opts...)
	slow := b.cfg.SlowPublish > 0 && time.Since(start) >= b.cfg.SlowPublish
	if fire := b.record(ctx, adm, err, slow); fire != nil {
		fire()
	}
	return err
}

// admit decides whether a publish may proceed and, when it does, returns
// the [admission] its outcome must be booked against. transition carries
// the pending OnStateChange callback (to run outside the lock) when
// admission itself transitioned the state (open → half-open).
func (b *Breaker) admit() (adm admission, admitted bool, transition func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case BreakerClosed:
		return admission{epoch: b.epoch}, true, nil
	case BreakerOpen:
		if time.Since(b.openedAt) < b.cfg.RecoveryTimeout {
			return admission{}, false, nil
		}
		fire := b.transitionLocked(BreakerHalfOpen)
		// Absolute, not an increment: entering half-open discards whatever
		// probe accounting the previous state left behind, so a straggler
		// that is about to be dropped for a stale epoch cannot strand a
		// slot it appeared to hold.
		b.probes = 1
		return admission{epoch: b.epoch, probe: true}, true, fire
	case BreakerHalfOpen:
		if b.probes >= b.cfg.HalfOpenMax {
			return admission{}, false, nil
		}
		b.probes++
		return admission{epoch: b.epoch, probe: true}, true, nil
	default:
		return admission{epoch: b.epoch}, true, nil
	}
}

// record books the publish outcome against the state it was admitted in
// and returns the pending OnStateChange callback, if any. An outcome from
// a superseded epoch is discarded without touching failures, probes or
// state. slow reports that the publish ran for at least SlowPublish.
func (b *Breaker) record(ctx context.Context, adm admission, err error, slow bool) func() {
	switch {
	case err == nil:
		return b.recordSuccess(adm)
	case countableFailure(ctx, err, slow):
		return b.recordFailure(adm)
	default:
		// Local / caller-side condition: neutral. The half-open probe slot
		// this publish actually holds is released so the next publish may
		// probe again — a publish admitted in another epoch holds none.
		b.mu.Lock()
		defer b.mu.Unlock()
		if adm.epoch != b.epoch {
			return nil
		}
		if adm.probe && b.state == BreakerHalfOpen && b.probes > 0 {
			b.probes--
		}
		return nil
	}
}

func (b *Breaker) recordSuccess(adm admission) func() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if adm.epoch != b.epoch {
		// Stale evidence: this publish was admitted before the circuit
		// changed state. Closing on it (or clearing the failure streak that
		// accumulated since) would credit the current state with a probe it
		// never ran.
		return nil
	}
	b.failures = 0
	if b.state == BreakerHalfOpen {
		fire := b.transitionLocked(BreakerClosed)
		b.probes = 0
		return fire
	}
	return nil
}

func (b *Breaker) recordFailure(adm admission) func() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if adm.epoch != b.epoch {
		// Stale evidence: the transition out of the admitting state already
		// re-seeded the accounting this failure would contribute to.
		return nil
	}
	switch b.state {
	case BreakerHalfOpen:
		// A failed probe re-opens immediately and restarts the window.
		fire := b.transitionLocked(BreakerOpen)
		b.openedAt = time.Now()
		b.probes = 0
		b.failures = 0
		return fire
	case BreakerClosed:
		b.failures++
		if b.failures >= b.cfg.FailureThreshold {
			fire := b.transitionLocked(BreakerOpen)
			b.openedAt = time.Now()
			b.failures = 0
			return fire
		}
		return nil
	case BreakerOpen:
		// Unreachable while the epoch matches: no publish is admitted in
		// the open state except the one that transitions it to half-open,
		// which bumps the epoch. Kept as the exhaustive-switch arm — and as
		// the historical straggler case, which the epoch guard above now
		// filters out before it can restart the recovery window.
		return nil
	default:
		return nil
	}
}

// transitionLocked switches the state, queues the transition for its
// OnStateChange call and returns the drain to run once the lock is
// released. Callers hold b.mu.
//
// Every real transition bumps the epoch, retiring every publish still in
// flight under the old state (see [admission]).
//
// The queue is what keeps callbacks in transition order. Returning a
// closure that simply calls cb(from, to) was enough to keep the callback
// off b.mu, but not to order two of them: goroutine A can transition
// closed → open, be descheduled before invoking its closure, and let
// goroutine B transition open → half-open and report first — leaving a
// metrics gauge parked on "open" after the breaker has moved past it, and
// a log that reads as if a state was entered twice. Appending under b.mu
// fixes the order at the moment the state actually changes; the drain then
// replays it faithfully.
func (b *Breaker) transitionLocked(to BreakerState) func() {
	from := b.state
	if from == to {
		return nil
	}
	b.state = to
	b.epoch++
	if b.cfg.OnStateChange == nil {
		return nil
	}
	b.pending = append(b.pending, stateChange{from: from, to: to})
	return b.fireStateChanges
}

// fireStateChanges delivers queued transitions FIFO, one at a time, with
// no lock held across the callback — so a callback may safely inspect the
// breaker ([Breaker.State]) or publish through it again.
//
// Exactly one goroutine drains at a time, marked by the draining flag
// rather than a callback mutex: a second goroutine arriving mid-drain
// returns immediately instead of queueing up behind the callback. That
// keeps a slow callback from stalling publishes it has nothing to do with,
// and — because a callback that publishes back through this Breaker
// re-enters here on the same goroutine — makes reentrancy a no-op instead
// of a self-deadlock on a non-reentrant mutex. Whatever it queues is
// delivered by the drain loop already running, still in order.
//
// The consequence, documented on [BreakerConfig.OnStateChange], is that a
// caller may deliver transitions other goroutines queued, and its own may
// be delivered by someone else. The clear of draining shares the lock with
// the emptiness check so no transition can be queued into a queue nobody
// is about to drain.
func (b *Breaker) fireStateChanges() {
	b.mu.Lock()
	if b.draining {
		b.mu.Unlock()
		return
	}
	b.draining = true
	b.mu.Unlock()

	// Normal exits clear draining under the same lock as the emptiness
	// check (see below); this only covers a callback that panics, which
	// would otherwise leave the flag set and silence every later
	// transition. It must not fire on the normal path: by then another
	// goroutine may already be draining, and clearing the flag under it
	// would admit a second concurrent drain.
	drained := false
	defer func() {
		if drained {
			return
		}
		b.mu.Lock()
		b.draining = false
		b.mu.Unlock()
	}()

	for {
		b.mu.Lock()
		if len(b.pending) == 0 {
			b.draining = false
			drained = true
			b.mu.Unlock()
			return
		}
		next := b.pending[0]
		b.pending = b.pending[1:]
		cb := b.cfg.OnStateChange
		b.mu.Unlock()
		cb(next.from, next.to)
	}
}

// countableReason reports whether a broker reject says the broker itself
// is in trouble, rather than refusing this one message or topic.
func countableReason(code ReasonCode) bool {
	switch code {
	case protocol.UnspecifiedError, protocol.ImplementationSpecificError, protocol.QuotaExceeded:
		return true
	default:
		return false
	}
}

// countableFailure reports whether err is a broker-side symptom that
// should trip the circuit. Caller-driven context cancellation and
// local validation errors stay neutral; a caller deadline counts only when
// slow (the publish ran for at least [BreakerConfig.SlowPublish]).
func countableFailure(ctx context.Context, err error, slow bool) bool {
	switch {
	case errors.Is(err, ErrAckTimeout),
		errors.Is(err, ErrConnectionLost):
		return true
	case errors.Is(err, ErrNotConnected):
		// Fail-fast before the wire while the link is down: the reconnect
		// loop's business, not a statement about a connected broker.
		return false
	case errors.Is(err, ErrPacketTooLarge), errors.Is(err, ErrPacketIDExhausted):
		return false
	case errors.Is(err, protocol.ErrProtocolViolation),
		errors.Is(err, protocol.ErrMalformedPacket),
		errors.Is(err, protocol.ErrStringTooLong):
		// Client-side validation and encode failures (invalid topic, QoS
		// above the broker's Maximum QoS, retain against Retain
		// Available = 0, oversized strings) surface before any bytes
		// reach the wire — they say nothing about broker health, and
		// counting them would let one malformed topic open the circuit
		// for every healthy publish.
		return false
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		// The caller's own deadline/cancellation surfaced — not a
		// statement about broker health, unless the caller opted in with
		// SlowPublish and the deadline cut a publish that waited that long
		// (MQ-P4-api-140).
		return slow && errors.Is(err, context.DeadlineExceeded)
	}
	if re, ok := errors.AsType[*ReasonError](err); ok {
		return countableReason(re.Code)
	}
	// Unknown transport-level failure (e.g. a wrapped net error from a
	// mid-publish teardown): count it — false negatives here would keep
	// a wedged link hammering the AckTimeout.
	return true
}
