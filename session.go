// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"sukramj.dev/go-mqtt/protocol"
)

// StoredKind classifies a [StoredMessage] held in a [SessionStore]. It
// distinguishes the three QoS>0 flow-control artefacts the client must
// persist across a reconnect to complete an in-flight exchange.
//
// Deprecated: no configuration accepts a [SessionStore]; the client's
// session state is internal, and these identifiers will be removed in the
// next major version (MQ-P1-api-110).
type StoredKind uint8

// Stored message kinds.
//
// Deprecated: no configuration accepts a [SessionStore]; the client's
// session state is internal, and these identifiers will be removed in the
// next major version (MQ-P1-api-110).
const (
	// StoredPublish is an outbound QoS 1 or QoS 2 PUBLISH that has been
	// sent but not yet fully acknowledged (awaiting PUBACK, or PUBREC
	// before the PUBREL leg). On a resumed session it is replayed with the
	// DUP flag set.
	StoredPublish StoredKind = iota + 1
	// StoredPubrel is the PUBREL leg of an outbound QoS 2 exchange: the
	// PUBREC has been received, so the original PUBLISH is superseded and
	// only the PUBREL must be resent until PUBCOMP arrives.
	StoredPubrel
	// StoredInboundID records an inbound QoS 2 packet identifier that has
	// been delivered to the application and PUBREC'd, pending the peer's
	// PUBREL (exactly-once receiver state, method A).
	StoredInboundID
)

// String returns a short lower-case label for the kind, suitable for
// structured log fields.
func (k StoredKind) String() string {
	switch k {
	case StoredPublish:
		return "publish"
	case StoredPubrel:
		return "pubrel"
	case StoredInboundID:
		return "inbound-id"
	default:
		return fmt.Sprintf("StoredKind(%d)", uint8(k))
	}
}

// StoredMessage is one entry of persisted QoS>0 session state. ID is the
// MQTT packet identifier the entry is keyed by (together with Kind); Seq
// is a store-assigned monotonic sequence that fixes replay order; Publish
// is the packet to (re)transmit for a [StoredPublish] entry and is nil for
// the identifier-only kinds.
//
// Deprecated: no configuration accepts a [SessionStore]; the client's
// session state is internal, and these identifiers will be removed in the
// next major version (MQ-P1-api-110).
type StoredMessage struct {
	Publish *protocol.PublishPacket
	Seq     uint64
	ID      uint16
	Kind    StoredKind
}

// SessionStore persists the QoS>0 flow-control state of a single MQTT
// session so an in-flight exchange survives a reconnect that resumes the
// session (CONNACK Session Present = 1). Implementations MUST be safe for
// concurrent use: the read loop, the keep-alive loop and application
// Publish calls all touch the store from different goroutines.
//
// A TCPClient uses its own in-memory store; no configuration accepts
// another yet. The methods must return promptly: the read loop calls them
// while it holds the lock a teardown takes, so a slow store delays
// Disconnect and every reconnect.
//
// Deprecated: no configuration accepts a [SessionStore]; the client's
// session state is internal, and these identifiers will be removed in the
// next major version (MQ-P1-api-110).
type SessionStore interface {
	// Save inserts or replaces the entry keyed by (m.ID, m.Kind). The
	// store owns the sequence number: a new key is assigned the next
	// monotonic Seq, an existing key keeps its original Seq so an update
	// (e.g. a DUP re-save) does not jump the entry to the back of the
	// replay order.
	Save(m StoredMessage) error
	// Delete removes the entry keyed by (id, kind). Deleting an absent key
	// is a no-op.
	Delete(id uint16, kind StoredKind) error
	// All returns every stored entry ordered by ascending Seq — i.e. in
	// the order entries were first saved, which is the replay order on a
	// resumed session. For one publishing goroutine that is the order the
	// PUBLISHes went out; for concurrent publishers it can differ from the
	// wire order.
	All() ([]StoredMessage, error)
	// Reset discards all entries and restarts the sequence counter. Called
	// when the broker reports Session Present = 0, or on a clean start.
	Reset() error
}

// storeKey identifies a stored entry by packet identifier and kind. The
// same identifier can legitimately carry both a [StoredInboundID]
// (receiver state) and outbound state, so kind is part of the key.
type storeKey struct {
	id   uint16
	kind StoredKind
}

// containsStore is the optional fast-membership extension a [SessionStore]
// may implement so a presence check avoids the O(n log n) snapshot-and-sort
// of [SessionStore.All]. The client type-asserts for it on the hot read
// loop (every inbound ack and QoS 2 PUBLISH tests membership) and falls back
// to All when a store does not provide it. It is deliberately unexported and
// additive: it does not widen the frozen [SessionStore] contract.
type containsStore interface {
	Contains(id uint16, kind StoredKind) bool
}

// getStore is the optional single-entry lookup a [SessionStore] may
// implement, like [containsStore]; the client falls back to All.
type getStore interface {
	Get(id uint16, kind StoredKind) (StoredMessage, bool)
}

// memStore is the default in-memory [SessionStore]: a mutex-guarded map
// with a monotonic sequence counter. It is constructor-internal in v1.0;
// there is no configuration hook to substitute a persistent store yet.
type memStore struct {
	msgs map[storeKey]StoredMessage
	mu   sync.Mutex
	seq  uint64
}

var (
	_ SessionStore  = (*memStore)(nil)
	_ containsStore = (*memStore)(nil)
	_ getStore      = (*memStore)(nil)
)

// newMemStore returns an empty in-memory session store.
func newMemStore() *memStore {
	return &memStore{msgs: make(map[storeKey]StoredMessage)}
}

// Save implements [SessionStore].
func (s *memStore) Save(m StoredMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := storeKey{id: m.ID, kind: m.Kind}
	if prev, ok := s.msgs[k]; ok {
		m.Seq = prev.Seq
	} else {
		s.seq++
		m.Seq = s.seq
	}
	s.msgs[k] = m
	return nil
}

// Delete implements [SessionStore].
func (s *memStore) Delete(id uint16, kind StoredKind) error {
	s.mu.Lock()
	delete(s.msgs, storeKey{id: id, kind: kind})
	s.mu.Unlock()
	return nil
}

// Contains implements [containsStore]: an O(1) membership test used on the
// read-loop hot path instead of a full [memStore.All] snapshot-and-sort.
func (s *memStore) Contains(id uint16, kind StoredKind) bool {
	s.mu.Lock()
	_, ok := s.msgs[storeKey{id: id, kind: kind}]
	s.mu.Unlock()
	return ok
}

// Get implements getStore.
func (s *memStore) Get(id uint16, kind StoredKind) (StoredMessage, bool) {
	s.mu.Lock()
	m, ok := s.msgs[storeKey{id: id, kind: kind}]
	s.mu.Unlock()
	return m, ok
}

// All implements [SessionStore].
func (s *memStore) All() ([]StoredMessage, error) {
	s.mu.Lock()
	out := make([]StoredMessage, 0, len(s.msgs))
	for _, m := range s.msgs {
		out = append(out, m)
	}
	s.mu.Unlock()
	slices.SortFunc(out, func(a, b StoredMessage) int {
		return cmp.Compare(a.Seq, b.Seq)
	})
	return out, nil
}

// Reset implements [SessionStore].
func (s *memStore) Reset() error {
	s.mu.Lock()
	s.msgs = make(map[storeKey]StoredMessage)
	s.seq = 0
	s.mu.Unlock()
	return nil
}

// packetIDSpace is the number of MQTT packet identifiers (0..65535).
// Identifier 0 is reserved and never allocated.
const packetIDSpace = 1 << 16

// idAllocator hands out unique non-zero MQTT packet identifiers for
// outbound PUBLISH (QoS>0), SUBSCRIBE and UNSUBSCRIBE. The [1024]uint64
// bitmap tracks the 65536-bit in-use set; next is the rotating cursor so
// consecutive Acquire calls tend to return distinct identifiers even after
// a release, which keeps a slow-to-ack broker from immediately reusing an
// identifier the peer may still be processing.
type idAllocator struct {
	used [1024]uint64
	mu   sync.Mutex
	next uint16
	gen  uint64
}

// Acquire reserves and returns a free non-zero packet identifier together
// with the allocator generation it belongs to (see [idAllocator.ReleaseAt]).
// It scans forward from the internal cursor, wrapping around, and skips
// identifier 0 and any already in use. When every non-zero identifier is
// taken it returns [ErrPacketIDExhausted].
func (a *idAllocator) Acquire() (id uint16, gen uint64, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for range packetIDSpace {
		id := a.next
		a.next++ // uint16 wraps 65535 -> 0
		if id == 0 {
			continue
		}
		word, bit := id>>6, uint64(1)<<(id&63)
		if a.used[word]&bit == 0 {
			a.used[word] |= bit
			return id, a.gen, nil
		}
	}
	return 0, a.gen, ErrPacketIDExhausted
}

// ReleaseAt returns id to the free set only when gen still matches the
// allocator generation the id was acquired under. Releasing 0 or an
// already-free identifier is a no-op. A [idAllocator.Reset] in between (a
// discarded session) bumps the generation, making the release a no-op: the
// reset already freed every identifier, and the id may since have been
// handed to a new-session request — freeing it here would let two
// concurrent exchanges share one identifier on the wire.
//
// There is deliberately no unguarded release: every release site in the
// client (the publish failure paths and the read loop's terminal-ack
// handling) can be delayed across a teardown + reconnect, so all of them
// must present the generation they acquired under. The read loop passes the
// generation captured on its own link.
func (a *idAllocator) ReleaseAt(id uint16, gen uint64) {
	if id == 0 {
		return
	}
	a.mu.Lock()
	if gen == a.gen {
		a.used[id>>6] &^= uint64(1) << (id & 63)
	}
	a.mu.Unlock()
}

// generation returns the current allocator generation (see
// [idAllocator.ReleaseAt]).
func (a *idAllocator) generation() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.gen
}

// Reset frees every identifier, rewinds the cursor and advances the
// allocator generation so a stale [idAllocator.ReleaseAt] from before the
// reset becomes a no-op. Used when a session is discarded (clean start, or
// Session Present = 0).
func (a *idAllocator) Reset() {
	a.mu.Lock()
	a.used = [1024]uint64{}
	a.next = 0
	a.gen++
	a.mu.Unlock()
}

// quota is a counting semaphore bounding the number of concurrently
// in-flight outbound QoS>0 sends to the broker's Receive Maximum. Beyond
// the usual acquire/release it supports two connection-lifecycle
// operations: reset(n) resizes the permit ceiling when a reconnect
// advertises a different Receive Maximum, and fail() unblocks every waiter
// at once so a dropped connection does not leave a Publish parked forever.
//
// The wake channel is the broadcast primitive: it is closed (and replaced)
// on every state change so waiters — which select on it together with the
// caller's context — re-evaluate. Capturing the channel under the mutex
// before selecting closes the lost-wakeup window.
type quota struct {
	wake  chan struct{}
	mu    sync.Mutex
	avail int
	gen   uint64
	// progressAt is the monotonic time (see [monoNow]) of the quota's last
	// progress: a permit granted or returned, a seed or a requeue. With
	// avail at zero, its age is how long every permit has been held
	// without one coming back — the stall verdict of [quota.acquireWithin]
	// is a property of the quota, not of one waiter, so a caller whose
	// context ends before a whole AckTimeout still sees it.
	progressAt int64
	failed     bool
	// ceiling is the negotiated maximum of permits (Receive Maximum);
	// avail never grows past it ([MQTT-3.3.4-7], §4.9: the send quota is
	// not incremented past its initial value).
	ceiling int
	// queued counts resumed-session entries that wait for a permit to be
	// re-sent (see [TCPClient.replaySession]). While it is above zero a
	// returned permit passes to the next of them, not to a new Publish, so
	// the replay stays ahead of new traffic.
	queued int
}

// newQuota returns a quota seeded with n permits.
func newQuota(n int) *quota {
	return &quota{avail: n, ceiling: n, wake: make(chan struct{}), progressAt: monoNow()}
}

// monoEpoch anchors [monoNow].
var monoEpoch = time.Now()

// monoNow is a monotonic clock reading in nanoseconds since monoEpoch; the
// quota's progress clock and a link's last-read time are compared on it.
func monoNow() int64 {
	return int64(time.Since(monoEpoch))
}

// quotaStall is the stall verdict of [quota.acquireWithin]: stalled when
// every permit has been held without one coming back for at least the
// wait's limit, since being the monotonic time of the quota's last
// progress (see [quota.progressAt]).
type quotaStall struct {
	stalled bool
	since   int64
}

// acquire takes one permit, blocking until one is available, and returns
// the quota generation the permit was granted under (see
// [quota.releaseAt]). It returns early with ctx.Err() if ctx is cancelled,
// and with [ErrConnectionLost] if fail() is invoked while it waits (or has
// already been invoked). A permit that is immediately available is granted
// without consulting ctx.
func (q *quota) acquire(ctx context.Context) (uint64, error) {
	gen, _, err := q.acquireUntil(ctx, nil, 0)
	return gen, err
}

// releaseAt returns one permit only when gen still matches the quota
// generation the permit was granted under. A reset in between (a reconnect
// re-seeding the quota to Receive Maximum minus the in-flight count) has
// already re-accounted every permit absolutely, so crediting a stale one
// here would push the ceiling past the broker's Receive Maximum (§4.9).
//
// There is deliberately no unguarded release: the read loop is no more
// immune to the stale-credit window than a parked Publish goroutine — it
// can block in a slow [SessionStore] past its stop-channel check, outlive
// the teardown and land after the reconnect — so it too releases against
// the generation captured on its own link.
//
// It reports true when the permit passed to a queued replay entry instead:
// the caller then owes that entry its write (see [TCPClient.replayNext]).
func (q *quota) releaseAt(gen uint64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if gen != q.gen {
		return false
	}
	q.progressAt = monoNow()
	if q.queued > 0 {
		q.queued--
		return true
	}
	if q.avail < q.ceiling {
		q.avail++
	}
	q.broadcast()
	return false
}

// acquireWithin is [quota.acquire] bounded by limit: when no permit becomes
// available within limit it returns [ErrAckTimeout]. Whenever it returns
// without a permit — limit reached or ctx done — the stall verdict reports
// whether the quota has made no progress for at least limit: no permit
// granted or returned, no reseed, no fail, avail at zero. Every permit is
// then held by an exchange whose terminal acknowledgement has been
// outstanding for at least limit. The verdict is judged on the quota's
// clock, not on this waiter's wait, so a caller whose ctx deadline is
// shorter than limit sees it too (MQ-P4-bound-180). The caller recovers
// those permits the only way the protocol allows, by closing the connection
// so the reconnect re-seeds the quota (5.0 §4.4 forbids resending on the
// same connection, [MQTT-4.4.0-1]; 3.1.1 makes the reconnect the only
// required resend).
func (q *quota) acquireWithin(ctx context.Context, limit time.Duration) (gen uint64, stall quotaStall, err error) {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	return q.acquireUntil(ctx, timer.C, limit)
}

// stallVerdict judges the quota stalled for limit (see
// [quota.acquireWithin]); zero limit never stalls.
func (q *quota) stallVerdict(limit time.Duration) quotaStall {
	q.mu.Lock()
	defer q.mu.Unlock()
	if limit <= 0 || q.failed || q.avail > 0 || monoNow()-q.progressAt < int64(limit) {
		return quotaStall{}
	}
	return quotaStall{stalled: true, since: q.progressAt}
}

// acquireUntil is the wait loop of [quota.acquire] and
// [quota.acquireWithin]; a nil expired channel never fires.
func (q *quota) acquireUntil(ctx context.Context, expired <-chan time.Time, limit time.Duration) (gen uint64, stall quotaStall, err error) {
	for {
		q.mu.Lock()
		if q.failed {
			gen := q.gen
			q.mu.Unlock()
			return gen, quotaStall{}, ErrConnectionLost
		}
		if q.avail > 0 {
			q.avail--
			q.progressAt = monoNow()
			gen := q.gen
			q.mu.Unlock()
			return gen, quotaStall{}, nil
		}
		wake := q.wake
		q.mu.Unlock()

		select {
		case <-ctx.Done():
			return 0, q.stallVerdict(limit), ctx.Err()
		case <-expired:
			return 0, q.stallVerdict(limit), fmt.Errorf("%w: no send permit freed within %s", ErrAckTimeout, limit)
		case <-wake:
			// State changed (release/reset/fail); re-evaluate.
		}
	}
}

// reset sets the number of currently-available permits to n and clears any
// failed state, then wakes all waiters. It is an absolute set, not an
// increment: n is the free-slot count the caller wants after the reset, and
// any permits notionally held by still-in-flight sends have already been
// subtracted by the caller.
//
// The client resets on (re)connect and passes n = Receive Maximum minus the
// number of QoS>0 messages still in flight (the resumed-session replay set),
// so those replayed PUBLISHes stay accounted for against Receive Maximum;
// each releases its permit only when its terminal ack arrives on the new
// connection. Because the release of an in-flight permit is driven by the
// new connection's read loop — which has not started when reset runs — and
// the previous connection's parked sends were already unblocked by fail()
// without releasing (their messages survive for replay), no release races
// this reset and avail never transiently exceeds the ceiling.
// A stalled Publish goroutine from before the drop that unwinds after this
// reset releases through [quota.releaseAt], which the generation bump below
// turns into a no-op.
func (q *quota) reset(n int) {
	q.seed(n, 0, 0)
}

// seed starts a new quota generation for a connection whose ceiling is
// ceiling, with inflight permits already held by entries on the wire and
// queued entries waiting for one.
func (q *quota) seed(ceiling, inflight, queued int) {
	q.mu.Lock()
	q.ceiling = ceiling
	q.avail = max(ceiling-inflight, 0)
	q.queued = queued
	q.gen++
	q.failed = false
	q.progressAt = monoNow()
	q.broadcast()
	q.mu.Unlock()
}

// requeue sets, within generation gen, how many entries are on the wire
// (inflight) and how many wait for a permit (queued), keeping the ceiling.
// replaySession calls it with the store snapshot it actually replays, so
// the count cannot drift from applySession's earlier read.
func (q *quota) requeue(gen uint64, inflight, queued int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if gen != q.gen {
		return
	}
	q.avail = max(q.ceiling-inflight, 0)
	q.queued = queued
	q.progressAt = monoNow()
	q.broadcast()
}

// unqueue drops one waiting entry within generation gen: it completed
// without being re-sent, so it held no permit and frees none.
func (q *quota) unqueue(gen uint64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if gen == q.gen && q.queued > 0 {
		q.queued--
	}
}

// ceilingSize reports the negotiated ceiling of the current generation.
func (q *quota) ceilingSize() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.ceiling
}

// generation returns the current quota generation (see [quota.releaseAt]).
func (q *quota) generation() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.gen
}

// fail marks the quota failed and wakes every waiter so each returns
// [ErrConnectionLost]. Used on connection loss to fail parked sends fast
// instead of waiting for their context or an ack that will never come. A
// subsequent reset clears the failed state.
func (q *quota) fail() {
	q.mu.Lock()
	q.failed = true
	q.broadcast()
	q.mu.Unlock()
}

// broadcast wakes all current waiters by closing the wake channel and
// installing a fresh one. The caller must hold q.mu.
func (q *quota) broadcast() {
	close(q.wake)
	q.wake = make(chan struct{})
}
