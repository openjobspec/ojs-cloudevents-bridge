package middleware

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"sync"
	"time"
)

const (
	// DefaultDeduplicationTTL is the default window during which a
	// successfully processed (CloudEvent source, id) pair suppresses a
	// duplicate. Five minutes covers normal HTTP transport retry and timeout
	// windows while avoiding the false suppression and unbounded operational
	// retention risks of treating this process-local store as a durable
	// idempotency database. Use WithDeduplicationTTL or an injected external
	// Deduplicator when the delivery contract needs a longer window.
	DefaultDeduplicationTTL = 5 * time.Minute

	// DefaultDeduplicationCapacity bounds how many committed (source, id)
	// pairs the built-in in-memory Deduplicator retains at once. The store
	// never evicts an unexpired committed key: once the limit is reached
	// (after pruning any expired entries), a new Reserve is refused with
	// ReserveAtCapacity rather than silently dropping a still-valid
	// suppression, so a genuine duplicate can never slip through because an
	// unrelated key needed room. It is sized the same way as this package's
	// other bounded defaults (DefaultMaxBodyBytes, DefaultMaxBatchEvents):
	// large enough to cover a realistic single-instance request volume
	// within the TTL window while keeping the store's worst-case memory use
	// predictable. One hundred thousand entries provides practical headroom
	// for short transport retry windows without relaxing the no-eviction
	// guarantee. High-volume or longer-retention deployments should inject a
	// shared external Deduplicator sized for their delivery contract.
	DefaultDeduplicationCapacity = 100_000

	// HeaderDuplicateEvent is set on a single structured CloudEvent request
	// acknowledged with 204 No Content because its (source, id) pair was
	// already committed by the configured Deduplicator (CE-012, spec § 8.4).
	// An in-flight reservation is deliberately not acknowledged as a
	// duplicate: it receives a retryable 503 instead.
	HeaderDuplicateEvent = "X-OJS-Duplicate"
)

// ReserveOutcome is the four-way result of Deduplicator.Reserve. It
// distinguishes a caller that owns a reservation, a durably committed
// duplicate, an in-flight reservation, and capacity pressure.
type ReserveOutcome int

const (
	// ReserveAcquired means the caller exclusively claimed key and MUST
	// eventually resolve it with exactly one Commit or Release.
	ReserveAcquired ReserveOutcome = iota

	// ReserveDuplicate means key is within an active committed window. The
	// caller claimed nothing and MUST NOT call Commit or Release; it may
	// safely acknowledge the request as already processed.
	ReserveDuplicate

	// ReserveInFlight means another caller currently owns a reservation for
	// key. The caller claimed nothing and MUST NOT call Commit or Release.
	// It must retry because the owning attempt can still fail and release
	// the reservation.
	ReserveInFlight

	// ReserveAtCapacity means the store is full of unexpired committed keys
	// and cannot admit a new reservation without evicting one, which it
	// refuses to do; the caller claimed nothing and SHOULD signal a
	// retryable backpressure condition rather than dropping deduplication.
	ReserveAtCapacity
)

// DeduplicationKey identifies one CloudEvent occurrence for CE-012 (spec §
// 8.4) deduplication purposes: the composite (source, id) pair the spec
// requires a job trigger to use as its idempotency key.
type DeduplicationKey struct {
	Source string
	ID     string
}

// Deduplicator is an injectable, concurrency-safe abstraction deciding
// whether a CloudEvent occurrence identified by a DeduplicationKey has been
// successfully processed, is currently being processed, or is eligible for
// (re)processing.
//
// Implementations MUST make Reserve atomic with respect to concurrent
// callers: two goroutines reserving the same key must never both receive
// ok=true (spec § 8.4: "the trigger MUST NOT enqueue a duplicate job"). The
// single caller that receives ok=true from Reserve owns that reservation and
// MUST eventually call exactly one of Commit or Release for the same key:
//
//   - Commit marks the key as durably, successfully processed. Further
//     Reserve calls for the same key must return ReserveDuplicate until the
//     deduplication window elapses; a bounded store never evicts an
//     unexpired committed key.
//   - Release abandons the reservation without marking it processed (for
//     example, because the downstream attempt failed), so a subsequent
//     Reserve for the same key can succeed immediately and be retried.
//
// A Deduplicator implementation must be safe for concurrent use by multiple
// goroutines: one middleware instance serves concurrent requests.
type Deduplicator interface {
	// Reserve attempts to claim key for processing, returning
	// ReserveAcquired only for the caller that successfully claims a key
	// that is not currently reserved by another caller nor within an active
	// commit window, ReserveInFlight when another caller owns it,
	// ReserveDuplicate when it is committed, and ReserveAtCapacity when a
	// bounded store is full of unexpired committed keys and cannot admit a
	// new reservation without evicting one.
	Reserve(key DeduplicationKey) ReserveOutcome

	// Commit marks a key previously reserved by Reserve as durably
	// processed. Calling Commit for a key that is not currently reserved is
	// a no-op; implementations must not panic.
	Commit(key DeduplicationKey)

	// Release abandons a reservation previously obtained by Reserve without
	// marking it processed. Calling Release for a key that is not currently
	// reserved is a no-op; implementations must not panic.
	Release(key DeduplicationKey)
}

// isSuccessfulEnqueueStatus reports whether statusCode represents a
// downstream attempt that CE-012 deduplication should treat as durably
// processed (eligible for Commit) rather than a failed attempt that should
// be released so the same occurrence can be retried. The single CloudEvent
// path observes this status from its already-buffered downstream response;
// the batch path observes only the forwarded response status without parsing
// or buffering the response body.
func isSuccessfulEnqueueStatus(statusCode int) bool {
	return statusCode >= 200 && statusCode < 300
}

// deduplicationKeyDigest is the fixed-size identity retained by the built-in
// in-memory store. The exported Deduplicator contract continues to exchange
// the semantic source/id strings so injected stores remain unchanged.
type deduplicationKeyDigest [sha256.Size]byte

// digestDeduplicationKey hashes an unambiguous length-delimited encoding of
// source and ID. Prefixing each value with its uint64 byte length prevents
// boundary ambiguity such as ("ab", "c") versus ("a", "bc"), while SHA-256
// keeps every retained key fixed-size without storing attacker-controlled
// strings in MemoryDeduplicator's maps or list entries.
func digestDeduplicationKey(key DeduplicationKey) deduplicationKeyDigest {
	hasher := sha256.New()
	var length [8]byte

	writePart := func(value string) {
		binary.BigEndian.PutUint64(length[:], uint64(len(value)))
		_, _ = hasher.Write(length[:])
		_, _ = io.WriteString(hasher, value)
	}
	writePart(key.Source)
	writePart(key.ID)

	var digest deduplicationKeyDigest
	hasher.Sum(digest[:0])
	return digest
}

// committedEntry is one entry in MemoryDeduplicator's bounded committed
// list, ordered from least- to most-recently committed. It intentionally
// retains only the fixed-size digest, never the raw source or ID.
type committedEntry struct {
	digest    deduplicationKeyDigest
	expiresAt time.Time
}

// MemoryDeduplicator is the bounded in-memory default Deduplicator owned by
// each CloudEventInterceptor instance that does not supply its own via
// WithDeduplicator. Its capacity covers committed keys and in-flight
// reservations together. Committed keys expire lazily after the configured
// TTL and are never evicted while unexpired.
type MemoryDeduplicator struct {
	mu       sync.Mutex
	ttl      time.Duration
	capacity int
	now      func() time.Time

	reserved map[deduplicationKeyDigest]struct{}

	// committedOrder holds *committedEntry values ordered
	// oldest-committed-first, and committed maps a key to its list element
	// so Reserve and expiry pruning can locate entries in O(1).
	committed      map[deduplicationKeyDigest]*list.Element
	committedOrder *list.List
}

// NewMemoryDeduplicator constructs a bounded in-memory Deduplicator. ttl
// bounds how long a committed key suppresses a duplicate Reserve; capacity
// bounds committed keys and in-flight reservations together. Once full, the
// store refuses new reservations until a reservation is released or a
// committed key expires.
// Non-positive values fall back to DefaultDeduplicationTTL /
// DefaultDeduplicationCapacity respectively.
func NewMemoryDeduplicator(ttl time.Duration, capacity int) *MemoryDeduplicator {
	if ttl <= 0 {
		ttl = DefaultDeduplicationTTL
	}
	if capacity <= 0 {
		capacity = DefaultDeduplicationCapacity
	}
	return &MemoryDeduplicator{
		ttl:            ttl,
		capacity:       capacity,
		now:            time.Now,
		reserved:       make(map[deduplicationKeyDigest]struct{}),
		committed:      make(map[deduplicationKeyDigest]*list.Element),
		committedOrder: list.New(),
	}
}

// Reserve implements Deduplicator.
//
// After confirming key is not already in flight or within an active commit
// window, Reserve prunes every expired committed entry and then refuses the
// reservation with ReserveAtCapacity if the store is still full. An
// unexpired committed key is therefore never evicted to make room, so a
// genuine duplicate is never admitted merely because an unrelated key needed
// space. Because committed and in-flight reservations together are bounded by
// capacity, every acquired reservation is guaranteed a commit slot without
// any later eviction.
func (m *MemoryDeduplicator) Reserve(key DeduplicationKey) ReserveOutcome {
	digest := digestDeduplicationKey(key)

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, inFlight := m.reserved[digest]; inFlight {
		return ReserveInFlight
	}
	if elem, ok := m.committed[digest]; ok {
		entry, valid := elem.Value.(*committedEntry)
		if valid && m.now().Before(entry.expiresAt) {
			return ReserveDuplicate
		}
		// Expired (or, if valid is somehow false, an internal invariant
		// violation): treat the stale entry as absent so the key becomes
		// reservable again.
		m.committedOrder.Remove(elem)
		delete(m.committed, digest)
	}

	// Recover capacity by dropping only entries whose TTL has already
	// elapsed, then refuse rather than evict a still-valid committed key.
	m.pruneExpiredCommittedLocked()
	if len(m.committed)+len(m.reserved) >= m.capacity {
		return ReserveAtCapacity
	}

	m.reserved[digest] = struct{}{}
	return ReserveAcquired
}

// Commit implements Deduplicator.
//
// A key can never be simultaneously present in m.reserved and m.committed
// (Reserve maintains that invariant: it only ever adds to m.reserved after
// confirming the key is absent from -- or has just been evicted as expired
// from -- m.committed). So requiring the reserved check up front both
// satisfies the "no-op unless reserved" contract and means a key reaching
// the insert step below is always genuinely new to m.committed.
func (m *MemoryDeduplicator) Commit(key DeduplicationKey) {
	digest := digestDeduplicationKey(key)

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, isReserved := m.reserved[digest]; !isReserved {
		return
	}
	delete(m.reserved, digest)

	// Capacity was already enforced at Reserve time -- committed plus
	// in-flight reservations never exceed capacity -- so moving this
	// reservation into the committed set can never require evicting an
	// unexpired committed key.
	entry := &committedEntry{digest: digest, expiresAt: m.now().Add(m.ttl)}
	m.committed[digest] = m.committedOrder.PushBack(entry)
}

// Release implements Deduplicator.
func (m *MemoryDeduplicator) Release(key DeduplicationKey) {
	digest := digestDeduplicationKey(key)

	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.reserved, digest)
}

// pruneExpiredCommittedLocked removes every committed entry whose TTL has
// elapsed, recovering capacity without ever touching a still-valid entry. It
// must be called with mu held.
//
// committedOrder is ordered oldest-committed-first and the TTL is constant,
// so expiresAt is non-decreasing from front to back and pruning can stop at
// the first unexpired entry.
func (m *MemoryDeduplicator) pruneExpiredCommittedLocked() {
	now := m.now()
	for {
		front := m.committedOrder.Front()
		if front == nil {
			return
		}
		entry, valid := front.Value.(*committedEntry)
		if valid && now.Before(entry.expiresAt) {
			return
		}
		m.committedOrder.Remove(front)
		if valid {
			delete(m.committed, entry.digest)
		}
	}
}

// WithDeduplicator overrides the default bounded in-memory Deduplicator used
// to enforce CE-012 (spec § 8.4): a CloudEvent sharing a (source, id) pair
// with a committed occurrence is acknowledged without forwarding, while a
// pair owned by an active reservation is rejected as retryable rather than
// acknowledged as processed. It is resolved once per CloudEventInterceptor
// call, so the store's lifetime matches one interceptor instance unless the
// same Deduplicator value is explicitly shared across interceptor instances
// by the caller.
//
// Passing nil disables deduplication entirely, restoring the exact
// pre-CE-012 behavior of forwarding every valid CloudEvent unconditionally.
// WithDeduplicationTTL and WithDeduplicationCapacity have no effect on an
// explicitly supplied Deduplicator; they only size the built-in default.
func WithDeduplicator(d Deduplicator) Option {
	return func(c *middlewareConfig) {
		c.dedup = d
		c.dedupSet = true
	}
}

// WithDeduplicationTTL overrides how long the built-in bounded in-memory
// Deduplicator suppresses a duplicate (source, id) pair after a successful
// enqueue (DefaultDeduplicationTTL). Non-positive values are ignored. It has
// no effect when WithDeduplicator supplies a custom store.
func WithDeduplicationTTL(ttl time.Duration) Option {
	return func(c *middlewareConfig) {
		if ttl > 0 {
			c.dedupTTL = ttl
		}
	}
}

// WithDeduplicationCapacity overrides how many committed (source, id) pairs
// the built-in bounded in-memory Deduplicator retains at once
// (DefaultDeduplicationCapacity). Non-positive values are ignored. It has no
// effect when WithDeduplicator supplies a custom store.
func WithDeduplicationCapacity(n int) Option {
	return func(c *middlewareConfig) {
		if n > 0 {
			c.dedupCapacity = n
		}
	}
}

// resolveDeduplicator returns the Deduplicator a CloudEventInterceptor
// instance should use: an explicitly supplied store (WithDeduplicator,
// including an explicit nil to disable deduplication) always wins;
// otherwise a fresh bounded MemoryDeduplicator is constructed from the
// configured (or default) TTL/capacity.
func resolveDeduplicator(cfg *middlewareConfig) Deduplicator {
	if cfg.dedupSet {
		return cfg.dedup
	}
	return NewMemoryDeduplicator(cfg.dedupTTL, cfg.dedupCapacity)
}
