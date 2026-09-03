package middleware

import (
	"crypto/sha256"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMemoryDeduplicator_ReserveThenReleaseAllowsImmediateRetry(t *testing.T) {
	d := NewMemoryDeduplicator(time.Hour, 10)
	key := DeduplicationKey{Source: "https://example.com", ID: "evt-1"}

	if d.Reserve(key) != ReserveAcquired {
		t.Fatal("first Reserve should succeed for an unclaimed key")
	}
	if d.Reserve(key) != ReserveInFlight {
		t.Fatal("a second concurrent Reserve for the same in-flight key must report ReserveInFlight")
	}

	d.Release(key)

	if d.Reserve(key) != ReserveAcquired {
		t.Fatal("Reserve after Release should succeed immediately, without waiting for any TTL")
	}
}

func TestMemoryDeduplicator_CommitSuppressesDuplicateUntilTTLExpires(t *testing.T) {
	now := time.Date(2026, time.August, 3, 12, 0, 0, 0, time.UTC)
	clock := &fakeClock{now: now}
	d := NewMemoryDeduplicator(time.Minute, 10)
	d.now = clock.Now
	key := DeduplicationKey{Source: "https://example.com", ID: "evt-ttl"}

	if d.Reserve(key) != ReserveAcquired {
		t.Fatal("first Reserve should succeed")
	}
	d.Commit(key)

	if d.Reserve(key) != ReserveDuplicate {
		t.Fatal("Reserve immediately after Commit must report a duplicate: the key is within its TTL window")
	}

	// Exactly at the TTL boundary the entry is still valid (expiresAt is
	// exclusive of "now", matching a strict Before(expiresAt) comparison).
	clock.advance(59 * time.Second)
	if d.Reserve(key) != ReserveDuplicate {
		t.Fatal("Reserve one second before TTL expiry must still report a duplicate")
	}

	clock.advance(2 * time.Second)
	if d.Reserve(key) != ReserveAcquired {
		t.Fatal("Reserve after the TTL has elapsed should succeed again")
	}
}

// TestMemoryDeduplicator_RefusesReservationAtCapacityWithoutEvictingUnexpiredKeys
// proves finding CEB-046: once the committed set is full of unexpired keys,
// a new Reserve is refused with ReserveAtCapacity and no committed key is
// evicted, so a genuine duplicate can never slip through because an
// unrelated key needed room.
func TestMemoryDeduplicator_RefusesReservationAtCapacityWithoutEvictingUnexpiredKeys(t *testing.T) {
	d := NewMemoryDeduplicator(time.Hour, 2)
	keyA := DeduplicationKey{Source: "https://example.com", ID: "evt-a"}
	keyB := DeduplicationKey{Source: "https://example.com", ID: "evt-b"}
	keyC := DeduplicationKey{Source: "https://example.com", ID: "evt-c"}

	for _, key := range []DeduplicationKey{keyA, keyB} {
		if d.Reserve(key) != ReserveAcquired {
			t.Fatalf("Reserve(%v) should succeed", key)
		}
		d.Commit(key)
	}

	// The store is now full (2/2) of unexpired committed keys. A distinct,
	// never-seen key must be refused with ReserveAtCapacity rather than
	// evicting either committed entry.
	if got := d.Reserve(keyC); got != ReserveAtCapacity {
		t.Fatalf("Reserve(keyC) at capacity = %v, want ReserveAtCapacity", got)
	}

	// Neither committed key was evicted: both remain suppressed as duplicates.
	if d.Reserve(keyA) != ReserveDuplicate {
		t.Fatal("keyA must not have been evicted by capacity pressure")
	}
	if d.Reserve(keyB) != ReserveDuplicate {
		t.Fatal("keyB must not have been evicted by capacity pressure")
	}
}

// TestMemoryDeduplicator_InFlightReservationsCountTowardCapacity proves the
// store never over-commits: an in-flight reservation reserves a commit slot,
// so a second distinct key is refused while the first is still uncommitted,
// then admitted once the first is released.
func TestMemoryDeduplicator_InFlightReservationsCountTowardCapacity(t *testing.T) {
	d := NewMemoryDeduplicator(time.Hour, 1)
	keyA := DeduplicationKey{Source: "https://example.com", ID: "evt-a"}
	keyB := DeduplicationKey{Source: "https://example.com", ID: "evt-b"}

	if d.Reserve(keyA) != ReserveAcquired {
		t.Fatal("first Reserve should succeed")
	}
	if got := d.Reserve(keyB); got != ReserveAtCapacity {
		t.Fatalf("second distinct Reserve while one is in flight = %v, want ReserveAtCapacity", got)
	}

	d.Release(keyA)
	if d.Reserve(keyB) != ReserveAcquired {
		t.Fatal("Reserve(keyB) should succeed once the in-flight slot is released")
	}
}

// TestMemoryDeduplicator_ExpiryRecoversCapacity proves finding CEB-046's
// expiry-recovery half: a store full of committed keys admits a new
// reservation again once those keys' TTL has elapsed, because Reserve prunes
// expired entries before deciding it is at capacity. No unexpired key is
// ever evicted to achieve this.
func TestMemoryDeduplicator_ExpiryRecoversCapacity(t *testing.T) {
	now := time.Date(2026, time.August, 3, 12, 0, 0, 0, time.UTC)
	clock := &fakeClock{now: now}
	d := NewMemoryDeduplicator(time.Minute, 2)
	d.now = clock.Now

	keyA := DeduplicationKey{Source: "https://example.com", ID: "evt-a"}
	keyB := DeduplicationKey{Source: "https://example.com", ID: "evt-b"}
	keyC := DeduplicationKey{Source: "https://example.com", ID: "evt-c"}

	for _, key := range []DeduplicationKey{keyA, keyB} {
		if d.Reserve(key) != ReserveAcquired {
			t.Fatalf("Reserve(%v) should succeed", key)
		}
		d.Commit(key)
	}

	// Full and unexpired: refuse.
	if got := d.Reserve(keyC); got != ReserveAtCapacity {
		t.Fatalf("Reserve(keyC) before expiry = %v, want ReserveAtCapacity", got)
	}

	// Advance past the TTL so both committed entries are expired.
	clock.advance(61 * time.Second)
	if d.Reserve(keyC) != ReserveAcquired {
		t.Fatal("Reserve(keyC) should succeed once expired committed entries free capacity")
	}
	d.Commit(keyC)

	// keyA/keyB expired and were pruned; keyC now occupies one slot.
	if d.Reserve(keyA) != ReserveAcquired {
		t.Fatal("keyA should be reservable: its committed entry expired")
	}
}

func TestMemoryDeduplicator_CommitAndReleaseAreNoOpsForUnknownKeys(t *testing.T) {
	d := NewMemoryDeduplicator(time.Hour, 10)
	unknown := DeduplicationKey{Source: "https://example.com", ID: "never-reserved"}

	// Must not panic, and must not affect an unrelated key's reservation.
	d.Commit(unknown)
	d.Release(unknown)

	other := DeduplicationKey{Source: "https://example.com", ID: "other"}
	if d.Reserve(other) != ReserveAcquired {
		t.Fatal("an unrelated key must remain freely reservable")
	}
	d.Release(other)
}

func TestMemoryDeduplicator_DistinctSourcesWithSameIDAreIndependentKeys(t *testing.T) {
	d := NewMemoryDeduplicator(time.Hour, 10)
	first := DeduplicationKey{Source: "https://one.example.com", ID: "evt-1"}
	second := DeduplicationKey{Source: "https://two.example.com", ID: "evt-1"}

	if d.Reserve(first) != ReserveAcquired {
		t.Fatal("Reserve(first) should succeed")
	}
	if d.Reserve(second) != ReserveAcquired {
		t.Fatal("Reserve(second) should succeed: differing source makes this a distinct CE-012 key")
	}
}

func TestDeduplicationKeyDigestUsesLengthDelimitedSourceAndID(t *testing.T) {
	tests := []struct {
		name   string
		first  DeduplicationKey
		second DeduplicationKey
	}{
		{
			name:   "same concatenation different boundary",
			first:  DeduplicationKey{Source: "ab", ID: "c"},
			second: DeduplicationKey{Source: "a", ID: "bc"},
		},
		{
			name:   "empty source versus empty id",
			first:  DeduplicationKey{Source: "", ID: "abc"},
			second: DeduplicationKey{Source: "abc", ID: ""},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if digestDeduplicationKey(tt.first) == digestDeduplicationKey(tt.second) {
				t.Fatalf("distinct semantic keys %#v and %#v produced the same digest", tt.first, tt.second)
			}
			if digestDeduplicationKey(tt.first) != digestDeduplicationKey(tt.first) {
				t.Fatal("the same semantic key must always produce the same digest")
			}
		})
	}
}

func TestMemoryDeduplicator_DecodedBinaryValuesShareCanonicalDigest(t *testing.T) {
	source, err := decodeBinaryAttributeValue("https://example.com/%73vc")
	if err != nil {
		t.Fatalf("decode source: %v", err)
	}
	id, err := decodeBinaryAttributeValue("evt-%65q")
	if err != nil {
		t.Fatalf("decode id: %v", err)
	}

	d := NewMemoryDeduplicator(time.Hour, 10)
	plain := DeduplicationKey{Source: "https://example.com/svc", ID: "evt-eq"}
	decoded := DeduplicationKey{Source: source, ID: id}
	if d.Reserve(plain) != ReserveAcquired {
		t.Fatal("plain canonical key should be reservable")
	}
	d.Commit(plain)
	if got := d.Reserve(decoded); got != ReserveDuplicate {
		t.Fatalf("Reserve(decoded canonical equivalent) = %v, want ReserveDuplicate", got)
	}
}

func TestMemoryDeduplicator_HugeSourceAndIDRetainOnlyFixedSizeDigests(t *testing.T) {
	d := NewMemoryDeduplicator(time.Hour, 10)
	key := DeduplicationKey{
		Source: "https://example.com/" + strings.Repeat("s", 1<<20),
		ID:     strings.Repeat("i", 1<<20),
	}

	if d.Reserve(key) != ReserveAcquired {
		t.Fatal("huge semantic key should be reservable")
	}
	d.Commit(key)
	if got := d.Reserve(key); got != ReserveDuplicate {
		t.Fatalf("Reserve(huge committed key) = %v, want ReserveDuplicate", got)
	}

	digestType := reflect.TypeOf(deduplicationKeyDigest{})
	if digestType.Kind() != reflect.Array || digestType.Len() != sha256.Size || digestType.Size() != sha256.Size {
		t.Fatalf("digest type = %v (%d bytes), want [%d]byte", digestType, digestType.Size(), sha256.Size)
	}
	if got := reflect.TypeOf(d.reserved).Key(); got != digestType {
		t.Fatalf("reserved map key type = %v, want %v", got, digestType)
	}
	if got := reflect.TypeOf(d.committed).Key(); got != digestType {
		t.Fatalf("committed map key type = %v, want %v", got, digestType)
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.reserved) != 0 || len(d.committed) != 1 || d.committedOrder.Len() != 1 {
		t.Fatalf("store shape after commit: reserved=%d committed=%d order=%d, want 0/1/1", len(d.reserved), len(d.committed), d.committedOrder.Len())
	}
	entry, ok := d.committedOrder.Front().Value.(*committedEntry)
	if !ok {
		t.Fatalf("committed list value type = %T, want *committedEntry", d.committedOrder.Front().Value)
	}
	entryType := reflect.TypeOf(*entry)
	for i := 0; i < entryType.NumField(); i++ {
		if entryType.Field(i).Type.Kind() == reflect.String {
			t.Fatalf("committedEntry field %q retains a raw string", entryType.Field(i).Name)
		}
	}
}

func TestNewMemoryDeduplicator_NonPositiveValuesFallBackToDefaults(t *testing.T) {
	d := NewMemoryDeduplicator(0, 0)
	if d.ttl != DefaultDeduplicationTTL {
		t.Errorf("ttl = %v, want DefaultDeduplicationTTL", d.ttl)
	}
	if d.capacity != DefaultDeduplicationCapacity {
		t.Errorf("capacity = %d, want DefaultDeduplicationCapacity", d.capacity)
	}

	negative := NewMemoryDeduplicator(-time.Second, -5)
	if negative.ttl != DefaultDeduplicationTTL {
		t.Errorf("ttl = %v, want DefaultDeduplicationTTL", negative.ttl)
	}
	if negative.capacity != DefaultDeduplicationCapacity {
		t.Errorf("capacity = %d, want DefaultDeduplicationCapacity", negative.capacity)
	}
}

func TestMemoryDeduplicator_DefaultsFitTransportRetryWindow(t *testing.T) {
	if DefaultDeduplicationTTL != 5*time.Minute {
		t.Errorf("DefaultDeduplicationTTL = %v, want 5m transport retry window", DefaultDeduplicationTTL)
	}
	if DefaultDeduplicationCapacity != 100_000 {
		t.Errorf("DefaultDeduplicationCapacity = %d, want 100000 bounded entries", DefaultDeduplicationCapacity)
	}

	store := NewMemoryDeduplicator(0, 0)
	if store.ttl != DefaultDeduplicationTTL || store.capacity != DefaultDeduplicationCapacity {
		t.Errorf(
			"default store = ttl %v/capacity %d, want %v/%d",
			store.ttl,
			store.capacity,
			DefaultDeduplicationTTL,
			DefaultDeduplicationCapacity,
		)
	}
}

func TestDeduplicationOptionsConfigureDefaultStoreDurationAndCapacity(t *testing.T) {
	cfg := newMiddlewareConfig()
	WithDeduplicationTTL(90 * time.Second)(cfg)
	WithDeduplicationCapacity(321)(cfg)

	store, ok := resolveDeduplicator(cfg).(*MemoryDeduplicator)
	if !ok {
		t.Fatalf("resolved default store = %T, want *MemoryDeduplicator", resolveDeduplicator(cfg))
	}
	if store.ttl != 90*time.Second {
		t.Errorf("configured ttl = %v, want 90s", store.ttl)
	}
	if store.capacity != 321 {
		t.Errorf("configured capacity = %d, want 321", store.capacity)
	}
}

func TestIsSuccessfulEnqueueStatus(t *testing.T) {
	tests := []struct {
		status int
		want   bool
	}{
		{status: 200, want: true},
		{status: 201, want: true},
		{status: 299, want: true},
		{status: 199, want: false},
		{status: 300, want: false},
		{status: 400, want: false},
		{status: 500, want: false},
	}
	for _, tt := range tests {
		if got := isSuccessfulEnqueueStatus(tt.status); got != tt.want {
			t.Errorf("isSuccessfulEnqueueStatus(%d) = %v, want %v", tt.status, got, tt.want)
		}
	}
}

// TestMemoryDeduplicator_ConcurrentReserveHasExactlyOneWinner races many
// goroutines reserving the same key simultaneously and asserts atomicity:
// concurrent duplicates must never both be allowed to enqueue (CE-012, spec
// § 8.4). Run with -race.
func TestMemoryDeduplicator_ConcurrentReserveHasExactlyOneWinner(t *testing.T) {
	d := NewMemoryDeduplicator(time.Hour, 100)
	key := DeduplicationKey{Source: "https://example.com", ID: "evt-race"}

	const goroutines = 200
	var wg sync.WaitGroup
	var successes int64
	var inFlight int64
	start := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			switch d.Reserve(key) {
			case ReserveAcquired:
				atomic.AddInt64(&successes, 1)
			case ReserveInFlight:
				atomic.AddInt64(&inFlight, 1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if successes != 1 {
		t.Fatalf("concurrent Reserve successes = %d, want exactly 1", successes)
	}
	if inFlight != goroutines-1 {
		t.Fatalf("concurrent Reserve in-flight results = %d, want %d", inFlight, goroutines-1)
	}
}

// TestMemoryDeduplicator_ConcurrentDistinctKeysAllSucceed races many
// goroutines each reserving a distinct key simultaneously and asserts that
// unrelated keys never contend with each other. Run with -race.
func TestMemoryDeduplicator_ConcurrentDistinctKeysAllSucceed(t *testing.T) {
	d := NewMemoryDeduplicator(time.Hour, 1000)

	const goroutines = 200
	var wg sync.WaitGroup
	var successes int64
	start := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			key := DeduplicationKey{Source: "https://example.com", ID: intToID(i)}
			if d.Reserve(key) == ReserveAcquired {
				atomic.AddInt64(&successes, 1)
				d.Commit(key)
			}
		}()
	}
	close(start)
	wg.Wait()

	if successes != goroutines {
		t.Fatalf("concurrent Reserve successes for distinct keys = %d, want %d", successes, goroutines)
	}
}

// TestMemoryDeduplicator_ConcurrentReserveCommitReleaseCycle exercises the
// full Reserve/Commit/Release life cycle from many goroutines against a
// small, shared set of keys with a bounded capacity, so races and the
// -race detector can surface any unsynchronized access to internal state.
func TestMemoryDeduplicator_ConcurrentReserveCommitReleaseCycle(t *testing.T) {
	d := NewMemoryDeduplicator(time.Millisecond, 4)

	const goroutines = 64
	const keys = 8
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			key := DeduplicationKey{Source: "https://example.com", ID: intToID(i % keys)}
			if d.Reserve(key) == ReserveAcquired {
				if i%2 == 0 {
					d.Commit(key)
				} else {
					d.Release(key)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	// No assertion beyond "the race detector found nothing": this test
	// exists to exercise concurrent Reserve/Commit/Release against shared
	// map/list state under -race.
}

// TestMemoryDeduplicator_ConcurrentReserveNeverExceedsCapacity races many
// goroutines each reserving and committing a distinct key against a store
// whose capacity is far smaller than the number of goroutines. It asserts
// finding CEB-046 holds under concurrency: the committed set never exceeds
// capacity, every acquired reservation reaches downstream at most once, and
// no committed (thus successfully suppressing) key is ever silently evicted.
// Run with -race.
func TestMemoryDeduplicator_ConcurrentReserveNeverExceedsCapacity(t *testing.T) {
	const capacity = 8
	const goroutines = 256
	d := NewMemoryDeduplicator(time.Hour, capacity)

	var wg sync.WaitGroup
	var acquired int64
	committed := make([]DeduplicationKey, 0, capacity)
	var committedMu sync.Mutex
	start := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			key := DeduplicationKey{Source: "https://example.com", ID: intToID(i)}
			switch d.Reserve(key) {
			case ReserveAcquired:
				atomic.AddInt64(&acquired, 1)
				d.Commit(key)
				committedMu.Lock()
				committed = append(committed, key)
				committedMu.Unlock()
			case ReserveDuplicate:
				t.Errorf("distinct key %v must never report ReserveDuplicate", key)
			case ReserveAtCapacity:
				// Expected once the store is full: nothing was claimed.
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if acquired > capacity {
		t.Fatalf("acquired reservations = %d, must never exceed capacity %d", acquired, capacity)
	}

	d.mu.Lock()
	liveCommitted := len(d.committed)
	d.mu.Unlock()
	if liveCommitted > capacity {
		t.Fatalf("committed set size = %d, must never exceed capacity %d", liveCommitted, capacity)
	}

	// Every committed key must still be suppressed: none was evicted.
	for _, key := range committed {
		if got := d.Reserve(key); got != ReserveDuplicate {
			t.Fatalf("committed key %v Reserve = %v, want ReserveDuplicate (must not be evicted)", key, got)
		}
	}
}

func intToID(i int) string {
	return "evt-" + strconv.Itoa(i)
}

// fakeClock provides an injectable, manually-advanced clock for
// MemoryDeduplicator TTL tests, avoiding real time.Sleep-based flakiness.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}
