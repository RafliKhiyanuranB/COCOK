// Package cache implements COCOK's two-tier caching layer:
//   - Generic LRU cache obeying the Stack Property (for L1 Edge Cache & L2 Block Cache)
//   - Lease-based Block Cache with callback invalidation, monotonic clock expiration,
//     clock-offset safety margin, and versioned check-on-use.
package cache

import (
	"container/list"
	"sync"
	"time"
)

// LRU is a thread-safe fixed-capacity Least Recently Used cache with optional TTL.
// Capacity updates or distinct capacities on the same access trace obey Belady/Mattson's
// Stack Property: increasing capacity never increases misses.
type LRU[K comparable, V any] struct {
	mu       sync.Mutex
	capacity int
	items    map[K]*list.Element
	order    *list.List // front = MRU, back = LRU
	nowFn    func() time.Time
	hits     uint64
	misses   uint64
}

type lruEntry[K comparable, V any] struct {
	key       K
	val       V
	expiresAt time.Time // zero means no TTL
}

// NewLRU creates an LRU cache with the specified positive capacity.
func NewLRU[K comparable, V any](capacity int) *LRU[K, V] {
	if capacity < 1 {
		capacity = 1
	}
	return &LRU[K, V]{
		capacity: capacity,
		items:    make(map[K]*list.Element, capacity),
		order:    list.New(),
		nowFn:    time.Now,
	}
}

// SetNowFunc overrides the clock function (primarily for deterministic testing).
func (c *LRU[K, V]) SetNowFunc(fn func() time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nowFn = fn
}

// Get fetches a key from the LRU cache. If present and not expired, it promotes
// the entry to MRU and returns (val, true).
func (c *LRU[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[key]
	if !ok {
		c.misses++
		var zero V
		return zero, false
	}
	ent := elem.Value.(*lruEntry[K, V])
	if !ent.expiresAt.IsZero() && c.nowFn().After(ent.expiresAt) {
		c.order.Remove(elem)
		delete(c.items, key)
		c.misses++
		var zero V
		return zero, false
	}
	c.order.MoveToFront(elem)
	c.hits++
	return ent.val, true
}

// Peek returns a cached entry without changing recency or hit/miss stats.
func (c *LRU[K, V]) Peek(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[key]
	if !ok {
		var zero V
		return zero, false
	}
	ent := elem.Value.(*lruEntry[K, V])
	if !ent.expiresAt.IsZero() && c.nowFn().After(ent.expiresAt) {
		var zero V
		return zero, false
	}
	return ent.val, true
}

// Put inserts or updates a key with an optional TTL (<= 0 means no TTL).
func (c *LRU[K, V]) Put(key K, val V, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var exp time.Time
	if ttl > 0 {
		exp = c.nowFn().Add(ttl)
	}
	if elem, ok := c.items[key]; ok {
		ent := elem.Value.(*lruEntry[K, V])
		ent.val = val
		ent.expiresAt = exp
		c.order.MoveToFront(elem)
		return
	}
	if c.order.Len() >= c.capacity {
		back := c.order.Back()
		if back != nil {
			evicted := back.Value.(*lruEntry[K, V])
			c.order.Remove(back)
			delete(c.items, evicted.key)
		}
	}
	ent := &lruEntry[K, V]{key: key, val: val, expiresAt: exp}
	elem := c.order.PushFront(ent)
	c.items[key] = elem
}

// Delete removes a key from the cache.
func (c *LRU[K, V]) Delete(key K) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[key]; ok {
		c.order.Remove(elem)
		delete(c.items, key)
	}
}

// Clear removes all entries from the cache.
func (c *LRU[K, V]) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items = make(map[K]*list.Element, c.capacity)
	c.order.Init()
}

// Stats returns (hits, misses, currentLen).
func (c *LRU[K, V]) Stats() (uint64, uint64, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses, c.order.Len()
}

// BlockEntry stores a cached Chord block together with its version and lease deadline.
type BlockEntry struct {
	Value        []byte
	Version      uint64
	LeaseExpires time.Time // uses Go's monotonic clock via time.Now().Add(...)
}

// BlockCache is the L2 DHT block cache with read leases, callback invalidation,
// clock-offset safety margin, and check-on-use support.
type BlockCache struct {
	mu              sync.Mutex
	lru             *LRU[string, *BlockEntry]
	maxClockSkew    time.Duration
	nowFn           func() time.Time
	invalidations   uint64
	checkOnUseCount uint64
}

// NewBlockCache creates an L2 block cache with given capacity.
func NewBlockCache(capacity int) *BlockCache {
	return &BlockCache{
		lru:   NewLRU[string, *BlockEntry](capacity),
		nowFn: time.Now,
	}
}

// SetMaxClockOffset configures the safety margin subtracted from lease durations
// to tolerate unsynchronized physical clocks across nodes (PRD 2.6).
func (b *BlockCache) SetMaxClockOffset(d time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if d < 0 {
		d = 0
	}
	b.maxClockSkew = d
}

// SetNowFunc overrides time source for deterministic testing.
func (b *BlockCache) SetNowFunc(fn func() time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nowFn = fn
	b.lru.SetNowFunc(fn)
}

// BlockState describes whether a cached block has an active lease or requires check-on-use.
type BlockState int

const (
	// BlockMiss means the key is absent from the L2 cache.
	BlockMiss BlockState = iota
	// BlockLeaseValid means the block is present and its read lease is still valid.
	BlockLeaseValid
	// BlockLeaseExpired means the block is present but lease expired -> check-on-use required.
	BlockLeaseExpired
)

// Lookup inspects the cache for key.
func (b *BlockCache) Lookup(key string) (*BlockEntry, BlockState) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ent, ok := b.lru.Get(key)
	if !ok || ent == nil {
		return nil, BlockMiss
	}
	if b.nowFn().Before(ent.LeaseExpires) {
		return ent, BlockLeaseValid
	}
	b.checkOnUseCount++
	return ent, BlockLeaseExpired
}

// Put stores a block with a lease duration, shrinking the effective local lease by
// maxClockSkew so it expires safely before or when the server's lease expires.
func (b *BlockCache) Put(key string, val []byte, version uint64, leaseTTL time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	effective := leaseTTL - b.maxClockSkew
	if effective < 0 {
		effective = 0
	}
	cp := make([]byte, len(val))
	copy(cp, val)
	ent := &BlockEntry{
		Value:        cp,
		Version:      version,
		LeaseExpires: b.nowFn().Add(effective),
	}
	// Store without hard LRU TTL so expired leases remain eligible for check-on-use!
	b.lru.Put(key, ent, 0)
}

// RenewLease refreshes the lease expiration for an existing versioned entry after check-on-use.
func (b *BlockCache) RenewLease(key string, version uint64, leaseTTL time.Duration) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	ent, ok := b.lru.Peek(key)
	if !ok || ent == nil || ent.Version != version {
		return false
	}
	effective := leaseTTL - b.maxClockSkew
	if effective < 0 {
		effective = 0
	}
	ent.LeaseExpires = b.nowFn().Add(effective)
	return true
}

// Invalidate handles an invalidation callback from the primary node.
func (b *BlockCache) Invalidate(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lru.Delete(key)
	b.invalidations++
}

// Stats returns cache metrics for verification & telemetry.
func (b *BlockCache) Stats() (hits, misses uint64, length int, invalidations, checkOnUse uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	h, m, l := b.lru.Stats()
	return h, m, l, b.invalidations, b.checkOnUseCount
}
