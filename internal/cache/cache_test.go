package cache

import (
	"testing"
	"time"
)

func TestLRUStackProperty(t *testing.T) {
	// Stack Property: for any access sequence, Misses(C2) <= Misses(C1) whenever C2 >= C1.
	trace := []string{"a", "b", "c", "a", "d", "b", "e", "a", "b", "c", "d", "e", "c", "b", "a"}
	var prevMisses uint64 = ^uint64(0)
	for cap := 1; cap <= 6; cap++ {
		c := NewLRU[string, int](cap)
		for i, k := range trace {
			if _, ok := c.Get(k); !ok {
				c.Put(k, i, 0)
			}
		}
		_, misses, _ := c.Stats()
		if misses > prevMisses {
			t.Fatalf("Stack Property violated: cap=%d had %d misses > cap=%d had %d misses",
				cap, misses, cap-1, prevMisses)
		}
		prevMisses = misses
	}
}

func TestBlockCacheLeaseCallbackAndCheckOnUse(t *testing.T) {
	now := time.Unix(1000, 0)
	bc := NewBlockCache(16)
	bc.SetNowFunc(func() time.Time { return now })
	bc.SetMaxClockOffset(500 * time.Millisecond)

	bc.Put("model:current", []byte("v1"), 1, 10*time.Second)

	ent, state := bc.Lookup("model:current")
	if state != BlockLeaseValid || string(ent.Value) != "v1" {
		t.Fatalf("expected valid lease with v1, got state=%v", state)
	}

	// Advance 9.6s -> with 500ms skew margin, 9.5s effective lease has expired.
	now = now.Add(9600 * time.Millisecond)
	_, state = bc.Lookup("model:current")
	if state != BlockLeaseExpired {
		t.Fatalf("expected BlockLeaseExpired after skew-adjusted lease, got %v", state)
	}

	// Check-on-use renews lease if version still matches.
	if !bc.RenewLease("model:current", 1, 10*time.Second) {
		t.Fatal("expected RenewLease to succeed")
	}
	_, state = bc.Lookup("model:current")
	if state != BlockLeaseValid {
		t.Fatalf("expected valid lease after RenewLease, got %v", state)
	}

	// Invalidation callback removes entry immediately.
	bc.Invalidate("model:current")
	_, state = bc.Lookup("model:current")
	if state != BlockMiss {
		t.Fatalf("expected BlockMiss after callback invalidation, got %v", state)
	}
}
