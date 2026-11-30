// Package sync provides logical clocks (Lamport and Vector clocks) and
// physical clock synchronization estimators (Cristian / NTP 4-timestamp RTT & offset).
package sync

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// LamportClock implements a thread-safe scalar Lamport logical clock.
type LamportClock struct {
	val atomic.Uint64
}

// Tick increments the clock for a local or send event and returns the new timestamp.
func (c *LamportClock) Tick() uint64 {
	return c.val.Add(1)
}

// Witness merges a received remote timestamp according to Lamport's rule:
// L = max(L, received) + 1.
func (c *LamportClock) Witness(remote uint64) uint64 {
	for {
		cur := c.val.Load()
		next := cur
		if remote > next {
			next = remote
		}
		next++
		if c.val.CompareAndSwap(cur, next) {
			return next
		}
	}
}

// Now returns the current clock value without advancing it.
func (c *LamportClock) Now() uint64 {
	return c.val.Load()
}

// VectorClock implements a thread-safe vector clock keyed by node ID.
type VectorClock struct {
	mu     sync.Mutex
	nodeID string
	clock  map[string]uint64
}

// NewVectorClock creates a vector clock owned by nodeID.
func NewVectorClock(nodeID string) *VectorClock {
	return &VectorClock{
		nodeID: nodeID,
		clock:  map[string]uint64{nodeID: 0},
	}
}

// Tick increments this node's own entry and returns a snapshot copy.
func (vc *VectorClock) Tick() map[string]uint64 {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	vc.clock[vc.nodeID]++
	return vc.snapshotLocked()
}

// Witness merges a remote vector clock (element-wise max) and increments this node's entry.
func (vc *VectorClock) Witness(remote map[string]uint64) map[string]uint64 {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	for k, v := range remote {
		if v > vc.clock[k] {
			vc.clock[k] = v
		}
	}
	vc.clock[vc.nodeID]++
	return vc.snapshotLocked()
}

// Snapshot returns a copy of the vector clock.
func (vc *VectorClock) Snapshot() map[string]uint64 {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	return vc.snapshotLocked()
}

func (vc *VectorClock) snapshotLocked() map[string]uint64 {
	out := make(map[string]uint64, len(vc.clock))
	for k, v := range vc.clock {
		out[k] = v
	}
	return out
}

// FormatVectorClock serializes a vector clock deterministically for RPC metadata / logs.
func FormatVectorClock(vc map[string]uint64) string {
	if len(vc) == 0 {
		return ""
	}
	keys := make([]string, 0, len(vc))
	for k := range vc {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(strconv.FormatUint(vc[k], 10))
	}
	return b.String()
}

// ParseVectorClock parses a serialized vector clock string.
func ParseVectorClock(s string) map[string]uint64 {
	out := make(map[string]uint64)
	if strings.TrimSpace(s) == "" {
		return out
	}
	for _, part := range strings.Split(s, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 || kv[0] == "" {
			continue
		}
		v, err := strconv.ParseUint(kv[1], 10, 64)
		if err != nil {
			continue
		}
		out[kv[0]] = v
	}
	return out
}

// CompareResult represents causal ordering between two vector clocks.
type CompareResult int

const (
	// Equal means both vector clocks represent the exact same state.
	Equal CompareResult = iota
	// Before means a -> b (a happened before b).
	Before
	// After means b -> a (a happened after b).
	After
	// Concurrent means a || b (neither causally precedes the other).
	Concurrent
)

func (r CompareResult) String() string {
	switch r {
	case Equal:
		return "equal"
	case Before:
		return "before"
	case After:
		return "after"
	case Concurrent:
		return "concurrent"
	default:
		return fmt.Sprintf("unknown(%d)", r)
	}
}

// CompareVectorClocks determines causal order between vector clocks a and b.
func CompareVectorClocks(a, b map[string]uint64) CompareResult {
	less := false
	greater := false
	seen := make(map[string]struct{}, len(a)+len(b))
	for k := range a {
		seen[k] = struct{}{}
	}
	for k := range b {
		seen[k] = struct{}{}
	}
	for k := range seen {
		av := a[k]
		bv := b[k]
		if av < bv {
			less = true
		} else if av > bv {
			greater = true
		}
	}
	switch {
	case !less && !greater:
		return Equal
	case less && !greater:
		return Before
	case !less && greater:
		return After
	default:
		return Concurrent
	}
}

// EstimateRTTAndOffset computes NTP/Cristian 4-timestamp round-trip time and clock offset.
// t1: worker send, t2: master receive, t3: master send, t4: worker receive (all Unix nanoseconds).
// offset = ((t2 - t1) + (t3 - t4)) / 2  (positive means master clock is ahead of worker clock).
// rtt    = (t4 - t1) - (t3 - t2), clamped to >= 0.
func EstimateRTTAndOffset(t1, t2, t3, t4 int64) (rttMs float64, offsetMs float64) {
	rttNs := (t4 - t1) - (t3 - t2)
	if rttNs < 0 {
		rttNs = 0
	}
	offsetNs := float64((t2-t1)+(t3-t4)) / 2.0
	return float64(rttNs) / 1e6, offsetNs / 1e6
}
