package sync

import (
	"math"
	"testing"
)

func TestLamportClockOrdering(t *testing.T) {
	var a, b LamportClock
	t1 := a.Tick()
	t2 := b.Witness(t1)
	if t2 <= t1 {
		t.Fatalf("expected b timestamp (%d) > a timestamp (%d)", t2, t1)
	}
	t3 := a.Witness(t2)
	if t3 <= t2 {
		t.Fatalf("expected a timestamp (%d) > b timestamp (%d)", t3, t2)
	}
}

func TestVectorClockCausalityAndConcurrency(t *testing.T) {
	va := NewVectorClock("A")
	vb := NewVectorClock("B")

	sa1 := va.Tick() // A:1
	sb1 := vb.Tick() // B:1
	if got := CompareVectorClocks(sa1, sb1); got != Concurrent {
		t.Fatalf("expected concurrent, got %v", got)
	}

	sb2 := vb.Witness(sa1) // A:1, B:2
	if got := CompareVectorClocks(sa1, sb2); got != Before {
		t.Fatalf("expected Before, got %v", got)
	}

	encoded := FormatVectorClock(sb2)
	decoded := ParseVectorClock(encoded)
	if got := CompareVectorClocks(sb2, decoded); got != Equal {
		t.Fatalf("round-trip mismatch: got %v", got)
	}
}

func TestEstimateRTTAndOffsetWithArtificiallySkewedClock(t *testing.T) {
	// Master clock is +250 ms ahead of worker clock.
	// True one-way network latency is 5 ms (so RTT = 10 ms), master processing = 2 ms.
	const ms = int64(1_000_000)
	trueStart := int64(1_000_000) * ms
	skew := 250 * ms

	t1 := trueStart                      // worker local
	t2 := trueStart + 5*ms + skew        // master local
	t3 := trueStart + 7*ms + skew        // master local
	t4 := trueStart + 12*ms              // worker local

	rttMs, offsetMs := EstimateRTTAndOffset(t1, t2, t3, t4)
	if math.Abs(rttMs-10.0) > 1e-6 {
		t.Fatalf("expected RTT 10.0 ms, got %f ms", rttMs)
	}
	if math.Abs(offsetMs-250.0) > 1e-6 {
		t.Fatalf("expected offset 250.0 ms, got %f ms", offsetMs)
	}
}
