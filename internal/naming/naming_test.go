package naming

import "testing"

func TestChordIntervalAndHash(t *testing.T) {
	id := HashKey("m:1:u:42", 4)
	if id >= 16 {
		t.Fatalf("expected 4-bit ID < 16, got %d", id)
	}
	if !InHalfOpenInterval(1, 14, 3, 4) {
		t.Fatal("expected 1 in (14, 3] mod 16")
	}
	if InHalfOpenInterval(14, 14, 3, 4) {
		t.Fatal("14 should not be in (14, 3]")
	}
	if !InHalfOpenInterval(3, 14, 3, 4) {
		t.Fatal("3 should be in (14, 3]")
	}
}

func TestLinearMatcherAttributes(t *testing.T) {
	candidates := []Candidate{
		{ID: "w1", Attributes: map[string]string{"os": "linux", "memory_gb": "16", "cpu_cores": "8", "zone": "lab-a"}},
		{ID: "w2", Attributes: map[string]string{"os": "windows", "memory_gb": "8", "cpu_cores": "4", "zone": "lab-b"}},
		{ID: "w3", Attributes: map[string]string{"os": "linux", "memory_gb": "4", "cpu_cores": "2", "zone": "lab-a"}},
	}

	m := LinearMatcher{}
	got, err := m.Match(candidates, []string{"os=linux", "memory_gb>=8", "zone=lab-a"})
	if err != nil {
		t.Fatalf("Match error: %v", err)
	}
	if len(got) != 1 || got[0].ID != "w1" {
		t.Fatalf("expected [w1], got %+v", got)
	}
}
