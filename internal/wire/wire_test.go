package wire

import (
	"testing"
)

func TestFloat64RoundTrip(t *testing.T) {
	in := []float64{-123.456, 0, 1.0, 3.141592653589793, 1e18}
	enc := EncodeFloat64s(in)
	if len(enc) != len(in)*8 {
		t.Fatalf("expected %d bytes, got %d", len(in)*8, len(enc))
	}
	dec, err := DecodeFloat64s(enc)
	if err != nil {
		t.Fatalf("DecodeFloat64s error: %v", err)
	}
	for i := range in {
		if dec[i] != in[i] {
			t.Fatalf("idx %d: got %v, want %v", i, dec[i], in[i])
		}
	}
}

func TestInt32Int64TwoComplementRoundTrip(t *testing.T) {
	i32 := []int32{-2147483648, -1, 0, 42, 2147483647}
	dec32, err := DecodeInt32s(EncodeInt32s(i32))
	if err != nil {
		t.Fatalf("DecodeInt32s: %v", err)
	}
	for i := range i32 {
		if dec32[i] != i32[i] {
			t.Fatalf("int32 idx %d: got %d, want %d", i, dec32[i], i32[i])
		}
	}

	i64 := []int64{-9223372036854775808, -99, 0, 9999999999, 9223372036854775807}
	dec64, err := DecodeInt64s(EncodeInt64s(i64))
	if err != nil {
		t.Fatalf("DecodeInt64s: %v", err)
	}
	for i := range i64 {
		if dec64[i] != i64[i] {
			t.Fatalf("int64 idx %d: got %d, want %d", i, dec64[i], i64[i])
		}
	}
}

func TestCRC32C(t *testing.T) {
	data := []byte("cocok-distributed-recommendation")
	sum := ChecksumCRC32C(data)
	if err := VerifyCRC32C(data, sum); err != nil {
		t.Fatalf("unexpected verify error: %v", err)
	}
	corrupted := append([]byte(nil), data...)
	corrupted[0] ^= 0xff
	if err := VerifyCRC32C(corrupted, sum); err != ErrCorruptPayload {
		t.Fatalf("expected ErrCorruptPayload, got %v", err)
	}
}
