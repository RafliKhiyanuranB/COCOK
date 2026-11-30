// Package wire provides architecture-independent explicit little-endian
// encoding/decoding for bulk numeric arrays and CRC32C end-to-end integrity checks.
package wire

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
)

var (
	// ErrCorruptPayload is returned when CRC32C verification fails.
	ErrCorruptPayload = errors.New("wire: CRC32C checksum mismatch")
	// ErrInvalidLength is returned when a byte buffer length is not aligned to element size.
	ErrInvalidLength = errors.New("wire: invalid byte length for numeric array")
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// ChecksumCRC32C computes the CRC32C (Castagnoli) checksum of data.
func ChecksumCRC32C(data []byte) uint32 {
	return crc32.Checksum(data, castagnoliTable)
}

// VerifyCRC32C verifies that data matches the expected CRC32C checksum.
func VerifyCRC32C(data []byte, expected uint32) error {
	if ChecksumCRC32C(data) != expected {
		return ErrCorruptPayload
	}
	return nil
}

// EncodeFloat64s encodes a float64 slice in explicit IEEE 754 little-endian format.
func EncodeFloat64s(vals []float64) []byte {
	buf := make([]byte, len(vals)*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(buf[i*8:(i+1)*8], math.Float64bits(v))
	}
	return buf
}

// DecodeFloat64s decodes an explicit IEEE 754 little-endian byte slice into float64s.
func DecodeFloat64s(buf []byte) ([]float64, error) {
	if len(buf)%8 != 0 {
		return nil, ErrInvalidLength
	}
	vals := make([]float64, len(buf)/8)
	for i := range vals {
		vals[i] = math.Float64frombits(binary.LittleEndian.Uint64(buf[i*8 : (i+1)*8]))
	}
	return vals, nil
}

// EncodeInt32s encodes an int32 slice in explicit two's complement little-endian format.
func EncodeInt32s(vals []int32) []byte {
	buf := make([]byte, len(vals)*4)
	for i, v := range vals {
		binary.LittleEndian.PutUint32(buf[i*4:(i+1)*4], uint32(v))
	}
	return buf
}

// DecodeInt32s decodes an explicit two's complement little-endian byte slice into int32s.
func DecodeInt32s(buf []byte) ([]int32, error) {
	if len(buf)%4 != 0 {
		return nil, ErrInvalidLength
	}
	vals := make([]int32, len(buf)/4)
	for i := range vals {
		vals[i] = int32(binary.LittleEndian.Uint32(buf[i*4 : (i+1)*4]))
	}
	return vals, nil
}

// EncodeInt64s encodes an int64 slice in explicit two's complement little-endian format.
func EncodeInt64s(vals []int64) []byte {
	buf := make([]byte, len(vals)*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(buf[i*8:(i+1)*8], uint64(v))
	}
	return buf
}

// DecodeInt64s decodes an explicit two's complement little-endian byte slice into int64s.
func DecodeInt64s(buf []byte) ([]int64, error) {
	if len(buf)%8 != 0 {
		return nil, ErrInvalidLength
	}
	vals := make([]int64, len(buf)/8)
	for i := range vals {
		vals[i] = int64(binary.LittleEndian.Uint64(buf[i*8 : (i+1)*8]))
	}
	return vals, nil
}
