// Package naming implements COCOK's three naming paradigms:
//   - Structured (REST paths and gRPC method namespaces)
//   - Flat (32-bit Chord identifiers via truncated SHA-1, with configurable bit-width m)
//   - Attribute-based (worker attribute predicates such as memory_gb>=8 or os=linux)
package naming

import (
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// HashKey computes a flat identifier in [0, 2^m) using the first 4 bytes of SHA-1.
// Default m is 32; smaller values (e.g. m=4) support textbook Chord tests.
func HashKey(key string, m uint8) uint32 {
	if m == 0 || m > 32 {
		m = 32
	}
	sum := sha1.Sum([]byte(key))
	raw := binary.BigEndian.Uint32(sum[:4])
	if m == 32 {
		return raw
	}
	mask := uint32((uint64(1) << m) - 1)
	return raw & mask
}

// RingSize returns 2^m as uint64.
func RingSize(m uint8) uint64 {
	if m == 0 || m > 32 {
		m = 32
	}
	return uint64(1) << m
}

// InHalfOpenInterval checks whether x is in (a, b] on the circular ring of 2^m IDs.
func InHalfOpenInterval(x, a, b uint32, m uint8) bool {
	if m < 32 && m > 0 {
		mask := uint32((uint64(1) << m) - 1)
		x &= mask
		a &= mask
		b &= mask
	}
	if a < b {
		return x > a && x <= b
	}
	if a > b {
		return x > a || x <= b
	}
	// a == b spans the full circle
	return true
}

// InOpenInterval checks whether x is in (a, b) on the circular ring of 2^m IDs.
func InOpenInterval(x, a, b uint32, m uint8) bool {
	if m < 32 && m > 0 {
		mask := uint32((uint64(1) << m) - 1)
		x &= mask
		a &= mask
		b &= mask
	}
	if a < b {
		return x > a && x < b
	}
	if a > b {
		return x > a || x < b
	}
	return x != a
}

// Predicate represents a parsed attribute requirement such as "memory_gb>=8" or "os=linux".
type Predicate struct {
	Key string
	Op  string
	Val string
}

// ErrInvalidPredicate indicates a malformed attribute predicate string.
var ErrInvalidPredicate = errors.New("naming: invalid attribute predicate")

// ParsePredicate parses strings of the form key<op>value where op is one of >=, <=, !=, =, >, <.
func ParsePredicate(expr string) (Predicate, error) {
	expr = strings.TrimSpace(expr)
	for _, op := range []string{">=", "<=", "!=", "=", ">", "<"} {
		if idx := strings.Index(expr, op); idx > 0 {
			k := strings.TrimSpace(expr[:idx])
			v := strings.TrimSpace(expr[idx+len(op):])
			if k == "" || v == "" {
				return Predicate{}, fmt.Errorf("%w: %q", ErrInvalidPredicate, expr)
			}
			return Predicate{Key: k, Op: op, Val: v}, nil
		}
	}
	return Predicate{}, fmt.Errorf("%w: %q", ErrInvalidPredicate, expr)
}

// Matches checks whether a worker's attributes satisfy the predicate.
func (p Predicate) Matches(attrs map[string]string) bool {
	actual, ok := attrs[p.Key]
	if !ok {
		return false
	}
	actualNum, errA := strconv.ParseFloat(actual, 64)
	targetNum, errT := strconv.ParseFloat(p.Val, 64)
	bothNumeric := errA == nil && errT == nil

	switch p.Op {
	case "=":
		if bothNumeric {
			return actualNum == targetNum
		}
		return actual == p.Val
	case "!=":
		if bothNumeric {
			return actualNum != targetNum
		}
		return actual != p.Val
	case ">=":
		return bothNumeric && actualNum >= targetNum
	case "<=":
		return bothNumeric && actualNum <= targetNum
	case ">":
		return bothNumeric && actualNum > targetNum
	case "<":
		return bothNumeric && actualNum < targetNum
	default:
		return false
	}
}

// Candidate represents an addressable worker with attribute metadata.
type Candidate struct {
	ID         string
	Attributes map[string]string
}

// Matcher abstracts attribute-based worker selection so a linear scan can later
// be replaced by an AVTree index without changing callers (PRD 3.3).
type Matcher interface {
	Match(candidates []Candidate, requirements []string) ([]Candidate, error)
}

// LinearMatcher performs a linear scan over candidates (sufficient for small N).
type LinearMatcher struct{}

// Match returns all candidates satisfying every requirement predicate.
func (LinearMatcher) Match(candidates []Candidate, requirements []string) ([]Candidate, error) {
	preds := make([]Predicate, 0, len(requirements))
	for _, req := range requirements {
		p, err := ParsePredicate(req)
		if err != nil {
			return nil, err
		}
		preds = append(preds, p)
	}
	out := make([]Candidate, 0, len(candidates))
	for _, c := range candidates {
		matched := true
		for _, p := range preds {
			if !p.Matches(c.Attributes) {
				matched = false
				break
			}
		}
		if matched {
			out = append(out, c)
		}
	}
	return out, nil
}
