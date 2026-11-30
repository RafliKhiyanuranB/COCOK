// Package job implements COCOK's Job strategy/registry, MapReduce over MPI,
// synthetic and MovieLens dataset loaders, sequential & parallel item-based
// collaborative filtering, and two-phase commit model publication.
package job

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/mpi"
)

// ModelStore abstracts distributed key-value storage (backed by Chord DHT in cluster mode,
// or an in-memory map in unit tests).
type ModelStore interface {
	Put(ctx context.Context, key string, value []byte, version uint64) error
	Get(ctx context.Context, key string) (value []byte, version uint64, found bool, err error)
	Delete(ctx context.Context, key string) error
}

// MemoryStore is an in-memory ModelStore for unit testing job logic independently of Chord.
type MemoryStore struct {
	mu   sync.RWMutex
	data map[string]memEntry
}

type memEntry struct {
	val []byte
	ver uint64
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{data: make(map[string]memEntry)}
}

func (m *MemoryStore) Put(_ context.Context, key string, value []byte, version uint64) error {
	cp := make([]byte, len(value))
	copy(cp, value)
	m.mu.Lock()
	m.data[key] = memEntry{val: cp, ver: version}
	m.mu.Unlock()
	return nil
}

func (m *MemoryStore) Get(_ context.Context, key string) ([]byte, uint64, bool, error) {
	m.mu.RLock()
	e, ok := m.data[key]
	m.mu.RUnlock()
	if !ok {
		return nil, 0, false, nil
	}
	cp := make([]byte, len(e.val))
	copy(cp, e.val)
	return cp, e.ver, true, nil
}

func (m *MemoryStore) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	delete(m.data, key)
	m.mu.Unlock()
	return nil
}

// Rating represents a single user-item interaction.
type Rating struct {
	UserID   string  `json:"u"`
	ItemID   string  `json:"i"`
	Rating   float64 `json:"r"`
	Title    string  `json:"t,omitempty"`
	Category string  `json:"c,omitempty"`
}

// Neighbor is a similar item and its cosine similarity score.
type Neighbor struct {
	ItemID     string  `json:"item_id"`
	Similarity float64 `json:"similarity"`
}

// ItemRecord is stored at `m:<version>:i:<item_id>`.
type ItemRecord struct {
	ItemID    string     `json:"item_id"`
	Title     string     `json:"title"`
	Category  string     `json:"category"`
	Neighbors []Neighbor `json:"neighbors"`
}

// UserRatingEntry is one rated item inside a user's profile.
type UserRatingEntry struct {
	ItemID string  `json:"item_id"`
	Rating float64 `json:"rating"`
}

// UserProfile is stored at `m:<version>:u:<user_id>`.
type UserProfile struct {
	UserID  string            `json:"user_id"`
	Cluster string            `json:"cluster,omitempty"`
	Ratings []UserRatingEntry `json:"ratings"`
}

// PopularItem is an item entry in `m:<version>:popular`.
type PopularItem struct {
	ItemID   string  `json:"item_id"`
	Title    string  `json:"title"`
	Category string  `json:"category"`
	Score    float64 `json:"score"`
	Count    int     `json:"count"`
}

// CurrentModelCommit is stored at `model:current`.
type CurrentModelCommit struct {
	Version          string `json:"version"`
	VersionNum       uint64 `json:"version_num"`
	CommittedAtUnix  int64  `json:"committed_at_unix"`
	TotalRatings     int64  `json:"total_ratings"`
	NumUsers         int    `json:"num_users"`
	NumItems         int    `json:"num_items"`
	TopK             int    `json:"top_k"`
	NumWorkers       int    `json:"num_workers"`
	PairsCompared    int64  `json:"pairs_compared"`
	CoRatedPairs     int64  `json:"co_rated_pairs"`
}

// TxDecision records 2PC prepare/commit/abort state at `tx:<version>:decision`.
type TxDecision struct {
	Version   string `json:"version"`
	State     string `json:"state"` // "PREPARED", "COMMITTED", "ABORTED"
	UpdatedAt int64  `json:"updated_at"`
	Reason    string `json:"reason,omitempty"`
}

// Key helpers implementing PRD 3.2 naming schema.
func KeyModelCurrent() string { return "model:current" }
func KeyUserProfile(version, userID string) string {
	return fmt.Sprintf("m:%s:u:%s", version, userID)
}
func KeyItemRecord(version, itemID string) string {
	return fmt.Sprintf("m:%s:i:%s", version, itemID)
}
func KeyPopular(version string) string {
	return fmt.Sprintf("m:%s:popular", version)
}
func KeyJobResult(jobID string) string {
	return fmt.Sprintf("job:%s:result", jobID)
}
func KeyTxDecision(version string) string {
	return fmt.Sprintf("tx:%s:decision", version)
}

func hashPartition(key string, p int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(p))
}

func hash64(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return h.Sum64()
}

// Job defines the Strategy interface for pluggable distributed job types (PRD 2.4).
type Job interface {
	Type() string
	Run(ctx context.Context, comm *mpi.Communicator, store ModelStore, params *cocokv1.TrainParams, version string, versionNum uint64, opts RunOptions) (*cocokv1.JobResult, error)
}

// RunOptions holds optional hooks for demos/tests (e.g., 2PC abort injection).
type RunOptions struct {
	AbortBeforeCommit bool
}

// Registry maps job type names to Job implementations.
type Registry struct {
	jobs map[string]Job
}

// NewRegistry creates a Registry pre-populated with built-in jobs.
func NewRegistry() *Registry {
	r := &Registry{jobs: make(map[string]Job)}
	r.Register(&TrainJob{})
	return r
}

func (r *Registry) Register(j Job) {
	r.jobs[j.Type()] = j
}

func (r *Registry) Get(jobType string) (Job, bool) {
	j, ok := r.jobs[jobType]
	return j, ok
}

// MarshalJSON is a small helper returning compact JSON bytes.
func MarshalJSON(v any) ([]byte, error) {
	return json.Marshal(v)
}

// UnmarshalJSON decodes JSON bytes into dst.
func UnmarshalJSON(data []byte, dst any) error {
	return json.Unmarshal(data, dst)
}

func nowUnixNano() int64 {
	return time.Now().UnixNano()
}
