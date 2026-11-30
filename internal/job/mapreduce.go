package job

import (
	"context"
	"encoding/json"
	"sort"

	"github.com/cocok/cocok/internal/mpi"
)

// KVPair represents an intermediate MapReduce key-value pair.
type KVPair[V any] struct {
	Key string `json:"k"`
	Val V      `json:"v"`
}

// MapReduce executes a full distributed Map -> Hash-Partitioned Shuffle (MPI Alltoall) -> Reduce
// pipeline over an MPI Communicator (PRD 7.1, FR-10).
func MapReduce[In any, V any, Out any](
	ctx context.Context,
	comm *mpi.Communicator,
	allInputs []In,
	mapFn func(item In) []KVPair[V],
	reduceFn func(key string, values []V) Out,
) (map[string]Out, error) {
	P := comm.Size()
	rank := comm.Rank()

	// 1. Scatter input splits from rank 0
	var chunks [][]byte
	if rank == 0 {
		splits := make([][]In, P)
		for i, item := range allInputs {
			splits[i%P] = append(splits[i%P], item)
		}
		chunks = make([][]byte, P)
		for r := 0; r < P; r++ {
			b, err := json.Marshal(splits[r])
			if err != nil {
				return nil, err
			}
			chunks[r] = b
		}
	}
	localRaw, err := comm.Scatter(ctx, 0, chunks)
	if err != nil {
		return nil, err
	}
	var localInputs []In
	if len(localRaw) > 0 {
		if err := json.Unmarshal(localRaw, &localInputs); err != nil {
			return nil, err
		}
	}

	// 2. Map phase -> partition by hash(key) % P
	buckets := make([][]KVPair[V], P)
	for _, in := range localInputs {
		for _, kv := range mapFn(in) {
			part := hashPartition(kv.Key, P)
			buckets[part] = append(buckets[part], kv)
		}
	}

	// 3. Shuffle via MPI Alltoall (built over Isend/Irecv)
	sendChunks := make([][]byte, P)
	for r := 0; r < P; r++ {
		b, err := json.Marshal(buckets[r])
		if err != nil {
			return nil, err
		}
		sendChunks[r] = b
	}
	recvChunks, err := comm.Alltoall(ctx, sendChunks)
	if err != nil {
		return nil, err
	}

	// 4. Group by key & Reduce locally
	grouped := make(map[string][]V)
	for _, raw := range recvChunks {
		if len(raw) == 0 {
			continue
		}
		var kvs []KVPair[V]
		if err := json.Unmarshal(raw, &kvs); err != nil {
			return nil, err
		}
		for _, kv := range kvs {
			grouped[kv.Key] = append(grouped[kv.Key], kv.Val)
		}
	}

	keys := make([]string, 0, len(grouped))
	for k := range grouped {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	reduced := make(map[string]Out, len(keys))
	for _, k := range keys {
		reduced[k] = reduceFn(k, grouped[k])
	}
	return reduced, nil
}
