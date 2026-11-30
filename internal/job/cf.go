package job

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/mpi"
)

// ItemVector holds a sparse, user-sorted vector of ratings for one item.
type ItemVector struct {
	ItemID    string        `json:"id"`
	Title     string        `json:"t"`
	Category  string        `json:"c"`
	Norm      float64       `json:"n"`
	RatingSum float64       `json:"s"`
	Count     int           `json:"cnt"`
	Entries   []VectorEntry `json:"e"`
}

// VectorEntry stores a single rating indexed by (hash64(UserID), UserID) for fast exact merge.
type VectorEntry struct {
	UserHash uint64  `json:"h"`
	UserID   string  `json:"u"`
	Rating   float64 `json:"r"`
}

func compareVectorEntry(a, b VectorEntry) int {
	if a.UserHash < b.UserHash {
		return -1
	}
	if a.UserHash > b.UserHash {
		return 1
	}
	return strings.Compare(a.UserID, b.UserID)
}

func buildItemVector(itemID string, rs []Rating) ItemVector {
	entries := make([]VectorEntry, 0, len(rs))
	var sumSq, sum float64
	title := itemID
	cat := "General"
	for _, r := range rs {
		if r.Title != "" {
			title = r.Title
		}
		if r.Category != "" {
			cat = r.Category
		}
		entries = append(entries, VectorEntry{
			UserHash: hash64(r.UserID),
			UserID:   r.UserID,
			Rating:   r.Rating,
		})
		sumSq += r.Rating * r.Rating
		sum += r.Rating
	}
	sort.Slice(entries, func(i, j int) bool {
		return compareVectorEntry(entries[i], entries[j]) < 0
	})
	return ItemVector{
		ItemID:    itemID,
		Title:     title,
		Category:  cat,
		Norm:      math.Sqrt(sumSq),
		RatingSum: sum,
		Count:     len(entries),
		Entries:   entries,
	}
}

func cosineSimilarity(a, b *ItemVector) (sim float64, coRated bool) {
	if a.Norm == 0 || b.Norm == 0 {
		return 0, false
	}
	i, j := 0, 0
	var dot float64
	for i < len(a.Entries) && j < len(b.Entries) {
		cmp := compareVectorEntry(a.Entries[i], b.Entries[j])
		if cmp == 0 {
			dot += a.Entries[i].Rating * b.Entries[j].Rating
			coRated = true
			i++
			j++
		} else if cmp < 0 {
			i++
		} else {
			j++
		}
	}
	if !coRated || dot == 0 {
		return 0, coRated
	}
	return dot / (a.Norm * b.Norm), true
}

type neighborHeap struct {
	topK  int
	items []Neighbor
}

func (h *neighborHeap) add(cand Neighbor) {
	if cand.Similarity <= 0 {
		return
	}
	h.items = append(h.items, cand)
}

func (h *neighborHeap) finalize() []Neighbor {
	sort.Slice(h.items, func(i, j int) bool {
		diff := h.items[i].Similarity - h.items[j].Similarity
		if math.Abs(diff) > 1e-12 {
			return diff > 0
		}
		return h.items[i].ItemID < h.items[j].ItemID
	})
	if h.topK > 0 && len(h.items) > h.topK {
		h.items = h.items[:h.topK]
	}
	return h.items
}

// SequentialOutput holds reference sequential training results for equivalence testing.
type SequentialOutput struct {
	Items         map[string]ItemRecord
	Users         map[string]UserProfile
	Popular       []PopularItem
	PairsCompared int64
	CoRatedPairs  int64
	TotalRatings  int64
}

// SequentialTrain computes exact sequential item-based collaborative filtering (PRD 7.1, FR-04).
func SequentialTrain(ratings []Rating, topK int) SequentialOutput {
	if topK <= 0 {
		topK = 20
	}
	byItem := make(map[string][]Rating)
	byUser := make(map[string][]UserRatingEntry)

	for _, r := range ratings {
		byItem[r.ItemID] = append(byItem[r.ItemID], r)
		byUser[r.UserID] = append(byUser[r.UserID], UserRatingEntry{
			ItemID: r.ItemID,
			Rating: r.Rating,
		})
	}

	itemIDs := make([]string, 0, len(byItem))
	for id := range byItem {
		itemIDs = append(itemIDs, id)
	}
	sort.Strings(itemIDs)

	vecs := make([]ItemVector, len(itemIDs))
	popular := make([]PopularItem, 0, len(itemIDs))
	for i, id := range itemIDs {
		v := buildItemVector(id, byItem[id])
		vecs[i] = v
		popular = append(popular, PopularItem{
			ItemID:   v.ItemID,
			Title:    v.Title,
			Category: v.Category,
			Score:    v.RatingSum,
			Count:    v.Count,
		})
	}
	sortPopular(popular)

	heaps := make([]neighborHeap, len(vecs))
	for i := range heaps {
		heaps[i] = neighborHeap{topK: topK}
	}

	var pairsCompared, coRatedPairs int64
	for i := 0; i < len(vecs); i++ {
		for j := i + 1; j < len(vecs); j++ {
			pairsCompared++
			sim, co := cosineSimilarity(&vecs[i], &vecs[j])
			if co {
				coRatedPairs++
			}
			if sim > 0 {
				heaps[i].add(Neighbor{ItemID: vecs[j].ItemID, Similarity: sim})
				heaps[j].add(Neighbor{ItemID: vecs[i].ItemID, Similarity: sim})
			}
		}
	}

	itemsOut := make(map[string]ItemRecord, len(vecs))
	for i, v := range vecs {
		itemsOut[v.ItemID] = ItemRecord{
			ItemID:    v.ItemID,
			Title:     v.Title,
			Category:  v.Category,
			Neighbors: heaps[i].finalize(),
		}
	}

	usersOut := make(map[string]UserProfile, len(byUser))
	for uid, rs := range byUser {
		sort.Slice(rs, func(i, j int) bool { return rs[i].ItemID < rs[j].ItemID })
		usersOut[uid] = UserProfile{UserID: uid, Ratings: rs}
	}

	return SequentialOutput{
		Items:         itemsOut,
		Users:         usersOut,
		Popular:       popular,
		PairsCompared: pairsCompared,
		CoRatedPairs:  coRatedPairs,
		TotalRatings:  int64(len(ratings)),
	}
}

func sortPopular(p []PopularItem) {
	sort.Slice(p, func(i, j int) bool {
		if math.Abs(p[i].Score-p[j].Score) > 1e-12 {
			return p[i].Score > p[j].Score
		}
		return p[i].ItemID < p[j].ItemID
	})
}

// TrainJob implements parallel Item-Based Collaborative Filtering (Phase A MapReduce +
// Phase B Ring All-Pairs + Two-Phase Commit publication).
type TrainJob struct{}

func (j *TrainJob) Type() string { return "train" }

type trainBroadcast struct {
	TopK       int    `json:"k"`
	ThrottleMs int    `json:"throttle_ms"`
	Version    string `json:"version"`
}

func (j *TrainJob) Run(
	ctx context.Context,
	comm *mpi.Communicator,
	store ModelStore,
	params *cocokv1.TrainParams,
	version string,
	versionNum uint64,
	opts RunOptions,
) (*cocokv1.JobResult, error) {
	startTime := time.Now()
	rank := comm.Rank()
	P := comm.Size()

	// 1. Rank 0 resolves dataset and broadcasts hyperparameters
	var ratings []Rating
	var bcastBytes []byte
	if rank == 0 {
		var err error
		ratings, err = ResolveDataset(params)
		if err != nil {
			return nil, err
		}
		topK := 20
		if params != nil && params.GetTopK() > 0 {
			topK = int(params.GetTopK())
		}
		throttle := 0
		if params != nil && params.GetThrottleMs() > 0 {
			throttle = int(params.GetThrottleMs())
		}
		bcastBytes, err = json.Marshal(trainBroadcast{
			TopK:       topK,
			ThrottleMs: throttle,
			Version:    version,
		})
		if err != nil {
			return nil, err
		}
	}

	bcastRaw, err := comm.Bcast(ctx, 0, bcastBytes)
	if err != nil {
		return nil, err
	}
	var cfg trainBroadcast
	if err := json.Unmarshal(bcastRaw, &cfg); err != nil {
		return nil, err
	}

	// ---------------- Phase A: MapReduce over MPI ----------------
	phaseAStart := time.Now()
	reduced, err := MapReduce[Rating, Rating, any](
		ctx,
		comm,
		ratings,
		func(r Rating) []KVPair[Rating] {
			return []KVPair[Rating]{
				{Key: "I:" + r.ItemID, Val: r},
				{Key: "U:" + r.UserID, Val: r},
			}
		},
		func(key string, vals []Rating) any {
			return vals
		},
	)
	if err != nil {
		return nil, fmt.Errorf("phase A mapreduce: %w", err)
	}

	var localItems []ItemVector
	var localUsers []UserProfile
	var localPopular []PopularItem
	var localRatingsCount int64

	for key, rawVal := range reduced {
		rs := rawVal.([]Rating)
		if strings.HasPrefix(key, "I:") {
			itemID := strings.TrimPrefix(key, "I:")
			v := buildItemVector(itemID, rs)
			localItems = append(localItems, v)
			localPopular = append(localPopular, PopularItem{
				ItemID:   v.ItemID,
				Title:    v.Title,
				Category: v.Category,
				Score:    v.RatingSum,
				Count:    v.Count,
			})
		} else if strings.HasPrefix(key, "U:") {
			userID := strings.TrimPrefix(key, "U:")
			entries := make([]UserRatingEntry, 0, len(rs))
			for _, r := range rs {
				entries = append(entries, UserRatingEntry{ItemID: r.ItemID, Rating: r.Rating})
				localRatingsCount++
			}
			sort.Slice(entries, func(i, j int) bool { return entries[i].ItemID < entries[j].ItemID })
			localUsers = append(localUsers, UserProfile{UserID: userID, Ratings: entries})
		}
	}
	sort.Slice(localItems, func(i, j int) bool { return localItems[i].ItemID < localItems[j].ItemID })
	phaseAMs := time.Since(phaseAStart).Milliseconds()

	// ---------------- Phase B: Ring All-Pairs (Non-blocking Isend/Irecv) ----------------
	phaseBStart := time.Now()
	heaps := make([]neighborHeap, len(localItems))
	for i := range heaps {
		heaps[i] = neighborHeap{topK: cfg.TopK}
	}

	var pairsCompared, coRatedPairs int64

	// Step 0: compare local items against local items (i < j)
	for i := 0; i < len(localItems); i++ {
		for jIdx := i + 1; jIdx < len(localItems); jIdx++ {
			pairsCompared++
			sim, co := cosineSimilarity(&localItems[i], &localItems[jIdx])
			if co {
				coRatedPairs++
			}
			if sim > 0 {
				heaps[i].add(Neighbor{ItemID: localItems[jIdx].ItemID, Similarity: sim})
				heaps[jIdx].add(Neighbor{ItemID: localItems[i].ItemID, Similarity: sim})
			}
		}
	}

	// Steps 1..P-1: ring shift with non-blocking Isend/Irecv
	if P > 1 {
		right := (rank + 1) % P
		left := (rank - 1 + P) % P

		curBlockBytes, err := json.Marshal(localItems)
		if err != nil {
			return nil, err
		}

		for step := 1; step < P; step++ {
			if cfg.ThrottleMs > 0 {
				select {
				case <-time.After(time.Duration(cfg.ThrottleMs) * time.Millisecond):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}

			tag := 5000 + step
			recvReq := comm.Irecv(ctx, left, tag)
			sendReq := comm.Isend(ctx, right, tag, curBlockBytes)

			nextBlockBytes, err := recvReq.Wait(ctx)
			if err != nil {
				return nil, fmt.Errorf("ring step %d recv: %w", step, err)
			}
			if _, err := sendReq.Wait(ctx); err != nil {
				return nil, fmt.Errorf("ring step %d send: %w", step, err)
			}

			var remoteItems []ItemVector
			if len(nextBlockBytes) > 0 {
				if err := json.Unmarshal(nextBlockBytes, &remoteItems); err != nil {
					return nil, err
				}
			}

			for i := range localItems {
				for jIdx := range remoteItems {
					sim, co := cosineSimilarity(&localItems[i], &remoteItems[jIdx])
					// Count each unordered pair exactly once across the cluster (where local < remote).
					if localItems[i].ItemID < remoteItems[jIdx].ItemID {
						pairsCompared++
						if co {
							coRatedPairs++
						}
					}
					if sim > 0 {
						heaps[i].add(Neighbor{ItemID: remoteItems[jIdx].ItemID, Similarity: sim})
					}
				}
			}

			curBlockBytes = nextBlockBytes
		}
	}
	phaseBMs := time.Since(phaseBStart).Milliseconds()

	// Gather popular candidates and Reduce counters onto rank 0
	popBytes, err := json.Marshal(localPopular)
	if err != nil {
		return nil, err
	}
	gatheredPop, err := comm.Gather(ctx, 0, popBytes)
	if err != nil {
		return nil, err
	}

	reducedCounts, err := comm.ReduceInt64(
		ctx,
		0,
		[]int64{pairsCompared, coRatedPairs, localRatingsCount, int64(len(localUsers)), int64(len(localItems))},
		mpi.OpSum,
	)
	if err != nil {
		return nil, err
	}

	// ---------------- Two-Phase Commit Publication (FR-14) ----------------
	// Phase 1 (Prepare): Every rank writes its staged versioned keys (`m:<v>:...`) and votes YES(1)/NO(0).
	vote := int64(1)
	var prepareErr error

	for i, v := range localItems {
		rec := ItemRecord{
			ItemID:    v.ItemID,
			Title:     v.Title,
			Category:  v.Category,
			Neighbors: heaps[i].finalize(),
		}
		b, err := json.Marshal(rec)
		if err != nil {
			vote = 0
			prepareErr = err
			break
		}
		if err := store.Put(ctx, KeyItemRecord(cfg.Version, v.ItemID), b, versionNum); err != nil {
			vote = 0
			prepareErr = err
			break
		}
	}

	if vote == 1 {
		for _, up := range localUsers {
			b, err := json.Marshal(up)
			if err != nil {
				vote = 0
				prepareErr = err
				break
			}
			if err := store.Put(ctx, KeyUserProfile(cfg.Version, up.UserID), b, versionNum); err != nil {
				vote = 0
				prepareErr = err
				break
			}
		}
	}

	var allPopular []PopularItem
	if rank == 0 && vote == 1 {
		for _, raw := range gatheredPop {
			if len(raw) == 0 {
				continue
			}
			var ps []PopularItem
			if err := json.Unmarshal(raw, &ps); err != nil {
				vote = 0
				prepareErr = err
				break
			}
			allPopular = append(allPopular, ps...)
		}
		if vote == 1 {
			sortPopular(allPopular)
			if len(allPopular) > 50 {
				allPopular = allPopular[:50]
			}
			b, err := json.Marshal(allPopular)
			if err != nil {
				vote = 0
				prepareErr = err
			} else if err := store.Put(ctx, KeyPopular(cfg.Version), b, versionNum); err != nil {
				vote = 0
				prepareErr = err
			}
		}
	}

	if rank == 0 && vote == 1 {
		prepDecision, _ := json.Marshal(TxDecision{
			Version:   cfg.Version,
			State:     "PREPARED",
			UpdatedAt: nowUnixNano(),
		})
		_ = store.Put(ctx, KeyTxDecision(cfg.Version), prepDecision, versionNum)
	}

	// Collect 2PC votes using Reduce(Min): all must vote 1 to commit.
	if opts.AbortBeforeCommit && rank == 0 {
		vote = 0
		prepareErr = fmt.Errorf("injected 2PC abort before commit")
	}
	voteRes, err := comm.ReduceInt64(ctx, 0, []int64{vote}, mpi.OpMin)
	if err != nil {
		return nil, fmt.Errorf("2PC vote reduce failed: %w", err)
	}

	if rank == 0 {
		committed := voteRes[0] == 1
		abortReason := ""
		if !committed {
			if prepareErr != nil {
				abortReason = prepareErr.Error()
			} else {
				abortReason = "participant voted NO during prepare"
			}
			abortDecision, _ := json.Marshal(TxDecision{
				Version:   cfg.Version,
				State:     "ABORTED",
				UpdatedAt: nowUnixNano(),
				Reason:    abortReason,
			})
			_ = store.Put(ctx, KeyTxDecision(cfg.Version), abortDecision, versionNum)
			return &cocokv1.JobResult{
				ModelVersion:  cfg.Version,
				PairsCompared: reducedCounts[0],
				CoRatedPairs:  reducedCounts[1],
				TotalRatings:  reducedCounts[2],
				NumWorkers:    int32(P),
				DurationMs:    time.Since(startTime).Milliseconds(),
				Committed:     false,
				AbortReason:   abortReason,
				PhaseAMs:      phaseAMs,
				PhaseBMs:      phaseBMs,
			}, fmt.Errorf("2PC aborted: %s", abortReason)
		}

		// Phase 2 (Commit): write decision + atomically flip model:current
		commitDecision, _ := json.Marshal(TxDecision{
			Version:   cfg.Version,
			State:     "COMMITTED",
			UpdatedAt: nowUnixNano(),
		})
		if err := store.Put(ctx, KeyTxDecision(cfg.Version), commitDecision, versionNum); err != nil {
			return nil, err
		}

		commitMeta := CurrentModelCommit{
			Version:         cfg.Version,
			VersionNum:      versionNum,
			CommittedAtUnix: time.Now().Unix(),
			TotalRatings:    reducedCounts[2],
			NumUsers:        int(reducedCounts[3]),
			NumItems:        int(reducedCounts[4]),
			TopK:            cfg.TopK,
			NumWorkers:      P,
			PairsCompared:   reducedCounts[0],
			CoRatedPairs:    reducedCounts[1],
		}
		cmBytes, err := json.Marshal(commitMeta)
		if err != nil {
			return nil, err
		}
		if err := store.Put(ctx, KeyModelCurrent(), cmBytes, versionNum); err != nil {
			return nil, err
		}

		return &cocokv1.JobResult{
			ModelVersion:  cfg.Version,
			PairsCompared: reducedCounts[0],
			CoRatedPairs:  reducedCounts[1],
			TotalRatings:  reducedCounts[2],
			NumWorkers:    int32(P),
			DurationMs:    time.Since(startTime).Milliseconds(),
			Committed:     true,
			PhaseAMs:      phaseAMs,
			PhaseBMs:      phaseBMs,
		}, nil
	}

	return &cocokv1.JobResult{
		ModelVersion: cfg.Version,
		NumWorkers:   int32(P),
		DurationMs:   time.Since(startTime).Milliseconds(),
		Committed:    true,
	}, nil
}
