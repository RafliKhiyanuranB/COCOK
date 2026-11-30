package job

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/mpi"
)

func TestMapReduceWordCount(t *testing.T) {
	// FR-10: uji hitung-kata pada kerangka MapReduce yang sama
	docs := []string{
		"sistem terdistribusi chord dht",
		"sistem rekomendasi paralel mpi",
		"chord replikasi lease cache",
		"mpi alltoall mapreduce paralel",
	}

	const P = 4
	bus := mpi.NewInProcessBus()
	ctx := context.Background()
	countsPerRank := make([]map[string]int, P)

	var wg sync.WaitGroup
	wg.Add(P)
	for r := 0; r < P; r++ {
		mb := bus.Register("wc", 1, r)
		comm := mpi.NewCommunicator("wc", 1, r, P, bus, mb)
		go func(rank int, c *mpi.Communicator) {
			defer wg.Done()
			res, err := MapReduce[string, int, int](
				ctx,
				c,
				docs,
				func(line string) []KVPair[int] {
					words := strings.Fields(line)
					out := make([]KVPair[int], 0, len(words))
					for _, w := range words {
						out = append(out, KVPair[int]{Key: w, Val: 1})
					}
					return out
				},
				func(_ string, vals []int) int {
					s := 0
					for _, v := range vals {
						s += v
					}
					return s
				},
			)
			if err != nil {
				t.Errorf("rank %d mapreduce err: %v", rank, err)
			}
			countsPerRank[rank] = res
		}(r, comm)
	}
	wg.Wait()

	merged := make(map[string]int)
	for _, m := range countsPerRank {
		for k, v := range m {
			merged[k] += v
		}
	}
	expected := map[string]int{
		"sistem": 2, "terdistribusi": 1, "chord": 2, "dht": 1,
		"rekomendasi": 1, "paralel": 2, "mpi": 2, "replikasi": 1,
		"lease": 1, "cache": 1, "alltoall": 1, "mapreduce": 1,
	}
	for k, want := range expected {
		if merged[k] != want {
			t.Fatalf("word %q: got %d, want %d", k, merged[k], want)
		}
	}
}

func TestParallelCFMatchesSequentialForP1To4(t *testing.T) {
	ctx := context.Background()
	ratings := GenerateSyntheticDataset(99, 120, 60, 5)
	seq := SequentialTrain(ratings, 10)

	for P := 1; P <= 4; P++ {
		store := NewMemoryStore()
		bus := mpi.NewInProcessBus()
		results := make([]*cocokv1.JobResult, P)
		errs := make([]error, P)

		params := &cocokv1.TrainParams{
			Source:      "synthetic",
			Seed:        99,
			NumUsers:    120,
			NumItems:    60,
			NumClusters: 5,
			TopK:        10,
		}
		version := fmt.Sprintf("v-p%d", P)
		job := &TrainJob{}

		var wg sync.WaitGroup
		wg.Add(P)
		for r := 0; r < P; r++ {
			mb := bus.Register(version, 1, r)
			comm := mpi.NewCommunicator(version, 1, r, P, bus, mb)
			go func(rank int, c *mpi.Communicator) {
				defer wg.Done()
				results[rank], errs[rank] = job.Run(ctx, c, store, params, version, uint64(P), RunOptions{})
			}(r, comm)
		}
		wg.Wait()

		for r := 0; r < P; r++ {
			if errs[r] != nil {
				t.Fatalf("P=%d rank=%d error: %v", P, r, errs[r])
			}
		}

		res0 := results[0]
		if !res0.GetCommitted() {
			t.Fatalf("P=%d expected commit=true", P)
		}
		if res0.GetPairsCompared() != seq.PairsCompared {
			t.Fatalf("P=%d pairs_compared=%d, seq=%d", P, res0.GetPairsCompared(), seq.PairsCompared)
		}
		if res0.GetCoRatedPairs() != seq.CoRatedPairs {
			t.Fatalf("P=%d co_rated_pairs=%d, seq=%d", P, res0.GetCoRatedPairs(), seq.CoRatedPairs)
		}
		if res0.GetTotalRatings() != seq.TotalRatings {
			t.Fatalf("P=%d total_ratings=%d, seq=%d", P, res0.GetTotalRatings(), seq.TotalRatings)
		}

		// Verify every item's top-K neighbors match sequential within 1e-9
		for itemID, seqItem := range seq.Items {
			raw, _, found, err := store.Get(ctx, KeyItemRecord(version, itemID))
			if err != nil || !found {
				t.Fatalf("P=%d missing item %s in store", P, itemID)
			}
			var parItem ItemRecord
			if err := UnmarshalJSON(raw, &parItem); err != nil {
				t.Fatal(err)
			}
			if len(parItem.Neighbors) != len(seqItem.Neighbors) {
				t.Fatalf("P=%d item %s neighbors len=%d, seq=%d", P, itemID, len(parItem.Neighbors), len(seqItem.Neighbors))
			}
			for k := range seqItem.Neighbors {
				sn := seqItem.Neighbors[k]
				pn := parItem.Neighbors[k]
				if sn.ItemID != pn.ItemID || math.Abs(sn.Similarity-pn.Similarity) > 1e-9 {
					t.Fatalf("P=%d item %s neighbor[%d]: got (%s, %v), seq (%s, %v)",
						P, itemID, k, pn.ItemID, pn.Similarity, sn.ItemID, sn.Similarity)
				}
			}
		}
	}
}

func TestSyntheticClusterRecommendationQuality(t *testing.T) {
	// FR-04: >= 70% of top-10 recommended items belong to the user's hidden taste cluster
	const numClusters = 5
	ratings := GenerateSyntheticDataset(42, 200, 100, numClusters)
	seq := SequentialTrain(ratings, 15)

	totalChecks := 0
	totalInCluster := 0
	for u := 1; u <= 40; u++ {
		uid := fmt.Sprintf("user-%05d", u)
		clusterGenre, ok := UserClusterForSynthetic(uid, numClusters)
		if !ok {
			t.Fatal("failed to parse synthetic user cluster")
		}
		prof := seq.Users[uid]
		rated := make(map[string]bool, len(prof.Ratings))
		for _, r := range prof.Ratings {
			rated[r.ItemID] = true
		}

		scores := make(map[string]float64)
		for _, r := range prof.Ratings {
			itemRec := seq.Items[r.ItemID]
			for _, nb := range itemRec.Neighbors {
				if rated[nb.ItemID] {
					continue
				}
				scores[nb.ItemID] += nb.Similarity * r.Rating
			}
		}

		type cand struct {
			id    string
			score float64
		}
		var cands []cand
		for id, sc := range scores {
			cands = append(cands, cand{id: id, score: sc})
		}
		// Sort descending
		for i := 0; i < len(cands); i++ {
			for j := i + 1; j < len(cands); j++ {
				if cands[j].score > cands[i].score {
					cands[i], cands[j] = cands[j], cands[i]
				}
			}
		}
		limit := 10
		if len(cands) < limit {
			limit = len(cands)
		}
		for i := 0; i < limit; i++ {
			totalChecks++
			if seq.Items[cands[i].id].Category == clusterGenre {
				totalInCluster++
			}
		}
	}
	ratio := float64(totalInCluster) / float64(totalChecks)
	t.Logf("cluster match accuracy top-10: %.2f%% (%d/%d)", ratio*100, totalInCluster, totalChecks)
	if ratio < 0.70 {
		t.Fatalf("expected >= 70%% cluster accuracy, got %.2f%%", ratio*100)
	}
}

func TestTwoPhaseCommitAbortPreservesOldModel(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	oldCommit, _ := MarshalJSON(CurrentModelCommit{Version: "v-old", VersionNum: 1})
	_ = store.Put(ctx, KeyModelCurrent(), oldCommit, 1)

	const P = 2
	bus := mpi.NewInProcessBus()
	params := &cocokv1.TrainParams{Source: "synthetic", Seed: 7, NumUsers: 30, NumItems: 20, TopK: 5}
	job := &TrainJob{}

	var errs [P]error
	var wg sync.WaitGroup
	wg.Add(P)
	for r := 0; r < P; r++ {
		mb := bus.Register("v-abort", 1, r)
		comm := mpi.NewCommunicator("v-abort", 1, r, P, bus, mb)
		go func(rank int, c *mpi.Communicator) {
			defer wg.Done()
			_, errs[rank] = job.Run(ctx, c, store, params, "v-abort", 2, RunOptions{AbortBeforeCommit: true})
		}(r, comm)
	}
	wg.Wait()

	if errs[0] == nil {
		t.Fatal("expected rank 0 to return abort error")
	}
	raw, _, found, _ := store.Get(ctx, KeyModelCurrent())
	if !found {
		t.Fatal("expected old model:current to remain")
	}
	var cur CurrentModelCommit
	_ = UnmarshalJSON(raw, &cur)
	if cur.Version != "v-old" {
		t.Fatalf("expected model:current to stay v-old, got %s", cur.Version)
	}
}
