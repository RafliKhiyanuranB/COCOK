package mpi

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func setupCluster(jobID string, worldSize int) ([]*Communicator, func()) {
	bus := NewInProcessBus()
	comms := make([]*Communicator, worldSize)
	for r := 0; r < worldSize; r++ {
		mb := bus.Register(jobID, 1, r)
		comms[r] = NewCommunicator(jobID, 1, r, worldSize, bus, mb)
	}
	cleanup := func() {
		for r := 0; r < worldSize; r++ {
			bus.Unregister(jobID, 1, r)
		}
	}
	return comms, cleanup
}

func runRanks(t *testing.T, comms []*Communicator, fn func(rank int, comm *Communicator)) {
	t.Helper()
	var wg sync.WaitGroup
	wg.Add(len(comms))
	for r, c := range comms {
		go func(rank int, comm *Communicator) {
			defer wg.Done()
			fn(rank, comm)
		}(r, c)
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("MPI test timed out (potential deadlock)")
	}
}

func TestRingNonBlockingSizes1To8(t *testing.T) {
	ctx := context.Background()
	for P := 1; P <= 8; P++ {
		comms, cleanup := setupCluster(fmt.Sprintf("ring-%d", P), P)
		sums := make([]int, P)
		runRanks(t, comms, func(rank int, comm *Communicator) {
			right := (rank + 1) % P
			left := (rank - 1 + P) % P
			cur := []byte{byte(rank + 1)}
			acc := int(cur[0])
			for step := 0; step < P-1; step++ {
				recvReq := comm.Irecv(ctx, left, 100+step)
				sendReq := comm.Isend(ctx, right, 100+step, cur)
				nextData, err := recvReq.Wait(ctx)
				if err != nil {
					t.Errorf("P=%d rank=%d recv err: %v", P, rank, err)
					return
				}
				if _, err := sendReq.Wait(ctx); err != nil {
					t.Errorf("P=%d rank=%d send err: %v", P, rank, err)
					return
				}
				cur = nextData
				acc += int(cur[0])
			}
			sums[rank] = acc
		})
		cleanup()

		expected := P * (P + 1) / 2
		for r, s := range sums {
			if s != expected {
				t.Fatalf("P=%d rank=%d got sum %d, want %d", P, r, s, expected)
			}
		}
	}
}

func TestCollectives(t *testing.T) {
	ctx := context.Background()
	const P = 4

	t.Run("Bcast", func(t *testing.T) {
		comms, cleanup := setupCluster("bcast", P)
		defer cleanup()
		results := make([][]byte, P)
		runRanks(t, comms, func(r int, c *Communicator) {
			var payload []byte
			if r == 0 {
				payload = []byte("hyperparams-v1")
			}
			got, err := c.Bcast(ctx, 0, payload)
			if err != nil {
				t.Errorf("rank %d bcast: %v", r, err)
			}
			results[r] = got
		})
		for r, got := range results {
			if !bytes.Equal(got, []byte("hyperparams-v1")) {
				t.Fatalf("rank %d got %q", r, got)
			}
		}
	})

	t.Run("Scatter", func(t *testing.T) {
		comms, cleanup := setupCluster("scatter", P)
		defer cleanup()
		results := make([][]byte, P)
		runRanks(t, comms, func(r int, c *Communicator) {
			var chunks [][]byte
			if r == 0 {
				chunks = [][]byte{[]byte("c0"), []byte("c1"), []byte("c2"), []byte("c3")}
			}
			got, err := c.Scatter(ctx, 0, chunks)
			if err != nil {
				t.Errorf("rank %d scatter: %v", r, err)
			}
			results[r] = got
		})
		for r := 0; r < P; r++ {
			want := fmt.Sprintf("c%d", r)
			if string(results[r]) != want {
				t.Fatalf("rank %d got %q, want %q", r, results[r], want)
			}
		}
	})

	t.Run("Alltoall", func(t *testing.T) {
		comms, cleanup := setupCluster("alltoall", P)
		defer cleanup()
		results := make([][][]byte, P)
		runRanks(t, comms, func(r int, c *Communicator) {
			send := make([][]byte, P)
			for dst := 0; dst < P; dst++ {
				send[dst] = []byte(fmt.Sprintf("%d->%d", r, dst))
			}
			got, err := c.Alltoall(ctx, send)
			if err != nil {
				t.Errorf("rank %d alltoall: %v", r, err)
			}
			results[r] = got
		})
		for r := 0; r < P; r++ {
			for src := 0; src < P; src++ {
				want := fmt.Sprintf("%d->%d", src, r)
				if string(results[r][src]) != want {
					t.Fatalf("rank %d from %d got %q, want %q", r, src, results[r][src], want)
				}
			}
		}
	})

	t.Run("Gather", func(t *testing.T) {
		comms, cleanup := setupCluster("gather", P)
		defer cleanup()
		var gathered [][]byte
		runRanks(t, comms, func(r int, c *Communicator) {
			got, err := c.Gather(ctx, 0, []byte(fmt.Sprintf("item-%d", r)))
			if err != nil {
				t.Errorf("rank %d gather: %v", r, err)
			}
			if r == 0 {
				gathered = got
			}
		})
		for r := 0; r < P; r++ {
			if string(gathered[r]) != fmt.Sprintf("item-%d", r) {
				t.Fatalf("rank %d gathered %q", r, gathered[r])
			}
		}
	})

	t.Run("ReduceSumAndMin", func(t *testing.T) {
		comms, cleanup := setupCluster("reduce", P)
		defer cleanup()
		var sumOut, minOut []int64
		runRanks(t, comms, func(r int, c *Communicator) {
			s, err := c.ReduceInt64(ctx, 0, []int64{int64(r + 1), 10}, OpSum)
			if err != nil {
				t.Errorf("reduce sum: %v", err)
			}
			m, err := c.ReduceInt64(ctx, 0, []int64{int64(r + 1), int64(r%2)}, OpMin)
			if err != nil {
				t.Errorf("reduce min: %v", err)
			}
			if r == 0 {
				sumOut = s
				minOut = m
			}
		})
		if sumOut[0] != 10 || sumOut[1] != 40 {
			t.Fatalf("unexpected sumOut: %v", sumOut)
		}
		if minOut[0] != 1 || minOut[1] != 0 {
			t.Fatalf("unexpected minOut: %v", minOut)
		}
	})

	t.Run("Barrier", func(t *testing.T) {
		comms, cleanup := setupCluster("barrier", P)
		defer cleanup()
		var mu sync.Mutex
		phase := make([]int, P)
		runRanks(t, comms, func(r int, c *Communicator) {
			mu.Lock()
			phase[r] = 1
			mu.Unlock()
			if err := c.Barrier(ctx); err != nil {
				t.Errorf("barrier: %v", err)
			}
			mu.Lock()
			for i := 0; i < P; i++ {
				if phase[i] < 1 {
					t.Errorf("rank %d passed barrier before rank %d entered", r, i)
				}
			}
			mu.Unlock()
		})
	})
}
