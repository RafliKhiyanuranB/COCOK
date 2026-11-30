package chord

import (
	"context"
	"fmt"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/cache"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// inMemNetwork provides in-process gRPC over bufconn so Chord tests run even inside
// strict network-isolated sandboxes while exercising real gRPC serialization!
type inMemNetwork struct {
	mu        sync.RWMutex
	listeners map[string]*bufconn.Listener
	servers   map[string]*grpc.Server
}

func newInMemNetwork() *inMemNetwork {
	return &inMemNetwork{
		listeners: make(map[string]*bufconn.Listener),
		servers:   make(map[string]*grpc.Server),
	}
}

func (m *inMemNetwork) dialer() DialFunc {
	return func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
		m.mu.RLock()
		lis, ok := m.listeners[addr]
		m.mu.RUnlock()
		if !ok {
			return nil, fmt.Errorf("node %s unreachable (crashed/stopped)", addr)
		}
		return grpc.NewClient(
			"passthrough:///"+addr,
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
				return lis.Dial()
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
	}
}

func (m *inMemNetwork) startNode(addr string, node *Node) {
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	cocokv1.RegisterChordServiceServer(srv, node)
	m.mu.Lock()
	m.listeners[addr] = lis
	m.servers[addr] = srv
	m.mu.Unlock()
	go func() { _ = srv.Serve(lis) }()
}

func (m *inMemNetwork) crashNode(addr string, node *Node) {
	m.mu.Lock()
	srv := m.servers[addr]
	lis := m.listeners[addr]
	delete(m.servers, addr)
	delete(m.listeners, addr)
	m.mu.Unlock()
	node.Stop()
	if srv != nil {
		srv.Stop()
	}
	if lis != nil {
		_ = lis.Close()
	}
}

func TestTextbookChordM4(t *testing.T) {
	// FR-05: textbook m=4 Chord ring (16 IDs, nodes at 0, 1, 3, 6, 8, 11, 14)
	ctx := context.Background()
	netw := newInMemNetwork()
	ids := []uint32{0, 1, 3, 6, 8, 11, 14}
	nodes := make([]*Node, len(ids))

	for i, id := range ids {
		addr := fmt.Sprintf("mem-%d", id)
		n := NewNode(NodeConfig{
			WorkerID:          addr,
			NodeID:            id,
			UseExplicitID:     true,
			Addr:              addr,
			M:                 4,
			ReplicationFactor: 2,
			Dialer:            netw.dialer(),
		})
		nodes[i] = n
		netw.startNode(addr, n)
		if i == 0 {
			n.CreateRing()
		} else {
			if err := n.Join(ctx, "mem-0"); err != nil {
				t.Fatalf("join %d: %v", id, err)
			}
		}
	}
	defer func() {
		for i, id := range ids {
			netw.crashNode(fmt.Sprintf("mem-%d", id), nodes[i])
		}
	}()

	// Run stabilization rounds & FixAllFingers so finger tables match exact textbook state
	for round := 0; round < 10; round++ {
		for _, n := range nodes {
			_ = n.Stabilize(ctx)
		}
	}
	for _, n := range nodes {
		n.FixAllFingers(ctx)
	}

	// Verify node 1's finger table (m=4: +1->2(3), +2->3(3), +4->5(6), +8->9(11))
	ft1 := nodes[1].FingerTable()
	wantIDs := []uint32{0, 3, 3, 6, 11} // 1-indexed
	for k := 1; k <= 4; k++ {
		if ft1[k].Id != wantIDs[k] {
			t.Fatalf("node 1 finger[%d]: got %d, want %d", k, ft1[k].Id, wantIDs[k])
		}
	}

	// Verify lookups from any node resolve to exact mathematical succ(target)
	expectedSucc := func(target uint32) uint32 {
		for _, id := range ids {
			if id >= target {
				return id
			}
		}
		return ids[0]
	}
	for target := uint32(0); target < 16; target++ {
		succ, _, err := nodes[0].FindSuccessorLocal(ctx, target)
		if err != nil {
			t.Fatalf("lookup %d err: %v", target, err)
		}
		if succ.Id != expectedSucc(target) {
			t.Fatalf("lookup(%d) = %d, want %d", target, succ.Id, expectedSucc(target))
		}
	}
}

func TestLogarithmicHopGrowthForN4To32(t *testing.T) {
	// FR-05: verify average lookup hop count scales logarithmically for N=4, 8, 16, 32
	ctx := context.Background()
	sizes := []int{4, 8, 16, 32}
	avgHops := make([]float64, len(sizes))

	for si, N := range sizes {
		netw := newInMemNetwork()
		nodes := make([]*Node, N)
		// Evenly spaced 16-bit IDs to isolate finger table scaling cleanly
		step := uint32(65536 / N)
		for i := 0; i < N; i++ {
			id := uint32(i) * step
			addr := fmt.Sprintf("n-%d-%d", N, i)
			n := NewNode(NodeConfig{
				WorkerID:          addr,
				NodeID:            id,
				UseExplicitID:     true,
				Addr:              addr,
				M:                 16,
				ReplicationFactor: 1,
				Dialer:            netw.dialer(),
			})
			nodes[i] = n
			netw.startNode(addr, n)
			if i == 0 {
				n.CreateRing()
			} else {
				_ = n.Join(ctx, nodes[0].Self().Addr)
			}
		}
		for round := 0; round < N+4; round++ {
			for _, n := range nodes {
				_ = n.Stabilize(ctx)
			}
		}
		for _, n := range nodes {
			n.FixAllFingers(ctx)
		}

		var totalHops int64
		queries := 64
		for q := 0; q < queries; q++ {
			target := uint32((q * 1021) % 65536)
			_, hops, err := nodes[0].FindSuccessorLocal(ctx, target)
			if err != nil {
				t.Fatal(err)
			}
			totalHops += int64(hops)
		}
		avgHops[si] = float64(totalHops) / float64(queries)
		t.Logf("N=%d avg_hops=%.2f", N, avgHops[si])

		for _, n := range nodes {
			netw.crashNode(n.Self().Addr, n)
		}
	}

	// For N=32, log2(32)=5, average hops should remain well below linear N/2=16 (typically <= 4.5)
	if avgHops[3] > 6.5 {
		t.Fatalf("expected logarithmic hops for N=32, got %.2f", avgHops[3])
	}
}

func TestReplicationFailoverRecoveryAndLeaseInvalidation(t *testing.T) {
	// FR-08 & FR-13: primary-backup R=2, primary crash fallback, replica recovery to 2,
	// lease callback invalidation, and check-on-use.
	ctx := context.Background()
	netw := newInMemNetwork()

	ids := []uint32{10, 100, 200}
	nodes := make([]*Node, 3)

	// Setup Chord Client on node 0 with invalidation hook
	var client *Client

	for i, id := range ids {
		addr := fmt.Sprintf("w-%d", id)
		n := NewNode(NodeConfig{
			WorkerID:          addr,
			NodeID:            id,
			UseExplicitID:     true,
			Addr:              addr,
			M:                 8,
			ReplicationFactor: 2,
			LeaseTTL:          200 * time.Millisecond,
			Dialer:            netw.dialer(),
			OnInvalidate: func(key string, newVer uint64) {
				if client != nil {
					client.HandleInvalidate(key)
				}
			},
		})
		nodes[i] = n
		netw.startNode(addr, n)
		if i == 0 {
			n.CreateRing()
		} else {
			_ = n.Join(ctx, "w-10")
		}
	}

	client = NewClient(ClientConfig{
		ClientID:     "client-w10",
		CallbackAddr: "w-10",
		SeedAddrs:    []string{"w-10", "w-100", "w-200"},
		M:            8,
		Dialer:       netw.dialer(),
	})
	defer client.Close()

	for round := 0; round < 8; round++ {
		for _, n := range nodes {
			_ = n.Stabilize(ctx)
		}
	}
	for _, n := range nodes {
		n.FixAllFingers(ctx)
	}

	// Put key -> synchronous replication to backup
	if err := client.Put(ctx, "model:current", []byte(`{"version":"v1"}`), 1); err != nil {
		t.Fatalf("Put v1 failed: %v", err)
	}

	// Count how many nodes have "model:current"
	countReplicas := func(live []*Node) int {
		cnt := 0
		for _, n := range live {
			if _, ok := n.HasLocalKey("model:current"); ok {
				cnt++
			}
		}
		return cnt
	}
	if cnt := countReplicas(nodes); cnt != 2 {
		t.Fatalf("expected 2 replicas after Put, got %d", cnt)
	}

	// 1st Get -> from chord, acquires lease
	val, ver, found, src, err := client.GetWithSource(ctx, "model:current")
	if err != nil || !found || ver != 1 || src != "chord" || string(val) != `{"version":"v1"}` {
		t.Fatalf("1st Get mismatch: found=%v ver=%d src=%s err=%v", found, ver, src, err)
	}

	// 2nd Get -> from L2 lease cache
	_, _, _, src2, err := client.GetWithSource(ctx, "model:current")
	if err != nil || src2 != "lease" {
		t.Fatalf("expected 2nd Get from lease, got src=%s err=%v", src2, err)
	}

	// Wait for lease to expire -> check-on-use renews lease without full fetch!
	time.Sleep(250 * time.Millisecond)
	_, _, _, src3, err := client.GetWithSource(ctx, "model:current")
	if err != nil || src3 != "lease" {
		t.Fatalf("expected check-on-use to renew lease, got src=%s err=%v", src3, err)
	}
	_, _, _, _, checkCount := client.BlockCache().Stats()
	if checkCount == 0 {
		t.Fatal("expected check-on-use counter > 0")
	}

	// Overwrite model:current -> callback must invalidate L2 cache immediately!
	if err := client.Put(ctx, "model:current", []byte(`{"version":"v2"}`), 2); err != nil {
		t.Fatalf("Put v2 failed: %v", err)
	}
	if _, state := client.BlockCache().Lookup("model:current"); state != cache.BlockMiss {
		t.Fatalf("expected L2 cache invalidated by callback, got state=%v", state)
	}

	// Crash primary node of "model:current" and verify data still readable + replicas restore to 2!
	owner, err := client.lookupOwner(ctx, "model:current")
	if err != nil {
		t.Fatal(err)
	}
	var surviving []*Node
	var remainingSeeds []string
	for _, n := range nodes {
		if n.Self().Addr == owner.Addr {
			netw.crashNode(n.Self().Addr, n)
		} else {
			surviving = append(surviving, n)
			remainingSeeds = append(remainingSeeds, n.Self().Addr)
		}
	}
	client.UpdateSeeds(remainingSeeds)

	// Read immediately before full stabilization completes -> backup fallback serves v2!
	valAfterCrash, verAfterCrash, foundAfterCrash, _, err := client.GetWithSource(ctx, "model:current")
	if err != nil || !foundAfterCrash || verAfterCrash != 2 || string(valAfterCrash) != `{"version":"v2"}` {
		t.Fatalf("backup read after crash failed: found=%v ver=%d val=%s err=%v", foundAfterCrash, verAfterCrash, valAfterCrash, err)
	}

	// Stabilize & EnsureReplicas -> replica count returns to 2 across surviving nodes!
	sort.Slice(surviving, func(i, j int) bool { return surviving[i].Self().Id < surviving[j].Self().Id })
	for round := 0; round < 6; round++ {
		for _, n := range surviving {
			_ = n.Stabilize(ctx)
			n.CheckPredecessor(ctx)
			n.EnsureReplicas(ctx)
		}
	}
	if cnt := countReplicas(surviving); cnt != 2 {
		t.Fatalf("expected replica count to recover to 2, got %d", cnt)
	}

	for _, n := range surviving {
		netw.crashNode(n.Self().Addr, n)
	}
}
