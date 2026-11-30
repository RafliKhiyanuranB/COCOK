// Package chord implements the Chord Distributed Hash Table (DHT) overlay,
// primary-backup replication (R=2), read-lease tracking with callback invalidation,
// and an L2-cached DHT client.
package chord

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/naming"
	"github.com/cocok/cocok/internal/rpc"
	"github.com/cocok/cocok/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	DefaultM              uint8         = 32
	DefaultReplication    int           = 2
	DefaultLeaseTTL       time.Duration = 10 * time.Second
	DefaultSuccessorCount int           = 4
)

// DialFunc dials a Chord peer address and returns a gRPC ClientConn.
type DialFunc func(ctx context.Context, addr string) (*grpc.ClientConn, error)

// NodeConfig configures a Chord DHT node.
type NodeConfig struct {
	WorkerID          string
	NodeID            uint32 // if 0 and UseExplicitID is false, derived from HashKey(WorkerID, M)
	UseExplicitID     bool
	Addr              string
	M                 uint8
	ReplicationFactor int
	LeaseTTL          time.Duration
	Logger            *slog.Logger
	RPCClientCfg      rpc.ClientConfig
	Dialer            DialFunc
	OnInvalidate      func(key string, newVersion uint64)
}

type storedEntry struct {
	key       string
	value     []byte
	version   uint64
	crc32c    uint32
	isReplica bool
}

type leaseHolder struct {
	clientID     string
	callbackAddr string
	expiresAt    time.Time
}

// Node is a full Chord DHT peer implementing cocokv1.ChordServiceServer.
type Node struct {
	cocokv1.UnimplementedChordServiceServer

	cfg  NodeConfig
	self *cocokv1.ChordNodeRef
	m    uint8

	mu            sync.RWMutex
	predecessor   *cocokv1.ChordNodeRef
	finger        []*cocokv1.ChordNodeRef // 1-indexed [1..m]
	successorList []*cocokv1.ChordNodeRef
	nextFinger    int

	kvMu   sync.RWMutex
	data   map[string]*storedEntry
	leases map[string]map[string]leaseHolder // key -> clientID -> holder

	connMu sync.Mutex
	conns  map[string]*grpc.ClientConn

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewNode constructs a Chord Node (call Join or CreateRing, then StartStabilizer).
func NewNode(cfg NodeConfig) *Node {
	if cfg.M == 0 || cfg.M > 32 {
		cfg.M = DefaultM
	}
	if cfg.ReplicationFactor <= 0 {
		cfg.ReplicationFactor = DefaultReplication
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = DefaultLeaseTTL
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	id := cfg.NodeID
	if !cfg.UseExplicitID {
		id = naming.HashKey(cfg.WorkerID+"@"+cfg.Addr, cfg.M)
	}
	if cfg.M < 32 {
		mask := uint32((uint64(1) << cfg.M) - 1)
		id &= mask
	}
	self := &cocokv1.ChordNodeRef{
		Id:       id,
		Addr:     cfg.Addr,
		WorkerId: cfg.WorkerID,
	}
	fingers := make([]*cocokv1.ChordNodeRef, cfg.M+1)
	for i := 1; i <= int(cfg.M); i++ {
		fingers[i] = self
	}
	return &Node{
		cfg:           cfg,
		self:          self,
		m:             cfg.M,
		finger:        fingers,
		successorList: []*cocokv1.ChordNodeRef{self},
		nextFinger:    1,
		data:          make(map[string]*storedEntry),
		leases:        make(map[string]map[string]leaseHolder),
		conns:         make(map[string]*grpc.ClientConn),
		stopCh:        make(chan struct{}),
	}
}

// Self returns this node's Chord reference.
func (n *Node) Self() *cocokv1.ChordNodeRef {
	return cloneRef(n.self)
}

// Bits returns the ring bit-width m.
func (n *Node) Bits() uint8 { return n.m }

func (n *Node) getClient(ctx context.Context, addr string) (cocokv1.ChordServiceClient, error) {
	n.connMu.Lock()
	conn, ok := n.conns[addr]
	n.connMu.Unlock()
	if ok {
		return cocokv1.NewChordServiceClient(conn), nil
	}

	var err error
	if n.cfg.Dialer != nil {
		conn, err = n.cfg.Dialer(ctx, addr)
	} else {
		conn, err = rpc.Dial(addr, n.cfg.RPCClientCfg)
	}
	if err != nil {
		return nil, err
	}
	n.connMu.Lock()
	if existing, exists := n.conns[addr]; exists {
		n.connMu.Unlock()
		_ = conn.Close()
		return cocokv1.NewChordServiceClient(existing), nil
	}
	n.conns[addr] = conn
	n.connMu.Unlock()
	return cocokv1.NewChordServiceClient(conn), nil
}

// CreateRing initializes a single-node Chord ring.
func (n *Node) CreateRing() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.predecessor = nil
	for i := 1; i <= int(n.m); i++ {
		n.finger[i] = n.self
	}
	n.successorList = []*cocokv1.ChordNodeRef{n.self}
}

// Join joins an existing Chord ring via bootstrapAddr (or creates a ring if empty).
func (n *Node) Join(ctx context.Context, bootstrapAddr string) error {
	if bootstrapAddr == "" || bootstrapAddr == n.self.Addr {
		n.CreateRing()
		return nil
	}
	cli, err := n.getClient(ctx, bootstrapAddr)
	if err != nil {
		return fmt.Errorf("chord join dial %s: %w", bootstrapAddr, err)
	}
	resp, err := cli.FindSuccessor(ctx, &cocokv1.FindSuccessorRequest{TargetId: n.self.Id})
	if err != nil {
		return fmt.Errorf("chord join find successor: %w", err)
	}
	succ := resp.GetSuccessor()
	if succ == nil {
		return fmt.Errorf("chord join: nil successor")
	}

	n.mu.Lock()
	n.predecessor = nil
	n.finger[1] = cloneRef(succ)
	n.successorList = []*cocokv1.ChordNodeRef{cloneRef(succ)}
	n.mu.Unlock()

	// Refresh successor list & pull keys if needed
	_ = n.Stabilize(ctx)
	return nil
}

// Leave gracefully hands off owned primary keys to successor and closes connections.
func (n *Node) Leave(ctx context.Context) error {
	succ := n.Successor()
	if succ != nil && succ.Addr != n.self.Addr {
		if cli, err := n.getClient(ctx, succ.Addr); err == nil {
			n.kvMu.RLock()
			entries := make([]*storedEntry, 0, len(n.data))
			for _, e := range n.data {
				entries = append(entries, e)
			}
			n.kvMu.RUnlock()
			for _, e := range entries {
				_, _ = cli.ReplicateKey(ctx, &cocokv1.ReplicateKeyRequest{
					Key:     e.key,
					Value:   e.value,
					Version: e.version,
					Crc32C:  e.crc32c,
				})
			}
		}
	}
	n.Stop()
	return nil
}

// StartStabilizer runs periodic stabilize, fix_fingers, check_predecessor, and replica sync.
func (n *Node) StartStabilizer(interval time.Duration) {
	if interval <= 0 {
		interval = 250 * time.Millisecond
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-n.stopCh:
				return
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = n.Stabilize(ctx)
				n.FixFingers(ctx)
				n.CheckPredecessor(ctx)
				n.EnsureReplicas(ctx)
				cancel()
			}
		}
	}()
}

// Stop halts background stabilization and closes cached peer connections.
func (n *Node) Stop() {
	select {
	case <-n.stopCh:
	default:
		close(n.stopCh)
	}
	n.wg.Wait()
	n.connMu.Lock()
	for _, c := range n.conns {
		_ = c.Close()
	}
	n.conns = make(map[string]*grpc.ClientConn)
	n.connMu.Unlock()
}

// Successor returns the immediate successor node.
func (n *Node) Successor() *cocokv1.ChordNodeRef {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if len(n.successorList) > 0 && n.successorList[0] != nil {
		return cloneRef(n.successorList[0])
	}
	return cloneRef(n.finger[1])
}

// SuccessorList returns a copy of the successor list.
func (n *Node) SuccessorList() []*cocokv1.ChordNodeRef {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]*cocokv1.ChordNodeRef, 0, len(n.successorList))
	for _, s := range n.successorList {
		if s != nil {
			out = append(out, cloneRef(s))
		}
	}
	return out
}

// Predecessor returns the predecessor node (or nil).
func (n *Node) Predecessor() *cocokv1.ChordNodeRef {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return cloneRef(n.predecessor)
}

// FingerTable returns a snapshot of the 1-indexed finger table [1..m].
func (n *Node) FingerTable() []*cocokv1.ChordNodeRef {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]*cocokv1.ChordNodeRef, len(n.finger))
	for i := range n.finger {
		out[i] = cloneRef(n.finger[i])
	}
	return out
}

// FindSuccessorLocal resolves targetID across the ring and returns (successor, hops).
func (n *Node) FindSuccessorLocal(ctx context.Context, targetID uint32) (*cocokv1.ChordNodeRef, int32, error) {
	if n.m < 32 {
		targetID &= uint32((uint64(1) << n.m) - 1)
	}
	succ := n.firstLiveSuccessor(ctx)
	if succ == nil {
		succ = cloneRef(n.self)
	}
	if succ.Id == n.self.Id {
		return cloneRef(n.self), 1, nil
	}
	if naming.InHalfOpenInterval(targetID, n.self.Id, succ.Id, n.m) {
		return succ, 1, nil
	}

	cp := n.closestPrecedingNode(targetID)
	if cp == nil || cp.Id == n.self.Id {
		return succ, 1, nil
	}
	cli, err := n.getClient(ctx, cp.Addr)
	if err != nil {
		// Fallback to immediate successor if finger is stale/dead
		if succ.Addr != cp.Addr {
			if sCli, sErr := n.getClient(ctx, succ.Addr); sErr == nil {
				resp, fErr := sCli.FindSuccessor(ctx, &cocokv1.FindSuccessorRequest{TargetId: targetID})
				if fErr == nil {
					return resp.GetSuccessor(), resp.GetHops() + 1, nil
				}
			}
		}
		return succ, 1, nil
	}
	resp, err := cli.FindSuccessor(ctx, &cocokv1.FindSuccessorRequest{TargetId: targetID})
	if err != nil {
		return succ, 1, nil
	}
	return resp.GetSuccessor(), resp.GetHops() + 1, nil
}

func (n *Node) closestPrecedingNode(targetID uint32) *cocokv1.ChordNodeRef {
	n.mu.RLock()
	defer n.mu.RUnlock()
	for i := int(n.m); i >= 1; i-- {
		f := n.finger[i]
		if f == nil || f.Id == n.self.Id {
			continue
		}
		if naming.InOpenInterval(f.Id, n.self.Id, targetID, n.m) {
			return cloneRef(f)
		}
	}
	for i := len(n.successorList) - 1; i >= 0; i-- {
		s := n.successorList[i]
		if s != nil && s.Id != n.self.Id && naming.InOpenInterval(s.Id, n.self.Id, targetID, n.m) {
			return cloneRef(s)
		}
	}
	return cloneRef(n.self)
}

func (n *Node) firstLiveSuccessor(ctx context.Context) *cocokv1.ChordNodeRef {
	list := n.SuccessorList()
	for _, cand := range list {
		if cand == nil {
			continue
		}
		if cand.Addr == n.self.Addr {
			return cloneRef(n.self)
		}
		cli, err := n.getClient(ctx, cand.Addr)
		if err != nil {
			continue
		}
		if _, err := cli.GetPredecessor(ctx, &cocokv1.GetPredecessorRequest{}); err == nil {
			return cand
		}
	}
	return cloneRef(n.self)
}

// Stabilize verifies immediate successor, updates successor list, and notifies successor.
func (n *Node) Stabilize(ctx context.Context) error {
	succ := n.firstLiveSuccessor(ctx)
	if succ == nil {
		succ = cloneRef(n.self)
	}

	if succ.Addr == n.self.Addr {
		if pred := n.Predecessor(); pred != nil && pred.Id != n.self.Id {
			if pCli, err := n.getClient(ctx, pred.Addr); err == nil {
				if _, err := pCli.GetPredecessor(ctx, &cocokv1.GetPredecessorRequest{}); err == nil {
					succ = cloneRef(pred)
				}
			}
		}
	} else {
		if cli, err := n.getClient(ctx, succ.Addr); err == nil {
			if predResp, err := cli.GetPredecessor(ctx, &cocokv1.GetPredecessorRequest{}); err == nil && predResp.GetHasPredecessor() {
				x := predResp.GetPredecessor()
				if x != nil && x.Id != n.self.Id && naming.InOpenInterval(x.Id, n.self.Id, succ.Id, n.m) {
					// Check if x is reachable
					if xCli, err := n.getClient(ctx, x.Addr); err == nil {
						if _, err := xCli.GetPredecessor(ctx, &cocokv1.GetPredecessorRequest{}); err == nil {
							succ = cloneRef(x)
						}
					}
				}
			}
		}
	}

	// Build updated successor list: [succ] + succ.SuccessorList[:DefaultSuccessorCount-1]
	newList := []*cocokv1.ChordNodeRef{cloneRef(succ)}
	if succ.Addr != n.self.Addr {
		if cli, err := n.getClient(ctx, succ.Addr); err == nil {
			if slResp, err := cli.GetSuccessorList(ctx, &cocokv1.GetSuccessorListRequest{}); err == nil {
				for _, s := range slResp.GetSuccessors() {
					if s == nil || s.Id == n.self.Id {
						continue
					}
					if len(newList) >= DefaultSuccessorCount {
						break
					}
					dup := false
					for _, ex := range newList {
						if ex.Id == s.Id {
							dup = true
							break
						}
					}
					if !dup {
						newList = append(newList, cloneRef(s))
					}
				}
			}
			_, _ = cli.Notify(ctx, &cocokv1.NotifyRequest{Candidate: cloneRef(n.self)})
		}
	}

	n.mu.Lock()
	n.finger[1] = cloneRef(succ)
	n.successorList = newList
	n.mu.Unlock()
	return nil
}

// FixFingers refreshes finger entries iteratively (or all in one pass if small m).
func (n *Node) FixFingers(ctx context.Context) {
	n.mu.Lock()
	idx := n.nextFinger
	n.nextFinger++
	if n.nextFinger > int(n.m) {
		n.nextFinger = 1
	}
	n.mu.Unlock()

	n.fixOneFinger(ctx, idx)
}

// FixAllFingers immediately refreshes all m finger entries (helpful in tests/startup).
func (n *Node) FixAllFingers(ctx context.Context) {
	for i := 1; i <= int(n.m); i++ {
		n.fixOneFinger(ctx, i)
	}
}

func (n *Node) fixOneFinger(ctx context.Context, idx int) {
	if idx < 1 || idx > int(n.m) {
		return
	}
	ringMod := uint64(1) << n.m
	offset := uint64(1) << (idx - 1)
	start := uint32((uint64(n.self.Id) + offset) % ringMod)
	succ, _, err := n.FindSuccessorLocal(ctx, start)
	if err != nil || succ == nil {
		return
	}
	n.mu.Lock()
	n.finger[idx] = cloneRef(succ)
	n.mu.Unlock()
}

// CheckPredecessor clears predecessor if it no longer responds.
func (n *Node) CheckPredecessor(ctx context.Context) {
	pred := n.Predecessor()
	if pred == nil || pred.Addr == n.self.Addr {
		return
	}
	cli, err := n.getClient(ctx, pred.Addr)
	if err != nil {
		n.mu.Lock()
		n.predecessor = nil
		n.mu.Unlock()
		return
	}
	if _, err := cli.GetPredecessor(ctx, &cocokv1.GetPredecessorRequest{}); err != nil {
		n.mu.Lock()
		n.predecessor = nil
		n.mu.Unlock()
	}
}

// EnsureReplicas synchronizes local primary keys to the first live backup successor (R=2, FR-13)
// and pulls newly-owned keys when topology shifts.
func (n *Node) EnsureReplicas(ctx context.Context) {
	if n.cfg.ReplicationFactor < 2 {
		return
	}
	backup := n.backupNode(ctx)
	if backup == nil || backup.Addr == n.self.Addr {
		return
	}
	cli, err := n.getClient(ctx, backup.Addr)
	if err != nil {
		return
	}

	pred := n.Predecessor()
	n.kvMu.RLock()
	var toReplicate []*storedEntry
	for _, e := range n.data {
		// Replicate keys for which we are primary (or promoted from replica after predecessor crash)
		keyID := naming.HashKey(e.key, n.m)
		isPrimary := pred == nil || pred.Id == n.self.Id || naming.InHalfOpenInterval(keyID, pred.Id, n.self.Id, n.m)
		if isPrimary {
			e.isReplica = false
			toReplicate = append(toReplicate, e)
		}
	}
	n.kvMu.RUnlock()

	for _, e := range toReplicate {
		_, _ = cli.ReplicateKey(ctx, &cocokv1.ReplicateKeyRequest{
			Key:     e.key,
			Value:   e.value,
			Version: e.version,
			Crc32C:  e.crc32c,
		})
	}
}

func (n *Node) backupNode(ctx context.Context) *cocokv1.ChordNodeRef {
	list := n.SuccessorList()
	for _, s := range list {
		if s == nil || s.Id == n.self.Id {
			continue
		}
		if cli, err := n.getClient(ctx, s.Addr); err == nil {
			if _, err := cli.GetPredecessor(ctx, &cocokv1.GetPredecessorRequest{}); err == nil {
				return s
			}
		}
	}
	return nil
}

// LocalKeyCount returns the number of entries stored locally on this node (primary + replica).
func (n *Node) LocalKeyCount() int {
	n.kvMu.RLock()
	defer n.kvMu.RUnlock()
	return len(n.data)
}

// HasLocalKey checks if key exists locally on this node.
func (n *Node) HasLocalKey(key string) (uint64, bool) {
	n.kvMu.RLock()
	defer n.kvMu.RUnlock()
	e, ok := n.data[key]
	if !ok {
		return 0, false
	}
	return e.version, true
}

// ---------------- gRPC ChordServiceServer implementation ----------------

func (n *Node) FindSuccessor(ctx context.Context, req *cocokv1.FindSuccessorRequest) (*cocokv1.FindSuccessorResponse, error) {
	succ, hops, err := n.FindSuccessorLocal(ctx, req.GetTargetId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "find successor: %v", err)
	}
	return &cocokv1.FindSuccessorResponse{Successor: succ, Hops: hops}, nil
}

func (n *Node) GetPredecessor(_ context.Context, _ *cocokv1.GetPredecessorRequest) (*cocokv1.GetPredecessorResponse, error) {
	pred := n.Predecessor()
	return &cocokv1.GetPredecessorResponse{
		Predecessor:    pred,
		HasPredecessor: pred != nil,
	}, nil
}

func (n *Node) GetSuccessorList(_ context.Context, _ *cocokv1.GetSuccessorListRequest) (*cocokv1.GetSuccessorListResponse, error) {
	return &cocokv1.GetSuccessorListResponse{Successors: n.SuccessorList()}, nil
}

func (n *Node) Notify(_ context.Context, req *cocokv1.NotifyRequest) (*cocokv1.NotifyResponse, error) {
	cand := req.GetCandidate()
	if cand == nil || cand.Id == n.self.Id {
		return &cocokv1.NotifyResponse{Accepted: false}, nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	accepted := false
	if n.predecessor == nil || naming.InOpenInterval(cand.Id, n.predecessor.Id, n.self.Id, n.m) {
		n.predecessor = cloneRef(cand)
		accepted = true
	}
	if len(n.successorList) == 0 || n.successorList[0].Id == n.self.Id {
		n.finger[1] = cloneRef(cand)
		n.successorList = []*cocokv1.ChordNodeRef{cloneRef(cand)}
	}
	return &cocokv1.NotifyResponse{Accepted: accepted}, nil
}

func (n *Node) GetKey(_ context.Context, req *cocokv1.GetKeyRequest) (*cocokv1.GetKeyResponse, error) {
	n.kvMu.Lock()
	defer n.kvMu.Unlock()
	e, ok := n.data[req.GetKey()]
	if !ok {
		return &cocokv1.GetKeyResponse{
			Found:            false,
			ServerTimeUnixNs: time.Now().UnixNano(),
		}, nil
	}
	if req.GetWantLease() && req.GetClientId() != "" {
		n.registerLeaseLocked(req.GetKey(), req.GetClientId(), req.GetClientCallbackAddr())
	}
	cp := make([]byte, len(e.value))
	copy(cp, e.value)
	return &cocokv1.GetKeyResponse{
		Found:            true,
		Value:            cp,
		Version:          e.version,
		Crc32C:           e.crc32c,
		LeaseTtlMs:       n.cfg.LeaseTTL.Milliseconds(),
		ServerTimeUnixNs: time.Now().UnixNano(),
	}, nil
}

func (n *Node) GetBlocks(_ context.Context, req *cocokv1.GetBlocksRequest) (*cocokv1.GetBlocksResponse, error) {
	n.kvMu.Lock()
	defer n.kvMu.Unlock()
	out := make([]*cocokv1.BlockResult, 0, len(req.GetKeys()))
	for _, k := range req.GetKeys() {
		e, ok := n.data[k]
		if !ok {
			out = append(out, &cocokv1.BlockResult{Key: k, Found: false})
			continue
		}
		if req.GetWantLease() && req.GetClientId() != "" {
			n.registerLeaseLocked(k, req.GetClientId(), req.GetClientCallbackAddr())
		}
		cp := make([]byte, len(e.value))
		copy(cp, e.value)
		out = append(out, &cocokv1.BlockResult{
			Key:        k,
			Found:      true,
			Value:      cp,
			Version:    e.version,
			Crc32C:     e.crc32c,
			LeaseTtlMs: n.cfg.LeaseTTL.Milliseconds(),
		})
	}
	return &cocokv1.GetBlocksResponse{
		Blocks:           out,
		ServerTimeUnixNs: time.Now().UnixNano(),
	}, nil
}

func (n *Node) registerLeaseLocked(key, clientID, callbackAddr string) {
	holders, ok := n.leases[key]
	if !ok {
		holders = make(map[string]leaseHolder)
		n.leases[key] = holders
	}
	holders[clientID] = leaseHolder{
		clientID:     clientID,
		callbackAddr: callbackAddr,
		expiresAt:    time.Now().Add(n.cfg.LeaseTTL),
	}
}

func (n *Node) PutKey(ctx context.Context, req *cocokv1.PutKeyRequest) (*cocokv1.PutKeyResponse, error) {
	sum := req.GetCrc32C()
	if sum == 0 {
		sum = wire.ChecksumCRC32C(req.GetValue())
	} else if err := wire.VerifyCRC32C(req.GetValue(), sum); err != nil {
		return nil, status.Error(codes.DataLoss, "put key crc32c mismatch")
	}

	cp := make([]byte, len(req.GetValue()))
	copy(cp, req.GetValue())

	n.kvMu.Lock()
	existing := n.data[req.GetKey()]
	ver := req.GetVersion()
	if existing != nil && ver > 0 && ver < existing.version {
		// Prevent version regression
		n.kvMu.Unlock()
		return &cocokv1.PutKeyResponse{Ok: true, Version: existing.version}, nil
	}
	if ver == 0 {
		if existing != nil {
			ver = existing.version + 1
		} else {
			ver = 1
		}
	}
	n.data[req.GetKey()] = &storedEntry{
		key:       req.GetKey(),
		value:     cp,
		version:   ver,
		crc32c:    sum,
		isReplica: false,
	}

	// Snapshot active lease callbacks before releasing kvMu
	var callbacks []leaseHolder
	if holders, ok := n.leases[req.GetKey()]; ok {
		now := time.Now()
		for cid, h := range holders {
			if now.Before(h.expiresAt) && h.callbackAddr != "" {
				callbacks = append(callbacks, h)
			} else {
				delete(holders, cid)
			}
		}
	}
	n.kvMu.Unlock()

	// Synchronous Primary-Backup replication (R=2, FR-13)
	if req.GetReplicate() && n.cfg.ReplicationFactor >= 2 {
		if backup := n.backupNode(ctx); backup != nil && backup.Addr != n.self.Addr {
			cli, err := n.getClient(ctx, backup.Addr)
			if err != nil {
				return nil, status.Errorf(codes.Unavailable, "backup dial failed: %v", err)
			}
			repResp, err := cli.ReplicateKey(ctx, &cocokv1.ReplicateKeyRequest{
				Key:     req.GetKey(),
				Value:   cp,
				Version: ver,
				Crc32C:  sum,
			})
			if err != nil || !repResp.GetOk() {
				return nil, status.Errorf(codes.Unavailable, "synchronous backup replication failed: %v", err)
			}
		}
	}

	// Fire invalidation callbacks to lease holders (PRD 8.1)
	for _, h := range callbacks {
		if h.callbackAddr == n.self.Addr {
			if n.cfg.OnInvalidate != nil {
				n.cfg.OnInvalidate(req.GetKey(), ver)
			}
			continue
		}
		if cli, err := n.getClient(ctx, h.callbackAddr); err == nil {
			cbCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
			_, _ = cli.InvalidateLease(cbCtx, &cocokv1.InvalidateLeaseRequest{
				Key:        req.GetKey(),
				NewVersion: ver,
			})
			cancel()
		}
	}

	return &cocokv1.PutKeyResponse{Ok: true, Version: ver}, nil
}

func (n *Node) ReplicateKey(_ context.Context, req *cocokv1.ReplicateKeyRequest) (*cocokv1.ReplicateKeyResponse, error) {
	if req.GetCrc32C() != 0 {
		if err := wire.VerifyCRC32C(req.GetValue(), req.GetCrc32C()); err != nil {
			return nil, status.Error(codes.DataLoss, "replicate crc32c mismatch")
		}
	}
	cp := make([]byte, len(req.GetValue()))
	copy(cp, req.GetValue())

	n.kvMu.Lock()
	existing := n.data[req.GetKey()]
	if existing != nil && req.GetVersion() < existing.version {
		n.kvMu.Unlock()
		return &cocokv1.ReplicateKeyResponse{Ok: true}, nil
	}
	n.data[req.GetKey()] = &storedEntry{
		key:       req.GetKey(),
		value:     cp,
		version:   req.GetVersion(),
		crc32c:    req.GetCrc32C(),
		isReplica: true,
	}
	n.kvMu.Unlock()
	return &cocokv1.ReplicateKeyResponse{Ok: true}, nil
}

func (n *Node) DeleteKey(ctx context.Context, req *cocokv1.DeleteKeyRequest) (*cocokv1.DeleteKeyResponse, error) {
	n.kvMu.Lock()
	delete(n.data, req.GetKey())
	delete(n.leases, req.GetKey())
	n.kvMu.Unlock()
	if req.GetReplicate() && n.cfg.ReplicationFactor >= 2 {
		if backup := n.backupNode(ctx); backup != nil && backup.Addr != n.self.Addr {
			if cli, err := n.getClient(ctx, backup.Addr); err == nil {
				_, _ = cli.DeleteKey(ctx, &cocokv1.DeleteKeyRequest{Key: req.GetKey(), Replicate: false})
			}
		}
	}
	return &cocokv1.DeleteKeyResponse{Ok: true}, nil
}

func (n *Node) CheckVersion(_ context.Context, req *cocokv1.CheckVersionRequest) (*cocokv1.CheckVersionResponse, error) {
	n.kvMu.Lock()
	defer n.kvMu.Unlock()
	e, ok := n.data[req.GetKey()]
	if !ok {
		return &cocokv1.CheckVersionResponse{Found: false, Valid: false}, nil
	}
	valid := e.version == req.GetKnownVersion()
	if valid && req.GetClientId() != "" {
		n.registerLeaseLocked(req.GetKey(), req.GetClientId(), req.GetClientCallbackAddr())
	}
	return &cocokv1.CheckVersionResponse{
		Found:          true,
		Valid:          valid,
		CurrentVersion: e.version,
		LeaseTtlMs:     n.cfg.LeaseTTL.Milliseconds(),
	}, nil
}

func (n *Node) TransferKeys(_ context.Context, req *cocokv1.TransferKeysRequest) (*cocokv1.TransferKeysResponse, error) {
	n.kvMu.RLock()
	defer n.kvMu.RUnlock()
	var entries []*cocokv1.KeyEntry
	for _, e := range n.data {
		kid := naming.HashKey(e.key, n.m)
		inRange := false
		if req.GetInclusiveEnd() {
			inRange = naming.InHalfOpenInterval(kid, req.GetStartId(), req.GetEndId(), n.m)
		} else {
			inRange = naming.InOpenInterval(kid, req.GetStartId(), req.GetEndId(), n.m)
		}
		if inRange {
			cp := make([]byte, len(e.value))
			copy(cp, e.value)
			entries = append(entries, &cocokv1.KeyEntry{
				Key:     e.key,
				Value:   cp,
				Version: e.version,
				Crc32C:  e.crc32c,
			})
		}
	}
	return &cocokv1.TransferKeysResponse{Entries: entries}, nil
}

func (n *Node) InvalidateLease(_ context.Context, req *cocokv1.InvalidateLeaseRequest) (*cocokv1.InvalidateLeaseResponse, error) {
	if n.cfg.OnInvalidate != nil {
		n.cfg.OnInvalidate(req.GetKey(), req.GetNewVersion())
	}
	return &cocokv1.InvalidateLeaseResponse{Acknowledged: true}, nil
}

func cloneRef(r *cocokv1.ChordNodeRef) *cocokv1.ChordNodeRef {
	if r == nil {
		return nil
	}
	return &cocokv1.ChordNodeRef{
		Id:       r.Id,
		Addr:     r.Addr,
		WorkerId: r.WorkerId,
	}
}
