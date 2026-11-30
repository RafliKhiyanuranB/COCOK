package chord

import (
	"context"
	"fmt"
	"sync"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/cache"
	"github.com/cocok/cocok/internal/naming"
	"github.com/cocok/cocok/internal/rpc"
	"github.com/cocok/cocok/internal/wire"
	"google.golang.org/grpc"
)

// Client provides high-level Chord DHT operations with:
//   - L2 Block Cache (LRU, read lease, callback invalidation, check-on-use)
//   - Primary lookup via Chord finger routing + automatic backup failover
//   - Monotonic versioned reads per key
//   - Implementation of job.ModelStore
type Client struct {
	clientID     string
	callbackAddr string
	m            uint8
	dialer       DialFunc
	rpcCfg       rpc.ClientConfig
	blockCache   *cache.BlockCache

	mu             sync.Mutex
	seeds          []string
	conns          map[string]*grpc.ClientConn
	maxSeenVersion map[string]uint64
	onInvalidate   func(key string)
}

// ClientConfig configures a Chord DHT client.
type ClientConfig struct {
	ClientID       string
	CallbackAddr   string
	SeedAddrs      []string
	M              uint8
	BlockCacheSize int
	Dialer         DialFunc
	RPCClientCfg   rpc.ClientConfig
	OnInvalidate   func(key string)
}

// NewClient creates a Chord Client with an L2 BlockCache.
func NewClient(cfg ClientConfig) *Client {
	if cfg.M == 0 || cfg.M > 32 {
		cfg.M = DefaultM
	}
	if cfg.BlockCacheSize <= 0 {
		cfg.BlockCacheSize = 2048
	}
	seeds := make([]string, len(cfg.SeedAddrs))
	copy(seeds, cfg.SeedAddrs)
	return &Client{
		clientID:       cfg.ClientID,
		callbackAddr:   cfg.CallbackAddr,
		m:              cfg.M,
		dialer:         cfg.Dialer,
		rpcCfg:         cfg.RPCClientCfg,
		blockCache:     cache.NewBlockCache(cfg.BlockCacheSize),
		seeds:          seeds,
		conns:          make(map[string]*grpc.ClientConn),
		maxSeenVersion: make(map[string]uint64),
		onInvalidate:   cfg.OnInvalidate,
	}
}

// UpdateSeeds updates the known Chord bootstrap addresses (e.g., from Heartbeat peers).
func (c *Client) UpdateSeeds(addrs []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seeds = append([]string(nil), addrs...)
}

// SetMaxClockOffset forwards the maximum observed cluster clock skew to L2 BlockCache.
func (c *Client) SetMaxClockOffset(d time.Duration) {
	c.blockCache.SetMaxClockOffset(d)
}

// HandleInvalidate removes key from the L2 BlockCache (called by InvalidateLease RPC).
func (c *Client) HandleInvalidate(key string) {
	c.blockCache.Invalidate(key)
	if c.onInvalidate != nil {
		c.onInvalidate(key)
	}
}

// BlockCache returns the underlying L2 BlockCache for stats & testing.
func (c *Client) BlockCache() *cache.BlockCache {
	return c.blockCache
}

// Close closes cached gRPC connections.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, conn := range c.conns {
		_ = conn.Close()
	}
	c.conns = make(map[string]*grpc.ClientConn)
}

func (c *Client) dialAddr(ctx context.Context, addr string) (cocokv1.ChordServiceClient, error) {
	c.mu.Lock()
	conn, ok := c.conns[addr]
	c.mu.Unlock()
	if ok {
		return cocokv1.NewChordServiceClient(conn), nil
	}
	var err error
	if c.dialer != nil {
		conn, err = c.dialer(ctx, addr)
	} else {
		conn, err = rpc.Dial(addr, c.rpcCfg)
	}
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if existing, exists := c.conns[addr]; exists {
		c.mu.Unlock()
		_ = conn.Close()
		return cocokv1.NewChordServiceClient(existing), nil
	}
	c.conns[addr] = conn
	c.mu.Unlock()
	return cocokv1.NewChordServiceClient(conn), nil
}

func (c *Client) lookupOwner(ctx context.Context, key string) (*cocokv1.ChordNodeRef, error) {
	keyID := naming.HashKey(key, c.m)
	c.mu.Lock()
	seeds := append([]string(nil), c.seeds...)
	c.mu.Unlock()
	for _, s := range seeds {
		if s == "" {
			continue
		}
		cli, err := c.dialAddr(ctx, s)
		if err != nil {
			continue
		}
		resp, err := cli.FindSuccessor(ctx, &cocokv1.FindSuccessorRequest{TargetId: keyID})
		if err == nil && resp.GetSuccessor() != nil {
			return resp.GetSuccessor(), nil
		}
	}
	return nil, fmt.Errorf("chord client: no reachable seed to locate key %q", key)
}

// Put writes a key to its Chord primary with synchronous backup replication (R=2).
func (c *Client) Put(ctx context.Context, key string, value []byte, version uint64) error {
	owner, err := c.lookupOwner(ctx, key)
	if err != nil {
		return err
	}
	cli, err := c.dialAddr(ctx, owner.Addr)
	if err != nil {
		return err
	}
	sum := wire.ChecksumCRC32C(value)
	resp, err := cli.PutKey(ctx, &cocokv1.PutKeyRequest{
		Key:       key,
		Value:     value,
		Version:   version,
		Crc32C:    sum,
		Replicate: true,
	})
	if err != nil {
		return err
	}
	if !resp.GetOk() {
		return fmt.Errorf("chord put failed for key %q", key)
	}
	c.recordSeenVersion(key, resp.GetVersion())
	return nil
}

// Delete removes a key and its backup replica from Chord.
func (c *Client) Delete(ctx context.Context, key string) error {
	owner, err := c.lookupOwner(ctx, key)
	if err != nil {
		return err
	}
	cli, err := c.dialAddr(ctx, owner.Addr)
	if err != nil {
		return err
	}
	_, err = cli.DeleteKey(ctx, &cocokv1.DeleteKeyRequest{Key: key, Replicate: true})
	c.blockCache.Invalidate(key)
	return err
}

// Get implements job.ModelStore.Get using the L2 BlockCache + Chord lookup.
func (c *Client) Get(ctx context.Context, key string) ([]byte, uint64, bool, error) {
	val, ver, found, _, err := c.GetWithSource(ctx, key)
	return val, ver, found, err
}

// GetWithSource reads key via L2 BlockCache (returning source "lease" or "chord"),
// handles check-on-use after lease expiration, and falls back to backup replicas on primary failure.
func (c *Client) GetWithSource(ctx context.Context, key string) (val []byte, version uint64, found bool, source string, err error) {
	ent, state := c.blockCache.Lookup(key)
	if state == cache.BlockLeaseValid {
		c.recordSeenVersion(key, ent.Version)
		cp := make([]byte, len(ent.Value))
		copy(cp, ent.Value)
		return cp, ent.Version, true, "lease", nil
	}

	owner, err := c.lookupOwner(ctx, key)
	if err != nil {
		return nil, 0, false, "chord", err
	}

	if state == cache.BlockLeaseExpired {
		if cli, derr := c.dialAddr(ctx, owner.Addr); derr == nil {
			cv, cerr := cli.CheckVersion(ctx, &cocokv1.CheckVersionRequest{
				Key:                key,
				KnownVersion:       ent.Version,
				ClientId:           c.clientID,
				ClientCallbackAddr: c.callbackAddr,
			})
			if cerr == nil && cv.GetFound() && cv.GetValid() {
				ttl := time.Duration(cv.GetLeaseTtlMs()) * time.Millisecond
				if ttl <= 0 {
					ttl = DefaultLeaseTTL
				}
				c.blockCache.RenewLease(key, ent.Version, ttl)
				cp := make([]byte, len(ent.Value))
				copy(cp, ent.Value)
				return cp, ent.Version, true, "lease", nil
			}
		}
	}

	// Fetch from primary, or fallback to successor list / backup replicas if primary fails
	resp, err := c.fetchFromOwnerOrBackup(ctx, owner, key)
	if err != nil {
		return nil, 0, false, "chord", err
	}
	if !resp.GetFound() {
		return nil, 0, false, "chord", nil
	}
	if resp.GetCrc32C() != 0 {
		if verr := wire.VerifyCRC32C(resp.GetValue(), resp.GetCrc32C()); verr != nil {
			return nil, 0, false, "chord", verr
		}
	}
	// Monotonic reads guard: never accept an older version than previously observed
	if prev := c.maxSeen(key); resp.GetVersion() < prev {
		return nil, 0, false, "chord", fmt.Errorf("monotonic read violation on %q: got v%d < seen v%d", key, resp.GetVersion(), prev)
	}
	c.recordSeenVersion(key, resp.GetVersion())

	ttl := time.Duration(resp.GetLeaseTtlMs()) * time.Millisecond
	if ttl <= 0 {
		ttl = DefaultLeaseTTL
	}
	c.blockCache.Put(key, resp.GetValue(), resp.GetVersion(), ttl)

	cp := make([]byte, len(resp.GetValue()))
	copy(cp, resp.GetValue())
	return cp, resp.GetVersion(), true, "chord", nil
}

// GetBlocks fetches multiple keys grouped by owner node (PRD 7.2), checking L2 cache first.
func (c *Client) GetBlocks(ctx context.Context, keys []string) (map[string][]byte, string, error) {
	out := make(map[string][]byte, len(keys))
	byOwner := make(map[string][]string)
	usedLease := false
	usedChord := false

	for _, k := range keys {
		ent, state := c.blockCache.Lookup(k)
		if state == cache.BlockLeaseValid {
			usedLease = true
			cp := make([]byte, len(ent.Value))
			copy(cp, ent.Value)
			out[k] = cp
			continue
		}
		owner, err := c.lookupOwner(ctx, k)
		if err != nil {
			return nil, "chord", err
		}
		byOwner[owner.Addr] = append(byOwner[owner.Addr], k)
	}

	for ownerAddr, ownerKeys := range byOwner {
		usedChord = true
		cli, err := c.dialAddr(ctx, ownerAddr)
		var resp *cocokv1.GetBlocksResponse
		if err == nil {
			resp, err = cli.GetBlocks(ctx, &cocokv1.GetBlocksRequest{
				Keys:               ownerKeys,
				ClientId:           c.clientID,
				ClientCallbackAddr: c.callbackAddr,
				WantLease:          true,
			})
		}
		if err == nil && resp != nil {
			for _, blk := range resp.GetBlocks() {
				if !blk.GetFound() {
					continue
				}
				if blk.GetCrc32C() != 0 {
					if verr := wire.VerifyCRC32C(blk.GetValue(), blk.GetCrc32C()); verr != nil {
						continue
					}
				}
				ttl := time.Duration(blk.GetLeaseTtlMs()) * time.Millisecond
				if ttl <= 0 {
					ttl = DefaultLeaseTTL
				}
				c.recordSeenVersion(blk.GetKey(), blk.GetVersion())
				c.blockCache.Put(blk.GetKey(), blk.GetValue(), blk.GetVersion(), ttl)
				out[blk.GetKey()] = blk.GetValue()
			}
			continue
		}
		// Fallback per key to backup replicas if batch call to primary failed
		for _, k := range ownerKeys {
			v, _, found, _, ferr := c.GetWithSource(ctx, k)
			if ferr == nil && found {
				out[k] = v
			}
		}
	}

	src := "chord"
	if usedLease && !usedChord {
		src = "lease"
	}
	return out, src, nil
}

func (c *Client) fetchFromOwnerOrBackup(ctx context.Context, owner *cocokv1.ChordNodeRef, key string) (*cocokv1.GetKeyResponse, error) {
	req := &cocokv1.GetKeyRequest{
		Key:                key,
		ClientId:           c.clientID,
		ClientCallbackAddr: c.callbackAddr,
		WantLease:          true,
	}

	if cli, err := c.dialAddr(ctx, owner.Addr); err == nil {
		if resp, err := cli.GetKey(ctx, req); err == nil && resp.GetFound() {
			return resp, nil
		} else if err == nil && !resp.GetFound() {
			// Also probe successor/backup if primary just came up without key yet
			if bResp, ok := c.probeBackupSeeds(ctx, owner.Addr, req); ok {
				return bResp, nil
			}
			return resp, nil
		}
	}

	// Primary unreachable -> try any reachable peer's successor list or known seeds holding backup
	if bResp, ok := c.probeBackupSeeds(ctx, owner.Addr, req); ok {
		return bResp, nil
	}
	return nil, fmt.Errorf("chord: primary %s and backups unreachable for key %q", owner.Addr, key)
}

func (c *Client) probeBackupSeeds(ctx context.Context, skipAddr string, req *cocokv1.GetKeyRequest) (*cocokv1.GetKeyResponse, bool) {
	c.mu.Lock()
	seeds := append([]string(nil), c.seeds...)
	c.mu.Unlock()

	for _, s := range seeds {
		if s == "" || s == skipAddr {
			continue
		}
		cli, err := c.dialAddr(ctx, s)
		if err != nil {
			continue
		}
		if sl, err := cli.GetSuccessorList(ctx, &cocokv1.GetSuccessorListRequest{}); err == nil {
			for _, cand := range sl.GetSuccessors() {
				if cand.Addr == "" || cand.Addr == skipAddr {
					continue
				}
				if bCli, err := c.dialAddr(ctx, cand.Addr); err == nil {
					if resp, err := bCli.GetKey(ctx, req); err == nil && resp.GetFound() {
						return resp, true
					}
				}
			}
		}
		if resp, err := cli.GetKey(ctx, req); err == nil && resp.GetFound() {
			return resp, true
		}
	}
	return nil, false
}

func (c *Client) recordSeenVersion(key string, v uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v > c.maxSeenVersion[key] {
		c.maxSeenVersion[key] = v
	}
}

func (c *Client) maxSeen(key string) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.maxSeenVersion[key]
}
