// Package worker implements the COCOK Worker node runtime:
//   - Hosts WorkerService, ChordService, and standby MasterService on one gRPC endpoint
//   - Executes MapReduce + Ring All-Pairs jobs via isolated MPI communicators
//   - Sends periodic Heartbeats with 4-timestamp NTP RTT/offset estimation
//   - Runs Bully leader election upon 3 consecutive missed heartbeats to Master (FR-12)
package worker

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/chord"
	"github.com/cocok/cocok/internal/job"
	"github.com/cocok/cocok/internal/master"
	"github.com/cocok/cocok/internal/mpi"
	"github.com/cocok/cocok/internal/rpc"
	cocoksync "github.com/cocok/cocok/internal/sync"
	"github.com/cocok/cocok/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// DialFunc dials a peer or master gRPC address.
type DialFunc func(ctx context.Context, addr string) (*grpc.ClientConn, error)

// Config configures a COCOK Worker node.
type Config struct {
	WorkerID          string
	GrpcAddr          string
	MasterAddr        string
	ChordSeedAddr     string
	ChordM            uint8
	ReplicationFactor int
	Attributes        map[string]string
	HeartbeatInterval time.Duration
	MissedMasterLimit int
	SharedToken       string
	Logger            *slog.Logger
	Dialer            DialFunc
	JobRegistry       *job.Registry
	EnableStandby     bool
	AbortBeforeCommit bool
	Lamport           *cocoksync.LamportClock
	VectorClock       *cocoksync.VectorClock
	Faults            *rpc.FaultInjector
}

type taskHandle struct {
	cancel    context.CancelFunc
	mailbox   *mpi.Mailbox
	transport *mpi.GRPCTransport
}

// Node is a full COCOK Worker hosting WorkerService, ChordService, and optional standby MasterService.
type Node struct {
	cocokv1.UnimplementedWorkerServiceServer

	cfg        Config
	chordNode  *chord.Node
	chordCli   *chord.Client
	standbyMst *master.Server
	registry   *job.Registry

	mu           sync.Mutex
	masterAddr   string
	peers        []*cocokv1.WorkerInfo
	missedBeats  int
	inElection   bool
	electionTerm int64
	lastRTTMs    float64
	lastOffsetMs float64
	tasks        map[string]*taskHandle // key: jobID|attempt
	activeTasks  atomic.Int32
	conns        map[string]*grpc.ClientConn

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// DefaultAttributes collects host system attributes plus user-supplied custom attributes.
func DefaultAttributes(custom map[string]string) map[string]string {
	attrs := map[string]string{
		"cpu_cores": strconv.Itoa(runtime.NumCPU()),
		"memory_gb": "8", // portable default without CGO syscalls
		"os":        runtime.GOOS,
		"arch":      runtime.GOARCH,
	}
	if host, err := os.Hostname(); err == nil && host != "" {
		attrs["hostname"] = host
	}
	for k, v := range custom {
		attrs[k] = v
	}
	return attrs
}

// NewNode creates a Worker Node ready to be registered on a gRPC server.
func NewNode(cfg Config) *Node {
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 2 * time.Second
	}
	if cfg.MissedMasterLimit <= 0 {
		cfg.MissedMasterLimit = 3
	}
	if cfg.ChordM == 0 {
		cfg.ChordM = chord.DefaultM
	}
	if cfg.ReplicationFactor <= 0 {
		cfg.ReplicationFactor = chord.DefaultReplication
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Lamport == nil {
		cfg.Lamport = &cocoksync.LamportClock{}
	}
	if cfg.VectorClock == nil {
		cfg.VectorClock = cocoksync.NewVectorClock(cfg.WorkerID)
	}
	if cfg.JobRegistry == nil {
		cfg.JobRegistry = job.NewRegistry()
	}
	cfg.Attributes = DefaultAttributes(cfg.Attributes)

	rpcCliCfg := rpc.ClientConfig{
		ClientID:    cfg.WorkerID,
		Lamport:     cfg.Lamport,
		VectorClock: cfg.VectorClock,
		SharedToken: cfg.SharedToken,
		Logger:      cfg.Logger,
	}

	var chordCli *chord.Client
	chordNode := chord.NewNode(chord.NodeConfig{
		WorkerID:          cfg.WorkerID,
		Addr:              cfg.GrpcAddr,
		M:                 cfg.ChordM,
		ReplicationFactor: cfg.ReplicationFactor,
		Logger:            cfg.Logger,
		RPCClientCfg:      rpcCliCfg,
		Dialer:            chord.DialFunc(cfg.Dialer),
		OnInvalidate: func(key string, _ uint64) {
			if chordCli != nil {
				chordCli.HandleInvalidate(key)
			}
		},
	})

	chordCli = chord.NewClient(chord.ClientConfig{
		ClientID:     cfg.WorkerID,
		CallbackAddr: cfg.GrpcAddr,
		SeedAddrs:    []string{cfg.GrpcAddr},
		M:            cfg.ChordM,
		RPCClientCfg: rpcCliCfg,
		Dialer:       chord.DialFunc(cfg.Dialer),
	})

	var standby *master.Server
	if cfg.EnableStandby {
		standby = master.NewServer(master.Config{
			MasterID:          cfg.WorkerID,
			MasterAddr:        cfg.GrpcAddr,
			Role:              cocokv1.NodeRole_NODE_ROLE_ACTING_MASTER,
			Active:            false,
			HeartbeatInterval: cfg.HeartbeatInterval,
			MissedLimit:       cfg.MissedMasterLimit,
			Logger:            cfg.Logger,
			RPCClientCfg:      rpcCliCfg,
			Dialer:            master.DialFunc(cfg.Dialer),
		})
	}

	return &Node{
		cfg:        cfg,
		chordNode:  chordNode,
		chordCli:   chordCli,
		standbyMst: standby,
		registry:   cfg.JobRegistry,
		masterAddr: cfg.MasterAddr,
		tasks:      make(map[string]*taskHandle),
		conns:      make(map[string]*grpc.ClientConn),
		stopCh:     make(chan struct{}),
	}
}

// RegisterServices attaches WorkerService, ChordService, and optional standby MasterService to srv.
func (n *Node) RegisterServices(srv *grpc.Server) {
	cocokv1.RegisterWorkerServiceServer(srv, n)
	cocokv1.RegisterChordServiceServer(srv, n.chordNode)
	if n.standbyMst != nil {
		cocokv1.RegisterMasterServiceServer(srv, n.standbyMst)
	}
}

// ChordNode returns the embedded Chord DHT node.
func (n *Node) ChordNode() *chord.Node { return n.chordNode }

// ChordClient returns the L2-cached Chord client.
func (n *Node) ChordClient() *chord.Client { return n.chordCli }

// StandbyMaster returns the standby Master server (nil if disabled).
func (n *Node) StandbyMaster() *master.Server { return n.standbyMst }

// CurrentMasterAddr returns the worker's currently known Master gRPC address.
func (n *Node) CurrentMasterAddr() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.masterAddr
}

// Start registers with the Master, joins the Chord ring, and starts Heartbeat & Chord stabilizer loops.
func (n *Node) Start(ctx context.Context) error {
	if n.standbyMst != nil {
		n.standbyMst.Start()
	}

	var seedPeers []*cocokv1.WorkerInfo
	if n.cfg.MasterAddr != "" {
		cli, err := n.getMasterClient(ctx, n.cfg.MasterAddr)
		if err != nil {
			return fmt.Errorf("worker dial master %s: %w", n.cfg.MasterAddr, err)
		}
		regResp, err := cli.RegisterWorker(ctx, &cocokv1.RegisterWorkerRequest{
			WorkerId:   n.cfg.WorkerID,
			ChordId:    n.chordNode.Self().Id,
			GrpcAddr:   n.cfg.GrpcAddr,
			Attributes: n.cfg.Attributes,
		})
		if err != nil {
			return fmt.Errorf("worker register: %w", err)
		}
		seedPeers = regResp.GetPeers()
		n.updatePeers(seedPeers)
	}

	// Join Chord ring via explicitly configured seed or any registered peer
	chordBootstrap := n.cfg.ChordSeedAddr
	if chordBootstrap == "" {
		for _, p := range seedPeers {
			if p.GrpcAddr != "" && p.GrpcAddr != n.cfg.GrpcAddr && p.Status != cocokv1.WorkerStatus_WORKER_STATUS_DEAD {
				chordBootstrap = p.GrpcAddr
				break
			}
		}
	}
	if err := n.chordNode.Join(ctx, chordBootstrap); err != nil {
		return fmt.Errorf("chord join: %w", err)
	}
	n.chordNode.StartStabilizer(250 * time.Millisecond)

	if n.cfg.MasterAddr != "" {
		n.wg.Add(1)
		go n.heartbeatLoop()
	}
	return nil
}

// Stop stops background loops, Chord stabilizer, standby master, and cached connections.
func (n *Node) Stop() {
	select {
	case <-n.stopCh:
	default:
		close(n.stopCh)
	}
	n.wg.Wait()
	n.chordNode.Stop()
	n.chordCli.Close()
	if n.standbyMst != nil {
		n.standbyMst.Stop()
	}
	n.mu.Lock()
	for _, th := range n.tasks {
		th.cancel()
		th.mailbox.Close()
		if th.transport != nil {
			th.transport.Close()
		}
	}
	n.tasks = make(map[string]*taskHandle)
	for _, c := range n.conns {
		_ = c.Close()
	}
	n.conns = make(map[string]*grpc.ClientConn)
	n.mu.Unlock()
}

func (n *Node) getConn(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	n.mu.Lock()
	conn, ok := n.conns[addr]
	n.mu.Unlock()
	if ok {
		return conn, nil
	}

	rpcCfg := rpc.ClientConfig{
		ClientID:       n.cfg.WorkerID,
		Lamport:        n.cfg.Lamport,
		VectorClock:    n.cfg.VectorClock,
		SharedToken:    n.cfg.SharedToken,
		Logger:         n.cfg.Logger,
		DefaultTimeout: 3 * time.Second,
		MaxRetries:     1, // keep heartbeat & election failure detection responsive
	}
	var err error
	if n.cfg.Dialer != nil {
		conn, err = n.cfg.Dialer(ctx, addr)
	} else {
		conn, err = rpc.Dial(addr, rpcCfg)
	}
	if err != nil {
		return nil, err
	}
	n.mu.Lock()
	if existing, exists := n.conns[addr]; exists {
		n.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	n.conns[addr] = conn
	n.mu.Unlock()
	return conn, nil
}

func (n *Node) getMasterClient(ctx context.Context, addr string) (cocokv1.MasterServiceClient, error) {
	conn, err := n.getConn(ctx, addr)
	if err != nil {
		return nil, err
	}
	return cocokv1.NewMasterServiceClient(conn), nil
}

func (n *Node) getWorkerClient(ctx context.Context, addr string) (cocokv1.WorkerServiceClient, error) {
	conn, err := n.getConn(ctx, addr)
	if err != nil {
		return nil, err
	}
	return cocokv1.NewWorkerServiceClient(conn), nil
}

func (n *Node) dropConn(addr string) {
	n.mu.Lock()
	if c, ok := n.conns[addr]; ok {
		delete(n.conns, addr)
		_ = c.Close()
	}
	n.mu.Unlock()
}

func (n *Node) updatePeers(peers []*cocokv1.WorkerInfo) {
	n.mu.Lock()
	n.peers = peers
	n.mu.Unlock()

	seeds := []string{n.cfg.GrpcAddr}
	for _, p := range peers {
		if p != nil && p.GrpcAddr != "" && p.GrpcAddr != n.cfg.GrpcAddr && p.Status != cocokv1.WorkerStatus_WORKER_STATUS_DEAD {
			seeds = append(seeds, p.GrpcAddr)
		}
	}
	n.chordCli.UpdateSeeds(seeds)
}

func (n *Node) heartbeatLoop() {
	defer n.wg.Done()
	ticker := time.NewTicker(n.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.sendOneHeartbeat()
		}
	}
}

func (n *Node) sendOneHeartbeat() {
	n.mu.Lock()
	mAddr := n.masterAddr
	lastRTT := n.lastRTTMs
	lastOff := n.lastOffsetMs
	n.mu.Unlock()
	if mAddr == "" {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.HeartbeatInterval)
	defer cancel()

	t1 := time.Now().UnixNano()
	cli, err := n.getMasterClient(ctx, mAddr)
	var resp *cocokv1.HeartbeatResponse
	if err == nil {
		resp, err = cli.Heartbeat(ctx, &cocokv1.HeartbeatRequest{
			WorkerId:         n.cfg.WorkerID,
			WorkerSendUnixNs: t1,
			Status:           cocokv1.WorkerStatus_WORKER_STATUS_ALIVE,
			ActiveTasks:      n.activeTasks.Load(),
			GrpcAddr:         n.cfg.GrpcAddr,
			ChordId:          n.chordNode.Self().Id,
			Attributes:       n.cfg.Attributes,
			LastRttMs:        lastRTT,
			LastOffsetMs:     lastOff,
		})
	}
	t4 := time.Now().UnixNano()

	if err != nil {
		n.dropConn(mAddr)
		n.mu.Lock()
		n.missedBeats++
		missed := n.missedBeats
		canElect := n.standbyMst != nil && !n.inElection && missed >= n.cfg.MissedMasterLimit
		n.mu.Unlock()
		n.cfg.Logger.Warn("heartbeat to master failed", "worker_id", n.cfg.WorkerID, "master", mAddr, "missed", missed, "err", err)
		if canElect {
			go n.StartBullyElection()
		}
		return
	}

	rttMs, offsetMs := cocoksync.EstimateRTTAndOffset(
		resp.GetWorkerSendUnixNs(),
		resp.GetMasterRecvUnixNs(),
		resp.GetMasterSendUnixNs(),
		t4,
	)

	n.mu.Lock()
	n.missedBeats = 0
	n.lastRTTMs = rttMs
	n.lastOffsetMs = offsetMs
	n.mu.Unlock()

	if resp.GetMaxObservedOffsetMs() > 0 {
		n.chordCli.SetMaxClockOffset(time.Duration(resp.GetMaxObservedOffsetMs()) * time.Millisecond)
	}
	n.updatePeers(resp.GetPeers())
}

// StartBullyElection executes the Bully leader election algorithm among live peers (FR-12).
// Higher WorkerID bullies lower-ID candidates; the highest live WorkerID becomes Acting Master.
func (n *Node) StartBullyElection() {
	n.mu.Lock()
	if n.inElection {
		n.mu.Unlock()
		return
	}
	n.inElection = true
	n.electionTerm++
	term := n.electionTerm
	peers := append([]*cocokv1.WorkerInfo(nil), n.peers...)
	n.mu.Unlock()

	defer func() {
		n.mu.Lock()
		n.inElection = false
		n.mu.Unlock()
	}()

	n.cfg.Logger.Info("starting Bully election", "worker_id", n.cfg.WorkerID, "term", term)

	var higher []*cocokv1.WorkerInfo
	for _, p := range peers {
		if p != nil && p.WorkerId > n.cfg.WorkerID && p.Status != cocokv1.WorkerStatus_WORKER_STATUS_DEAD && p.GrpcAddr != "" {
			higher = append(higher, p)
		}
	}

	gotOK := false
	if len(higher) > 0 {
		var mu sync.Mutex
		var wg sync.WaitGroup
		for _, p := range higher {
			wg.Add(1)
			go func(peer *cocokv1.WorkerInfo) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
				defer cancel()
				cli, err := n.getWorkerClient(ctx, peer.GrpcAddr)
				if err != nil {
					return
				}
				resp, err := cli.BullyElection(ctx, &cocokv1.BullyElectionRequest{
					CandidateId:   n.cfg.WorkerID,
					CandidateAddr: n.cfg.GrpcAddr,
					Term:          term,
				})
				if err == nil && resp.GetOk() {
					mu.Lock()
					gotOK = true
					mu.Unlock()
				}
			}(p)
		}
		wg.Wait()
	}

	if gotOK {
		// Wait for higher-ID coordinator announcement
		select {
		case <-time.After(2 * time.Second):
		case <-n.stopCh:
			return
		}
		n.mu.Lock()
		recovered := n.missedBeats == 0
		n.mu.Unlock()
		if !recovered {
			// Higher node failed before announcing; retry election
			go n.StartBullyElection()
		}
		return
	}

	// No higher live peer answered -> this node wins the Bully election!
	if n.standbyMst == nil {
		return
	}
	n.standbyMst.Activate(peers)

	n.mu.Lock()
	n.masterAddr = n.cfg.GrpcAddr
	n.missedBeats = 0
	n.mu.Unlock()

	for _, p := range peers {
		if p == nil || p.GrpcAddr == "" || p.GrpcAddr == n.cfg.GrpcAddr {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		if cli, err := n.getWorkerClient(ctx, p.GrpcAddr); err == nil {
			_, _ = cli.BullyCoordinator(ctx, &cocokv1.BullyCoordinatorRequest{
				LeaderId:   n.cfg.WorkerID,
				LeaderAddr: n.cfg.GrpcAddr,
				Term:       term,
				Peers:      peers,
			})
		}
		cancel()
	}
}

// ---------------- WorkerServiceServer RPC handlers ----------------

func taskKey(jobID string, attempt int32) string {
	return fmt.Sprintf("%s|%d", jobID, attempt)
}

func (n *Node) StartTask(_ context.Context, req *cocokv1.StartTaskRequest) (*cocokv1.StartTaskResponse, error) {
	j, ok := n.registry.Get("train")
	if !ok {
		return nil, status.Error(codes.Internal, "train job not registered")
	}

	peerMap := make(map[int]string, len(req.GetPeers()))
	for _, p := range req.GetPeers() {
		peerMap[int(p.GetRank())] = p.GetGrpcAddr()
	}

	rpcCfg := rpc.ClientConfig{
		ClientID:    fmt.Sprintf("%s-mpi-%s-%d", n.cfg.WorkerID, req.GetJobId(), req.GetAttempt()),
		Lamport:     n.cfg.Lamport,
		VectorClock: n.cfg.VectorClock,
		SharedToken: n.cfg.SharedToken,
		Logger:      n.cfg.Logger,
		MaxRetries:  3,
	}
	var transport mpi.Transport
	var grpcTrans *mpi.GRPCTransport
	if n.cfg.Dialer != nil {
		// Use custom dialer wrapper if provided (e.g. bufconn in tests)
		grpcTrans = nil
		transport = &dialerMPITransport{peers: peerMap, dialer: n.cfg.Dialer}
	} else {
		grpcTrans = mpi.NewGRPCTransport(peerMap, rpcCfg)
		transport = grpcTrans
	}

	mb := mpi.NewMailbox()
	comm := mpi.NewCommunicator(req.GetJobId(), req.GetAttempt(), int(req.GetRank()), int(req.GetWorldSize()), transport, mb)

	ctx, cancel := context.WithCancel(context.Background())
	key := taskKey(req.GetJobId(), req.GetAttempt())

	n.mu.Lock()
	n.tasks[key] = &taskHandle{
		cancel:    cancel,
		mailbox:   mb,
		transport: grpcTrans,
	}
	n.mu.Unlock()
	n.activeTasks.Add(1)

	go func() {
		defer func() {
			n.activeTasks.Add(-1)
			n.mu.Lock()
			delete(n.tasks, key)
			n.mu.Unlock()
			mb.Close()
			if grpcTrans != nil {
				grpcTrans.Close()
			}
			cancel()
		}()

		verNum := uint64(time.Now().UnixNano())
		res, runErr := j.Run(ctx, comm, n.chordCli, req.GetParams(), req.GetModelVersion(), verNum, job.RunOptions{
			AbortBeforeCommit: n.cfg.AbortBeforeCommit,
		})

		// Report result back to Master (or Acting Master)
		masterAddr := req.GetMasterAddr()
		if masterAddr == "" {
			masterAddr = n.CurrentMasterAddr()
		}
		if masterAddr != "" {
			repCtx, repCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer repCancel()
			if cli, err := n.getMasterClient(repCtx, masterAddr); err == nil {
				errMsg := ""
				if runErr != nil {
					errMsg = runErr.Error()
				}
				_, _ = cli.ReportTaskResult(repCtx, &cocokv1.ReportTaskResultRequest{
					JobId:        req.GetJobId(),
					Attempt:      req.GetAttempt(),
					Rank:         req.GetRank(),
					WorkerId:     n.cfg.WorkerID,
					Success:      runErr == nil,
					ErrorMessage: errMsg,
					Result:       res,
				})
			}
		}
	}()

	return &cocokv1.StartTaskResponse{Started: true}, nil
}

func (n *Node) CancelTask(_ context.Context, req *cocokv1.CancelTaskRequest) (*cocokv1.CancelTaskResponse, error) {
	key := taskKey(req.GetJobId(), req.GetAttempt())
	n.mu.Lock()
	th, ok := n.tasks[key]
	if ok {
		delete(n.tasks, key)
	}
	n.mu.Unlock()
	if !ok {
		return &cocokv1.CancelTaskResponse{Cancelled: false}, nil
	}
	th.cancel()
	th.mailbox.Close()
	if th.transport != nil {
		th.transport.Close()
	}
	return &cocokv1.CancelTaskResponse{Cancelled: true}, nil
}

func (n *Node) MPISend(_ context.Context, req *cocokv1.MPISendRequest) (*cocokv1.MPISendResponse, error) {
	if req.GetCrc32C() != 0 {
		if err := wire.VerifyCRC32C(req.GetPayload(), req.GetCrc32C()); err != nil {
			return nil, status.Error(codes.DataLoss, "mpi payload CRC32C mismatch")
		}
	}
	key := taskKey(req.GetJobId(), req.GetAttempt())

	// Brief spin-wait in case peer's StartTask goroutine is still registering its mailbox
	var th *taskHandle
	for i := 0; i < 40; i++ {
		n.mu.Lock()
		th = n.tasks[key]
		n.mu.Unlock()
		if th != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if th == nil {
		return &cocokv1.MPISendResponse{Delivered: false}, status.Errorf(codes.NotFound, "task %s not active", key)
	}
	err := th.mailbox.Deliver(mpi.Envelope{
		JobID:   req.GetJobId(),
		Attempt: req.GetAttempt(),
		SrcRank: int(req.GetSrcRank()),
		DstRank: int(req.GetDstRank()),
		Tag:     int(req.GetTag()),
		Seq:     req.GetSeq(),
		Payload: req.GetPayload(),
	})
	if err != nil {
		return &cocokv1.MPISendResponse{Delivered: false}, status.Errorf(codes.Aborted, "deliver mpi: %v", err)
	}
	return &cocokv1.MPISendResponse{Delivered: true}, nil
}

func (n *Node) BullyElection(_ context.Context, req *cocokv1.BullyElectionRequest) (*cocokv1.BullyElectionResponse, error) {
	ok := n.cfg.WorkerID > req.GetCandidateId()
	if ok {
		go n.StartBullyElection()
	}
	return &cocokv1.BullyElectionResponse{
		Ok:          ok,
		ResponderId: n.cfg.WorkerID,
	}, nil
}

func (n *Node) BullyCoordinator(_ context.Context, req *cocokv1.BullyCoordinatorRequest) (*cocokv1.BullyCoordinatorResponse, error) {
	n.mu.Lock()
	n.masterAddr = req.GetLeaderAddr()
	n.missedBeats = 0
	if req.GetTerm() > n.electionTerm {
		n.electionTerm = req.GetTerm()
	}
	n.mu.Unlock()
	n.cfg.Logger.Info("acknowledged new Acting Master", "leader_id", req.GetLeaderId(), "leader_addr", req.GetLeaderAddr())
	return &cocokv1.BullyCoordinatorResponse{Acknowledged: true}, nil
}

func (n *Node) Ping(_ context.Context, _ *cocokv1.PingRequest) (*cocokv1.PingResponse, error) {
	recv := time.Now().UnixNano()
	send := time.Now().UnixNano()
	return &cocokv1.PingResponse{
		WorkerId:           n.cfg.WorkerID,
		ServerTimeUnixNs:   send,
		WorkerRecvUnixNs:   recv,
		WorkerSendUnixNs:   send,
	}, nil
}

// dialerMPITransport allows MPI over a custom DialFunc (such as bufconn in sandbox tests).
type dialerMPITransport struct {
	mu     sync.Mutex
	peers  map[int]string
	dialer DialFunc
	conns  map[string]*grpc.ClientConn
}

func (t *dialerMPITransport) Send(ctx context.Context, env mpi.Envelope) error {
	addr, ok := t.peers[env.DstRank]
	if !ok {
		return fmt.Errorf("unknown rank %d", env.DstRank)
	}
	t.mu.Lock()
	if t.conns == nil {
		t.conns = make(map[string]*grpc.ClientConn)
	}
	conn, exists := t.conns[addr]
	t.mu.Unlock()
	if !exists {
		var err error
		conn, err = t.dialer(ctx, addr)
		if err != nil {
			return err
		}
		t.mu.Lock()
		t.conns[addr] = conn
		t.mu.Unlock()
	}
	cli := cocokv1.NewWorkerServiceClient(conn)
	resp, err := cli.MPISend(ctx, &cocokv1.MPISendRequest{
		JobId:   env.JobID,
		Attempt: env.Attempt,
		SrcRank: int32(env.SrcRank),
		DstRank: int32(env.DstRank),
		Tag:     int32(env.Tag),
		Seq:     env.Seq,
		Payload: env.Payload,
		Crc32C:  wire.ChecksumCRC32C(env.Payload),
	})
	if err != nil {
		return err
	}
	if !resp.GetDelivered() {
		return fmt.Errorf("mpi envelope not delivered")
	}
	return nil
}
