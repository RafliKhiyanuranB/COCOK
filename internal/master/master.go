// Package master implements the COCOK Master coordinator:
//   - Worker registry and Heartbeat monitor (3 missed -> DEAD)
//   - Cristian/NTP clock offset & RTT tracking
//   - Centralized FIFO job queue with mutual exclusion lock (1 active train job at a time)
//   - Attribute-based worker selection via naming.Matcher
//   - Attempt-isolated fault recovery (cancel + reschedule up to 3 attempts)
//   - Standby-to-Acting-Master promotion for Bully election (FR-12)
package master

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/naming"
	"github.com/cocok/cocok/internal/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// DialFunc dials a worker gRPC address.
type DialFunc func(ctx context.Context, addr string) (*grpc.ClientConn, error)

// Config configures a Master coordinator.
type Config struct {
	MasterID          string
	MasterAddr        string
	Role              cocokv1.NodeRole
	Active            bool // false when hosted in standby on a worker prior to Bully election
	HeartbeatInterval time.Duration
	MissedLimit       int
	MaxAttempts       int
	JobLeaseTimeout   time.Duration
	Logger            *slog.Logger
	RPCClientCfg      rpc.ClientConfig
	Dialer            DialFunc
	Matcher           naming.Matcher
}

type workerState struct {
	info            *cocokv1.WorkerInfo
	lastHeartbeatAt time.Time
}

type jobState struct {
	record          *cocokv1.JobRecord
	assignedWorkers []string // worker IDs in current attempt
	assignedAddrs   map[string]string
	doneRanks       map[int32]bool
	rankResults     map[int32]*cocokv1.ReportTaskResultRequest
	startedAt       time.Time
}

// Server implements cocokv1.MasterServiceServer.
type Server struct {
	cocokv1.UnimplementedMasterServiceServer

	cfg    Config
	active atomic.Bool

	mu           sync.Mutex
	workers      map[string]*workerState
	jobs         map[string]*jobState
	queue        []string // FIFO pending job IDs
	activeJobID  string   // centralized mutual exclusion: at most 1 active job
	jobSeq       uint64
	modelVerSeq  uint64
	currentModel *cocokv1.ModelSummary
	maxOffsetMs  int64
	matcher      naming.Matcher

	connMu sync.Mutex
	conns  map[string]*grpc.ClientConn

	dispatchCh chan struct{}
	stopCh     chan struct{}
	wg         sync.WaitGroup
}

// NewServer constructs a Master server (call Start to run background monitor & scheduler).
func NewServer(cfg Config) *Server {
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 2 * time.Second
	}
	if cfg.MissedLimit <= 0 {
		cfg.MissedLimit = 3
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3
	}
	if cfg.JobLeaseTimeout <= 0 {
		cfg.JobLeaseTimeout = 10 * time.Minute
	}
	if cfg.Role == cocokv1.NodeRole_NODE_ROLE_UNSPECIFIED {
		cfg.Role = cocokv1.NodeRole_NODE_ROLE_MASTER
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Matcher == nil {
		cfg.Matcher = naming.LinearMatcher{}
	}

	s := &Server{
		cfg:        cfg,
		workers:    make(map[string]*workerState),
		jobs:       make(map[string]*jobState),
		conns:      make(map[string]*grpc.ClientConn),
		matcher:    cfg.Matcher,
		dispatchCh: make(chan struct{}, 16),
		stopCh:     make(chan struct{}),
	}
	s.active.Store(cfg.Active)
	return s
}

// IsActive reports whether this Master instance is currently the active leader.
func (s *Server) IsActive() bool {
	return s.active.Load()
}

// Activate promotes a standby Master (on a winning Bully worker) to Acting Master.
func (s *Server) Activate(peers []*cocokv1.WorkerInfo) {
	s.mu.Lock()
	s.cfg.Role = cocokv1.NodeRole_NODE_ROLE_ACTING_MASTER
	now := time.Now()
	for _, p := range peers {
		if p == nil || p.WorkerId == "" {
			continue
		}
		cp := cloneWorkerInfo(p)
		if cp.Status == cocokv1.WorkerStatus_WORKER_STATUS_DEAD {
			continue
		}
		cp.Status = cocokv1.WorkerStatus_WORKER_STATUS_ALIVE
		if cp.WorkerId == s.cfg.MasterID {
			cp.Role = cocokv1.NodeRole_NODE_ROLE_ACTING_MASTER
		}
		s.workers[cp.WorkerId] = &workerState{
			info:            cp,
			lastHeartbeatAt: now,
		}
	}
	s.mu.Unlock()
	s.active.Store(true)
	s.signalDispatch()
	s.cfg.Logger.Info("node promoted to ACTING MASTER", "master_id", s.cfg.MasterID, "addr", s.cfg.MasterAddr)
}

// SetAddr updates the Master's advertised gRPC address (useful after net.Listen(":0")).
func (s *Server) SetAddr(addr string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cfg.MasterAddr = addr
}

// Start launches the heartbeat failure detector and FIFO job scheduler.
func (s *Server) Start() {
	s.wg.Add(2)
	go s.monitorLoop()
	go s.schedulerLoop()
}

// Stop stops background loops and closes cached worker connections.
func (s *Server) Stop() {
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
	s.wg.Wait()
	s.connMu.Lock()
	for _, c := range s.conns {
		_ = c.Close()
	}
	s.conns = make(map[string]*grpc.ClientConn)
	s.connMu.Unlock()
}

func (s *Server) checkActive() error {
	if !s.active.Load() {
		return status.Error(codes.FailedPrecondition, "node is not active master")
	}
	return nil
}

func (s *Server) getWorkerClient(ctx context.Context, addr string) (cocokv1.WorkerServiceClient, error) {
	s.connMu.Lock()
	conn, ok := s.conns[addr]
	s.connMu.Unlock()
	if ok {
		return cocokv1.NewWorkerServiceClient(conn), nil
	}
	var err error
	if s.cfg.Dialer != nil {
		conn, err = s.cfg.Dialer(ctx, addr)
	} else {
		conn, err = rpc.Dial(addr, s.cfg.RPCClientCfg)
	}
	if err != nil {
		return nil, err
	}
	s.connMu.Lock()
	if existing, exists := s.conns[addr]; exists {
		s.connMu.Unlock()
		_ = conn.Close()
		return cocokv1.NewWorkerServiceClient(existing), nil
	}
	s.conns[addr] = conn
	s.connMu.Unlock()
	return cocokv1.NewWorkerServiceClient(conn), nil
}

// ActiveJobID returns the currently executing job ID (empty if idle), useful for mutex tests.
func (s *Server) ActiveJobID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.activeJobID
}

// RegisterWorker registers or refreshes a worker in the cluster directory.
func (s *Server) RegisterWorker(_ context.Context, req *cocokv1.RegisterWorkerRequest) (*cocokv1.RegisterWorkerResponse, error) {
	if err := s.checkActive(); err != nil {
		return nil, err
	}
	if req.GetWorkerId() == "" || req.GetGrpcAddr() == "" {
		return nil, status.Error(codes.InvalidArgument, "worker_id and grpc_addr are required")
	}
	now := time.Now()
	s.mu.Lock()
	role := cocokv1.NodeRole_NODE_ROLE_WORKER
	if req.GetWorkerId() == s.cfg.MasterID && s.cfg.Role == cocokv1.NodeRole_NODE_ROLE_ACTING_MASTER {
		role = cocokv1.NodeRole_NODE_ROLE_ACTING_MASTER
	}
	info := &cocokv1.WorkerInfo{
		WorkerId:            req.GetWorkerId(),
		ChordId:             req.GetChordId(),
		GrpcAddr:            req.GetGrpcAddr(),
		Status:              cocokv1.WorkerStatus_WORKER_STATUS_ALIVE,
		Role:                role,
		Attributes:          cloneMap(req.GetAttributes()),
		LastHeartbeatUnixNs: now.UnixNano(),
	}
	s.workers[req.GetWorkerId()] = &workerState{
		info:            info,
		lastHeartbeatAt: now,
	}
	peers := s.snapshotWorkersLocked()
	maxOff := s.maxOffsetMs
	masterID := s.cfg.MasterID
	masterAddr := s.cfg.MasterAddr
	s.mu.Unlock()

	s.cfg.Logger.Info("worker registered", "worker_id", req.GetWorkerId(), "addr", req.GetGrpcAddr(), "chord_id", req.GetChordId())
	s.signalDispatch()

	return &cocokv1.RegisterWorkerResponse{
		Accepted:           true,
		MasterId:           masterID,
		MasterAddr:         masterAddr,
		Peers:              peers,
		ServerTimeUnixNs:   now.UnixNano(),
		MaxClockOffsetMs:   maxOff,
	}, nil
}

// Heartbeat updates worker liveness, records NTP-measured RTT/offset, and Copy/Restores the peer list.
func (s *Server) Heartbeat(_ context.Context, req *cocokv1.HeartbeatRequest) (*cocokv1.HeartbeatResponse, error) {
	if err := s.checkActive(); err != nil {
		return nil, err
	}
	t2 := time.Now().UnixNano()
	now := time.Now()

	s.mu.Lock()
	ws, ok := s.workers[req.GetWorkerId()]
	if !ok {
		ws = &workerState{
			info: &cocokv1.WorkerInfo{
				WorkerId:   req.GetWorkerId(),
				ChordId:    req.GetChordId(),
				GrpcAddr:   req.GetGrpcAddr(),
				Role:       cocokv1.NodeRole_NODE_ROLE_WORKER,
				Attributes: cloneMap(req.GetAttributes()),
			},
		}
		s.workers[req.GetWorkerId()] = ws
	}
	ws.lastHeartbeatAt = now
	ws.info.LastHeartbeatUnixNs = now.UnixNano()
	ws.info.ActiveTasks = req.GetActiveTasks()
	if req.GetGrpcAddr() != "" {
		ws.info.GrpcAddr = req.GetGrpcAddr()
	}
	if req.GetChordId() != 0 {
		ws.info.ChordId = req.GetChordId()
	}
	if len(req.GetAttributes()) > 0 {
		ws.info.Attributes = cloneMap(req.GetAttributes())
	}
	if req.GetActiveTasks() > 0 {
		ws.info.Status = cocokv1.WorkerStatus_WORKER_STATUS_BUSY
	} else {
		ws.info.Status = cocokv1.WorkerStatus_WORKER_STATUS_ALIVE
	}
	if req.GetLastRttMs() > 0 || req.GetLastOffsetMs() != 0 {
		ws.info.RttMs = req.GetLastRttMs()
		ws.info.ClockOffsetMs = req.GetLastOffsetMs()
		absOff := int64(math.Ceil(math.Abs(req.GetLastOffsetMs())))
		if absOff > s.maxOffsetMs {
			s.maxOffsetMs = absOff
		}
	}

	peers := s.snapshotWorkersLocked()
	maxOff := s.maxOffsetMs
	masterID := s.cfg.MasterID
	masterAddr := s.cfg.MasterAddr
	rtt := ws.info.RttMs
	offset := ws.info.ClockOffsetMs
	s.mu.Unlock()

	t3 := time.Now().UnixNano()
	return &cocokv1.HeartbeatResponse{
		WorkerSendUnixNs:    req.GetWorkerSendUnixNs(),
		MasterRecvUnixNs:    t2,
		MasterSendUnixNs:    t3,
		MasterId:            masterID,
		MasterAddr:          masterAddr,
		Peers:               peers,
		MeasuredRttMs:       rtt,
		MeasuredOffsetMs:    offset,
		MaxObservedOffsetMs: maxOff,
	}, nil
}

// SubmitJob validates, assigns a unique job_id, and enqueues a job into the FIFO queue.
func (s *Server) SubmitJob(_ context.Context, req *cocokv1.SubmitJobRequest) (*cocokv1.SubmitJobResponse, error) {
	if err := s.checkActive(); err != nil {
		return nil, err
	}
	jobType := req.GetJobType()
	if jobType == "" {
		jobType = "train"
	}
	if jobType != "train" {
		return nil, status.Errorf(codes.InvalidArgument, "unsupported job_type %q", jobType)
	}
	params := req.GetParams()
	if params == nil {
		params = &cocokv1.TrainParams{Source: "synthetic", Seed: 42, NumUsers: 200, NumItems: 100, TopK: 10}
	}
	// Validate requirement syntax upfront
	for _, r := range params.GetRequirements() {
		if _, err := naming.ParsePredicate(r); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid requirement %q: %v", r, err)
		}
	}

	now := time.Now().UnixNano()
	s.mu.Lock()
	s.jobSeq++
	jobID := fmt.Sprintf("job-%d-%d", now/1e6, s.jobSeq)
	rec := &cocokv1.JobRecord{
		JobId:           jobID,
		JobType:         jobType,
		State:           cocokv1.JobState_JOB_STATE_PENDING,
		Attempt:         0,
		Params:          params,
		CreatedAtUnixNs: now,
		UpdatedAtUnixNs: now,
	}
	s.jobs[jobID] = &jobState{
		record:      rec,
		doneRanks:   make(map[int32]bool),
		rankResults: make(map[int32]*cocokv1.ReportTaskResultRequest),
	}
	s.queue = append(s.queue, jobID)
	cp := cloneJobRecord(rec)
	s.mu.Unlock()

	s.cfg.Logger.Info("job submitted", "job_id", jobID, "type", jobType)
	s.signalDispatch()
	return &cocokv1.SubmitJobResponse{Job: cp}, nil
}

// GetJob returns job status and results.
func (s *Server) GetJob(_ context.Context, req *cocokv1.GetJobRequest) (*cocokv1.GetJobResponse, error) {
	if err := s.checkActive(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	js, ok := s.jobs[req.GetJobId()]
	var cp *cocokv1.JobRecord
	if ok {
		cp = cloneJobRecord(js.record)
	}
	s.mu.Unlock()
	if !ok {
		return &cocokv1.GetJobResponse{Found: false}, nil
	}
	return &cocokv1.GetJobResponse{Found: true, Job: cp}, nil
}

// DeleteJob cancels a PENDING/RUNNING job or deletes a terminal job record.
func (s *Server) DeleteJob(ctx context.Context, req *cocokv1.DeleteJobRequest) (*cocokv1.DeleteJobResponse, error) {
	if err := s.checkActive(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	js, ok := s.jobs[req.GetJobId()]
	if !ok {
		s.mu.Unlock()
		return &cocokv1.DeleteJobResponse{Deleted: false}, nil
	}
	state := js.record.State
	if state == cocokv1.JobState_JOB_STATE_PENDING {
		js.record.State = cocokv1.JobState_JOB_STATE_CANCELLED
		js.record.UpdatedAtUnixNs = time.Now().UnixNano()
		js.record.CompletedAtUnixNs = js.record.UpdatedAtUnixNs
		s.removeFromQueueLocked(req.GetJobId())
		s.mu.Unlock()
		return &cocokv1.DeleteJobResponse{Deleted: true, Cancelled: true, FinalState: cocokv1.JobState_JOB_STATE_CANCELLED}, nil
	}
	if state == cocokv1.JobState_JOB_STATE_RUNNING {
		attempt := js.record.Attempt
		addrs := cloneMap(js.assignedAddrs)
		js.record.State = cocokv1.JobState_JOB_STATE_CANCELLED
		js.record.UpdatedAtUnixNs = time.Now().UnixNano()
		js.record.CompletedAtUnixNs = js.record.UpdatedAtUnixNs
		if s.activeJobID == req.GetJobId() {
			s.activeJobID = ""
		}
		s.mu.Unlock()
		s.cancelWorkers(ctx, req.GetJobId(), attempt, addrs)
		s.signalDispatch()
		return &cocokv1.DeleteJobResponse{Deleted: true, Cancelled: true, FinalState: cocokv1.JobState_JOB_STATE_CANCELLED}, nil
	}
	// Terminal state -> delete record
	delete(s.jobs, req.GetJobId())
	s.mu.Unlock()
	return &cocokv1.DeleteJobResponse{Deleted: true, Cancelled: false, FinalState: state}, nil
}

// GetCluster returns a snapshot of the cluster workers, ring size, and latest committed model.
func (s *Server) GetCluster(_ context.Context, _ *cocokv1.GetClusterRequest) (*cocokv1.GetClusterResponse, error) {
	if err := s.checkActive(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	workers := s.snapshotWorkersLocked()
	liveCount := 0
	for _, w := range workers {
		if w.Status != cocokv1.WorkerStatus_WORKER_STATUS_DEAD {
			liveCount++
		}
	}
	var cm *cocokv1.ModelSummary
	if s.currentModel != nil {
		cm = proto.Clone(s.currentModel).(*cocokv1.ModelSummary)
	}
	return &cocokv1.GetClusterResponse{
		MasterId:         s.cfg.MasterID,
		MasterAddr:       s.cfg.MasterAddr,
		MasterRole:       s.cfg.Role,
		Workers:          workers,
		RingSize:         int32(liveCount),
		CurrentModel:     cm,
		MaxClockOffsetMs: s.maxOffsetMs,
	}, nil
}

// ReportTaskResult collects rank completion/failure reports and releases the centralized mutex
// once all ranks succeed (or retries/fails the job on rank failure).
func (s *Server) ReportTaskResult(ctx context.Context, req *cocokv1.ReportTaskResultRequest) (*cocokv1.ReportTaskResultResponse, error) {
	if err := s.checkActive(); err != nil {
		return nil, err
	}
	var shouldCancelAddrs map[string]string
	var cancelAttempt int32

	s.mu.Lock()
	js, ok := s.jobs[req.GetJobId()]
	if !ok || js.record.State != cocokv1.JobState_JOB_STATE_RUNNING || js.record.Attempt != req.GetAttempt() {
		s.mu.Unlock()
		return &cocokv1.ReportTaskResultResponse{Acknowledged: true}, nil
	}

	if !req.GetSuccess() {
		// One rank failed -> abort entire attempt (all-or-nothing) and retry if attempts remain
		cancelAttempt = js.record.Attempt
		shouldCancelAddrs = cloneMap(js.assignedAddrs)
		s.handleAttemptFailureLocked(js, req.GetErrorMessage())
		s.mu.Unlock()
		s.cancelWorkers(ctx, req.GetJobId(), cancelAttempt, shouldCancelAddrs)
		s.signalDispatch()
		return &cocokv1.ReportTaskResultResponse{Acknowledged: true}, nil
	}

	js.doneRanks[req.GetRank()] = true
	js.rankResults[req.GetRank()] = req

	if len(js.doneRanks) >= int(js.record.WorldSize) {
		// Rank 0 carries authoritative JobResult (counters + commit status)
		var finalRes *cocokv1.JobResult
		if r0, has0 := js.rankResults[0]; has0 && r0.GetResult() != nil {
			finalRes = r0.GetResult()
		} else {
			finalRes = req.GetResult()
		}
		now := time.Now().UnixNano()
		js.record.Result = finalRes
		js.record.State = cocokv1.JobState_JOB_STATE_SUCCEEDED
		js.record.UpdatedAtUnixNs = now
		js.record.CompletedAtUnixNs = now
		if finalRes != nil && finalRes.GetCommitted() {
			s.currentModel = &cocokv1.ModelSummary{
				Version:           finalRes.GetModelVersion(),
				CommittedAtUnixNs: now,
				TotalRatings:      finalRes.GetTotalRatings(),
				NumUsers:          js.record.Params.GetNumUsers(),
				NumItems:          js.record.Params.GetNumItems(),
				TopK:              js.record.Params.GetTopK(),
				NumWorkers:        finalRes.GetNumWorkers(),
				PairsCompared:     finalRes.GetPairsCompared(),
			}
		}
		if s.activeJobID == js.record.JobId {
			s.activeJobID = ""
		}
		s.cfg.Logger.Info("job succeeded",
			"job_id", js.record.JobId,
			"attempt", js.record.Attempt,
			"model_version", finalRes.GetModelVersion(),
			"duration_ms", finalRes.GetDurationMs(),
		)
	}
	s.mu.Unlock()
	s.signalDispatch()
	return &cocokv1.ReportTaskResultResponse{Acknowledged: true}, nil
}

func (s *Server) handleAttemptFailureLocked(js *jobState, reason string) {
	if s.activeJobID == js.record.JobId {
		s.activeJobID = ""
	}
	now := time.Now().UnixNano()
	js.record.UpdatedAtUnixNs = now
	if int(js.record.Attempt) < s.cfg.MaxAttempts {
		s.cfg.Logger.Warn("job attempt failed; rescheduling",
			"job_id", js.record.JobId,
			"attempt", js.record.Attempt,
			"reason", reason,
		)
		js.record.State = cocokv1.JobState_JOB_STATE_PENDING
		js.record.ErrorMessage = reason
		js.assignedWorkers = nil
		js.assignedAddrs = nil
		js.doneRanks = make(map[int32]bool)
		js.rankResults = make(map[int32]*cocokv1.ReportTaskResultRequest)
		// Re-queue at front for prompt retry
		s.queue = append([]string{js.record.JobId}, s.queue...)
	} else {
		js.record.State = cocokv1.JobState_JOB_STATE_FAILED
		js.record.ErrorMessage = fmt.Sprintf("max attempts (%d) exhausted: %s", s.cfg.MaxAttempts, reason)
		js.record.CompletedAtUnixNs = now
		s.cfg.Logger.Error("job failed permanently", "job_id", js.record.JobId, "reason", js.record.ErrorMessage)
	}
}

func (s *Server) monitorLoop() {
	defer s.wg.Done()
	tickInterval := s.cfg.HeartbeatInterval / 2
	if tickInterval < 50*time.Millisecond {
		tickInterval = 50 * time.Millisecond
	}
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			if !s.active.Load() {
				continue
			}
			s.checkHeartbeatsAndLeases()
		}
	}
}

func (s *Server) checkHeartbeatsAndLeases() {
	now := time.Now()
	deadTimeout := time.Duration(s.cfg.MissedLimit) * s.cfg.HeartbeatInterval

	var toCancel []struct {
		jobID   string
		attempt int32
		addrs   map[string]string
	}

	s.mu.Lock()
	newlyDead := make(map[string]bool)
	for id, ws := range s.workers {
		if ws.info.Status != cocokv1.WorkerStatus_WORKER_STATUS_DEAD && now.Sub(ws.lastHeartbeatAt) > deadTimeout {
			ws.info.Status = cocokv1.WorkerStatus_WORKER_STATUS_DEAD
			newlyDead[id] = true
			s.cfg.Logger.Warn("worker marked DEAD (missed heartbeats)", "worker_id", id, "missed_limit", s.cfg.MissedLimit)
		}
	}

	if s.activeJobID != "" {
		if js, ok := s.jobs[s.activeJobID]; ok && js.record.State == cocokv1.JobState_JOB_STATE_RUNNING {
			// Check if any assigned worker died
			affected := false
			for _, wid := range js.assignedWorkers {
				if newlyDead[wid] || (s.workers[wid] != nil && s.workers[wid].info.Status == cocokv1.WorkerStatus_WORKER_STATUS_DEAD) {
					affected = true
					break
				}
			}
			if affected {
				toCancel = append(toCancel, struct {
					jobID   string
					attempt int32
					addrs   map[string]string
				}{js.record.JobId, js.record.Attempt, cloneMap(js.assignedAddrs)})
				s.handleAttemptFailureLocked(js, "participating worker crashed")
			} else if now.Sub(js.startedAt) > s.cfg.JobLeaseTimeout {
				// Release centralized mutual exclusion lock on timeout so system never deadlocks
				toCancel = append(toCancel, struct {
					jobID   string
					attempt int32
					addrs   map[string]string
				}{js.record.JobId, js.record.Attempt, cloneMap(js.assignedAddrs)})
				s.handleAttemptFailureLocked(js, "job execution lease timed out")
			}
		}
	}
	s.mu.Unlock()

	for _, c := range toCancel {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		s.cancelWorkers(ctx, c.jobID, c.attempt, c.addrs)
		cancel()
		s.signalDispatch()
	}
}

func (s *Server) schedulerLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-s.dispatchCh:
			s.tryDispatchNext()
		case <-ticker.C:
			s.tryDispatchNext()
		}
	}
}

func (s *Server) signalDispatch() {
	select {
	case s.dispatchCh <- struct{}{}:
	default:
	}
}

func (s *Server) tryDispatchNext() {
	if !s.active.Load() {
		return
	}

	s.mu.Lock()
	if s.activeJobID != "" || len(s.queue) == 0 {
		s.mu.Unlock()
		return
	}

	jobID := s.queue[0]
	js, ok := s.jobs[jobID]
	if !ok || js.record.State != cocokv1.JobState_JOB_STATE_PENDING {
		s.queue = s.queue[1:]
		s.mu.Unlock()
		return
	}

	// Collect live candidate workers and filter by attribute requirements
	candidates := make([]naming.Candidate, 0, len(s.workers))
	byID := make(map[string]*cocokv1.WorkerInfo)
	for _, ws := range s.workers {
		if ws.info.Status != cocokv1.WorkerStatus_WORKER_STATUS_DEAD {
			candidates = append(candidates, naming.Candidate{
				ID:         ws.info.WorkerId,
				Attributes: ws.info.Attributes,
			})
			byID[ws.info.WorkerId] = ws.info
		}
	}
	if len(candidates) == 0 {
		s.mu.Unlock()
		return
	}

	matched, err := s.matcher.Match(candidates, js.record.Params.GetRequirements())
	if err != nil {
		s.queue = s.queue[1:]
		js.record.State = cocokv1.JobState_JOB_STATE_FAILED
		js.record.ErrorMessage = err.Error()
		js.record.CompletedAtUnixNs = time.Now().UnixNano()
		s.mu.Unlock()
		return
	}
	if len(matched) == 0 {
		// Fail fast if workers exist but none satisfy explicit attribute requirements
		s.queue = s.queue[1:]
		js.record.State = cocokv1.JobState_JOB_STATE_FAILED
		js.record.ErrorMessage = fmt.Sprintf("no live workers satisfy requirements %v", js.record.Params.GetRequirements())
		js.record.CompletedAtUnixNs = time.Now().UnixNano()
		s.mu.Unlock()
		return
	}

	sort.Slice(matched, func(i, j int) bool { return matched[i].ID < matched[j].ID })
	maxW := int(js.record.Params.GetMaxWorkers())
	if maxW > 0 && maxW < len(matched) {
		matched = matched[:maxW]
	}

	// Acquire centralized mutual exclusion lock and pop from FIFO queue
	s.queue = s.queue[1:]
	s.activeJobID = jobID
	js.record.Attempt++
	js.record.WorldSize = int32(len(matched))
	js.record.State = cocokv1.JobState_JOB_STATE_RUNNING
	js.record.UpdatedAtUnixNs = time.Now().UnixNano()
	js.startedAt = time.Now()
	js.doneRanks = make(map[int32]bool)
	js.rankResults = make(map[int32]*cocokv1.ReportTaskResultRequest)

	s.modelVerSeq++
	modelVersion := fmt.Sprintf("v%d", s.modelVerSeq)

	peers := make([]*cocokv1.PeerRank, len(matched))
	assignedIDs := make([]string, len(matched))
	assignedAddrs := make(map[string]string, len(matched))
	for r, c := range matched {
		w := byID[c.ID]
		peers[r] = &cocokv1.PeerRank{
			Rank:     int32(r),
			WorkerId: w.WorkerId,
			GrpcAddr: w.GrpcAddr,
		}
		assignedIDs[r] = w.WorkerId
		assignedAddrs[w.WorkerId] = w.GrpcAddr
	}
	js.assignedWorkers = assignedIDs
	js.assignedAddrs = assignedAddrs

	attempt := js.record.Attempt
	params := js.record.Params
	masterAddr := s.cfg.MasterAddr
	s.mu.Unlock()

	s.cfg.Logger.Info("dispatching job attempt",
		"job_id", jobID,
		"attempt", attempt,
		"world_size", len(peers),
		"model_version", modelVersion,
	)

	// Start task on each assigned worker rank
	var failedAddr, failedWorkerID string
	var startErr error
	for _, pr := range peers {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		cli, err := s.getWorkerClient(ctx, pr.GrpcAddr)
		if err == nil {
			_, err = cli.StartTask(ctx, &cocokv1.StartTaskRequest{
				JobId:        jobID,
				Attempt:      attempt,
				Rank:         pr.Rank,
				WorldSize:    int32(len(peers)),
				Peers:        peers,
				Params:       params,
				ModelVersion: modelVersion,
				MasterAddr:   masterAddr,
			})
		}
		cancel()
		if err != nil {
			failedAddr = pr.GrpcAddr
			failedWorkerID = pr.WorkerId
			startErr = err
			break
		}
	}

	if startErr != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		s.cancelWorkers(ctx, jobID, attempt, assignedAddrs)
		cancel()
		s.mu.Lock()
		if ws, exists := s.workers[failedWorkerID]; exists {
			ws.info.Status = cocokv1.WorkerStatus_WORKER_STATUS_DEAD
			s.cfg.Logger.Warn("worker marked DEAD (StartTask unreachable)", "worker_id", failedWorkerID, "addr", failedAddr)
		}
		if cur, exists := s.jobs[jobID]; exists && cur.record.Attempt == attempt && cur.record.State == cocokv1.JobState_JOB_STATE_RUNNING {
			s.handleAttemptFailureLocked(cur, fmt.Sprintf("StartTask failed on %s: %v", failedAddr, startErr))
		}
		s.mu.Unlock()
		s.signalDispatch()
	}
}

func (s *Server) cancelWorkers(ctx context.Context, jobID string, attempt int32, addrs map[string]string) {
	for _, addr := range addrs {
		if cli, err := s.getWorkerClient(ctx, addr); err == nil {
			_, _ = cli.CancelTask(ctx, &cocokv1.CancelTaskRequest{
				JobId:   jobID,
				Attempt: attempt,
			})
		}
	}
}

func (s *Server) removeFromQueueLocked(jobID string) {
	out := s.queue[:0]
	for _, id := range s.queue {
		if id != jobID {
			out = append(out, id)
		}
	}
	s.queue = out
}

func (s *Server) snapshotWorkersLocked() []*cocokv1.WorkerInfo {
	out := make([]*cocokv1.WorkerInfo, 0, len(s.workers))
	for _, ws := range s.workers {
		out = append(out, cloneWorkerInfo(ws.info))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].WorkerId < out[j].WorkerId })
	return out
}

func cloneWorkerInfo(w *cocokv1.WorkerInfo) *cocokv1.WorkerInfo {
	if w == nil {
		return nil
	}
	return proto.Clone(w).(*cocokv1.WorkerInfo)
}

func cloneJobRecord(j *cocokv1.JobRecord) *cocokv1.JobRecord {
	if j == nil {
		return nil
	}
	return proto.Clone(j).(*cocokv1.JobRecord)
}

func cloneMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
