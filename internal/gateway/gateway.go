// Package gateway implements the stateless HTTP/1.1 REST API and static Web UI
// access layer for COCOK (PRD Sections 4, 7.2, 8.1, 9).
package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/cache"
	"github.com/cocok/cocok/internal/chord"
	"github.com/cocok/cocok/internal/job"
	"github.com/cocok/cocok/internal/rpc"
	cocoksync "github.com/cocok/cocok/internal/sync"
	"github.com/cocok/cocok/internal/web"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxBodyBytes          = 2 << 20 // 2 MiB
	defaultRecLimit       = 10
	maxRecLimit           = 50
	edgeRecTTL            = 5 * time.Second
	edgeTerminalJobTTL    = 300 * time.Second
)

// DialFunc dials Master or Worker gRPC addresses.
type DialFunc func(ctx context.Context, addr string) (*grpc.ClientConn, error)

// Config configures the COCOK HTTP Gateway.
type Config struct {
	GatewayID      string
	MasterAddr     string
	KnownPeers     []string
	ChordM         uint8
	CallbackAddr   string // optional gRPC address for receiving lease invalidation callbacks
	EdgeCacheSize  int
	BlockCacheSize int
	SharedToken    string
	Logger         *slog.Logger
	Dialer         DialFunc
	Lamport        *cocoksync.LamportClock
	VectorClock    *cocoksync.VectorClock
}

// Server serves REST /api/v1 and embedded static Web UI.
type Server struct {
	cfg        Config
	chordCli   *chord.Client
	edgeRecs   *cache.LRU[string, *RecommendationResponse]
	edgeJobs   *cache.LRU[string, *JobJSON]
	mux        *http.ServeMux

	mu         sync.Mutex
	masterAddr string
	knownPeers []string
	conns      map[string]*grpc.ClientConn

	sfMu     sync.Mutex
	inFlight map[string]*sfCall
}

type sfCall struct {
	wg  sync.WaitGroup
	val *RecommendationResponse
	err error
}

// NewServer creates an HTTP Gateway Server.
func NewServer(cfg Config) *Server {
	if cfg.GatewayID == "" {
		cfg.GatewayID = "gateway-1"
	}
	if cfg.EdgeCacheSize <= 0 {
		cfg.EdgeCacheSize = 1024
	}
	if cfg.BlockCacheSize <= 0 {
		cfg.BlockCacheSize = 2048
	}
	if cfg.ChordM == 0 {
		cfg.ChordM = chord.DefaultM
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Lamport == nil {
		cfg.Lamport = &cocoksync.LamportClock{}
	}
	if cfg.VectorClock == nil {
		cfg.VectorClock = cocoksync.NewVectorClock(cfg.GatewayID)
	}

	s := &Server{
		cfg:        cfg,
		edgeRecs:   cache.NewLRU[string, *RecommendationResponse](cfg.EdgeCacheSize),
		edgeJobs:   cache.NewLRU[string, *JobJSON](cfg.EdgeCacheSize),
		mux:        http.NewServeMux(),
		masterAddr: cfg.MasterAddr,
		knownPeers: append([]string(nil), cfg.KnownPeers...),
		conns:      make(map[string]*grpc.ClientConn),
		inFlight:   make(map[string]*sfCall),
	}

	s.chordCli = chord.NewClient(chord.ClientConfig{
		ClientID:       cfg.GatewayID,
		CallbackAddr:   cfg.CallbackAddr,
		SeedAddrs:      cfg.KnownPeers,
		M:              cfg.ChordM,
		BlockCacheSize: cfg.BlockCacheSize,
		Dialer:         chord.DialFunc(cfg.Dialer),
		RPCClientCfg: rpc.ClientConfig{
			ClientID:    cfg.GatewayID,
			Lamport:     cfg.Lamport,
			VectorClock: cfg.VectorClock,
			SharedToken: cfg.SharedToken,
			Logger:      cfg.Logger,
		},
		OnInvalidate: func(key string) {
			if key == job.KeyModelCurrent() {
				s.InvalidateRecommendations()
			}
		},
	})

	s.registerRoutes()
	return s
}

// Handler returns the http.Handler for the Gateway.
func (s *Server) Handler() http.Handler {
	return s.mux
}

// ChordClient returns the Gateway's L2-cached Chord client.
func (s *Server) ChordClient() *chord.Client {
	return s.chordCli
}

// InvalidateLeaseHandler returns a gRPC ChordServiceServer stub that handles
// InvalidateLease callbacks directly (allowing standalone Gateway to receive callbacks).
func (s *Server) InvalidateLeaseHandler() cocokv1.ChordServiceServer {
	return &gatewayCallbackServer{gw: s}
}

type gatewayCallbackServer struct {
	cocokv1.UnimplementedChordServiceServer
	gw *Server
}

func (g *gatewayCallbackServer) InvalidateLease(_ context.Context, req *cocokv1.InvalidateLeaseRequest) (*cocokv1.InvalidateLeaseResponse, error) {
	g.gw.chordCli.HandleInvalidate(req.GetKey())
	return &cocokv1.InvalidateLeaseResponse{Acknowledged: true}, nil
}

// InvalidateRecommendations clears the L1 Edge recommendation cache (called on model commit callback).
func (s *Server) InvalidateRecommendations() {
	s.edgeRecs.Clear()
}

// UpdatePeers updates known worker addresses (used for Chord seeds and Acting Master failover).
func (s *Server) UpdatePeers(addrs []string) {
	s.mu.Lock()
	seen := make(map[string]bool)
	var merged []string
	for _, a := range s.knownPeers {
		if a != "" && !seen[a] {
			seen[a] = true
			merged = append(merged, a)
		}
	}
	for _, a := range addrs {
		if a != "" && !seen[a] {
			seen[a] = true
			merged = append(merged, a)
		}
	}
	s.knownPeers = merged
	s.mu.Unlock()
	s.chordCli.UpdateSeeds(merged)
}

// Close closes cached gRPC connections.
func (s *Server) Close() {
	s.chordCli.Close()
	s.mu.Lock()
	for _, c := range s.conns {
		_ = c.Close()
	}
	s.conns = make(map[string]*grpc.ClientConn)
	s.mu.Unlock()
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("POST /api/v1/jobs", s.handleSubmitJob)
	s.mux.HandleFunc("GET /api/v1/jobs/{job_id}", s.handleGetJob)
	s.mux.HandleFunc("DELETE /api/v1/jobs/{job_id}", s.handleDeleteJob)
	s.mux.HandleFunc("GET /api/v1/users/{user_id}/recommendations", s.handleRecommendations)
	s.mux.HandleFunc("GET /api/v1/cluster", s.handleCluster)
	s.mux.Handle("/", web.Handler())
}

func (s *Server) dialAddr(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	s.mu.Lock()
	conn, ok := s.conns[addr]
	s.mu.Unlock()
	if ok {
		return conn, nil
	}
	var err error
	if s.cfg.Dialer != nil {
		conn, err = s.cfg.Dialer(ctx, addr)
	} else {
		conn, err = rpc.Dial(addr, rpc.ClientConfig{
			ClientID:       s.cfg.GatewayID,
			Lamport:        s.cfg.Lamport,
			VectorClock:    s.cfg.VectorClock,
			SharedToken:    s.cfg.SharedToken,
			Logger:         s.cfg.Logger,
			DefaultTimeout: 5 * time.Second,
			MaxRetries:     2,
			BaseBackoff:    25 * time.Millisecond,
		})
	}
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if existing, exists := s.conns[addr]; exists {
		s.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	s.conns[addr] = conn
	s.mu.Unlock()
	return conn, nil
}

func (s *Server) dropConn(addr string) {
	s.mu.Lock()
	if c, ok := s.conns[addr]; ok {
		delete(s.conns, addr)
		_ = c.Close()
	}
	s.mu.Unlock()
}

// withMaster calls fn against the active Master, automatically probing known workers
// for an Acting Master if the primary Master fails (FR-12).
func (s *Server) withMaster(ctx context.Context, fn func(cocokv1.MasterServiceClient) error) error {
	s.mu.Lock()
	mAddr := s.masterAddr
	peers := append([]string(nil), s.knownPeers...)
	s.mu.Unlock()

	if mAddr != "" {
		if conn, err := s.dialAddr(ctx, mAddr); err == nil {
			err = fn(cocokv1.NewMasterServiceClient(conn))
			if err == nil {
				return nil
			}
			st := status.Convert(err)
			if st.Code() != codes.Unavailable && st.Code() != codes.DeadlineExceeded && st.Code() != codes.FailedPrecondition {
				return err
			}
			s.dropConn(mAddr)
		}
	}

	// Probe known peers to discover newly elected Acting Master
	for _, p := range peers {
		if p == "" || p == mAddr {
			continue
		}
		conn, err := s.dialAddr(ctx, p)
		if err != nil {
			continue
		}
		cli := cocokv1.NewMasterServiceClient(conn)
		cl, err := cli.GetCluster(ctx, &cocokv1.GetClusterRequest{})
		if err == nil && cl.GetMasterAddr() != "" {
			s.mu.Lock()
			s.masterAddr = cl.GetMasterAddr()
			s.mu.Unlock()
			return fn(cli)
		}
	}
	return status.Error(codes.Unavailable, "master and acting master unreachable")
}

// ---------------- JSON & Problem+JSON (RFC 9457) helpers ----------------

type problemDetail struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail"`
	Instance string `json:"instance"`
}

func writeProblem(w http.ResponseWriter, r *http.Request, code int, title, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(problemDetail{
		Type:     "https://cocok.local/problems/" + strings.ToLower(strings.ReplaceAll(title, " ", "-")),
		Title:    title,
		Status:   code,
		Detail:   detail,
		Instance: r.URL.Path,
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

type submitJobJSONRequest struct {
	JobType       string              `json:"job_type"`
	Source        string              `json:"source"`
	Seed          int64               `json:"seed"`
	NumUsers      int32               `json:"num_users"`
	NumItems      int32               `json:"num_items"`
	NumClusters   int32               `json:"num_clusters"`
	TopK          int32               `json:"top_k"`
	MaxWorkers    int32               `json:"max_workers"`
	Requirements  []string            `json:"requirements"`
	ThrottleMs    int32               `json:"throttle_ms"`
	DatasetPath   string              `json:"dataset_path"`
	InlineRatings []inlineRatingJSON  `json:"inline_ratings"`
}

type inlineRatingJSON struct {
	UserID   string  `json:"user_id"`
	ItemID   string  `json:"item_id"`
	Rating   float64 `json:"rating"`
	Title    string  `json:"title,omitempty"`
	Category string  `json:"category,omitempty"`
}

// JobJSON is the public REST representation of a job.
type JobJSON struct {
	JobID       string           `json:"job_id"`
	JobType     string           `json:"job_type"`
	State       string           `json:"state"`
	Attempt     int32            `json:"attempt"`
	WorldSize   int32            `json:"world_size"`
	Result      *JobResultJSON   `json:"result,omitempty"`
	Error       string           `json:"error,omitempty"`
	CreatedAt   time.Time        `json:"created_at"`
	UpdatedAt   time.Time        `json:"updated_at"`
	CompletedAt *time.Time       `json:"completed_at,omitempty"`
}

type JobResultJSON struct {
	ModelVersion  string `json:"model_version"`
	PairsCompared int64  `json:"pairs_compared"`
	CoRatedPairs  int64  `json:"co_rated_pairs"`
	TotalRatings  int64  `json:"total_ratings"`
	NumWorkers    int32  `json:"num_workers"`
	DurationMs    int64  `json:"duration_ms"`
	Committed     bool   `json:"committed"`
	AbortReason   string `json:"abort_reason,omitempty"`
	PhaseAMs      int64  `json:"phase_a_ms"`
	PhaseBMs      int64  `json:"phase_b_ms"`
}

func toJobJSON(rec *cocokv1.JobRecord) *JobJSON {
	st := strings.TrimPrefix(rec.GetState().String(), "JOB_STATE_")
	j := &JobJSON{
		JobID:     rec.GetJobId(),
		JobType:   rec.GetJobType(),
		State:     st,
		Attempt:   rec.GetAttempt(),
		WorldSize: rec.GetWorldSize(),
		Error:     rec.GetErrorMessage(),
		CreatedAt: time.Unix(0, rec.GetCreatedAtUnixNs()).UTC(),
		UpdatedAt: time.Unix(0, rec.GetUpdatedAtUnixNs()).UTC(),
	}
	if rec.GetCompletedAtUnixNs() > 0 {
		t := time.Unix(0, rec.GetCompletedAtUnixNs()).UTC()
		j.CompletedAt = &t
	}
	if r := rec.GetResult(); r != nil {
		j.Result = &JobResultJSON{
			ModelVersion:  r.GetModelVersion(),
			PairsCompared: r.GetPairsCompared(),
			CoRatedPairs:  r.GetCoRatedPairs(),
			TotalRatings:  r.GetTotalRatings(),
			NumWorkers:    r.GetNumWorkers(),
			DurationMs:    r.GetDurationMs(),
			Committed:     r.GetCommitted(),
			AbortReason:   r.GetAbortReason(),
			PhaseAMs:      r.GetPhaseAMs(),
			PhaseBMs:      r.GetPhaseBMs(),
		}
	}
	return j
}

func isTerminalState(st string) bool {
	return st == "SUCCEEDED" || st == "FAILED" || st == "CANCELLED"
}

func (s *Server) handleSubmitJob(w http.ResponseWriter, r *http.Request) {
	body := io.LimitReader(r.Body, maxBodyBytes+1)
	raw, err := io.ReadAll(body)
	if err != nil {
		writeProblem(w, r, http.StatusBadRequest, "Invalid Body", err.Error())
		return
	}
	if len(raw) > maxBodyBytes {
		writeProblem(w, r, http.StatusRequestEntityTooLarge, "Payload Too Large", "request body exceeds 2 MiB limit")
		return
	}

	var req submitJobJSONRequest
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeProblem(w, r, http.StatusBadRequest, "Invalid JSON", err.Error())
		return
	}
	if req.JobType == "" {
		req.JobType = "train"
	}
	if req.JobType != "train" {
		writeProblem(w, r, http.StatusBadRequest, "Unsupported Job Type", fmt.Sprintf("job_type %q is not supported", req.JobType))
		return
	}
	if req.TopK < 0 || req.TopK > 200 || req.NumUsers < 0 || req.NumItems < 0 || req.MaxWorkers < 0 {
		writeProblem(w, r, http.StatusUnprocessableEntity, "Invalid Parameters", "numeric parameters must be non-negative and top_k <= 200")
		return
	}
	if req.TopK == 0 {
		req.TopK = 15
	}

	inline := make([]*cocokv1.RatingRecord, len(req.InlineRatings))
	for i, r := range req.InlineRatings {
		inline[i] = &cocokv1.RatingRecord{
			UserId:   r.UserID,
			ItemId:   r.ItemID,
			Rating:   r.Rating,
			Title:    r.Title,
			Category: r.Category,
		}
	}

	var resp *cocokv1.SubmitJobResponse
	err = s.withMaster(r.Context(), func(cli cocokv1.MasterServiceClient) error {
		var rErr error
		resp, rErr = cli.SubmitJob(r.Context(), &cocokv1.SubmitJobRequest{
			JobType: req.JobType,
			Params: &cocokv1.TrainParams{
				Source:        req.Source,
				Seed:          req.Seed,
				NumUsers:      req.NumUsers,
				NumItems:      req.NumItems,
				NumClusters:   req.NumClusters,
				TopK:          req.TopK,
				MaxWorkers:    req.MaxWorkers,
				Requirements:  req.Requirements,
				ThrottleMs:    req.ThrottleMs,
				DatasetPath:   req.DatasetPath,
				InlineRatings: inline,
			},
		})
		return rErr
	})
	if err != nil {
		st := status.Convert(err)
		if st.Code() == codes.InvalidArgument {
			writeProblem(w, r, http.StatusBadRequest, "Validation Error", st.Message())
			return
		}
		writeProblem(w, r, http.StatusServiceUnavailable, "Master Unavailable", st.Message())
		return
	}

	out := toJobJSON(resp.GetJob())
	w.Header().Set("Location", "/api/v1/jobs/"+out.JobID)
	writeJSON(w, http.StatusAccepted, out)
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("job_id")
	if jobID == "" {
		writeProblem(w, r, http.StatusBadRequest, "Missing Job ID", "job_id is required")
		return
	}

	out, ok := s.edgeJobs.Get(jobID)
	if !ok {
		var resp *cocokv1.GetJobResponse
		err := s.withMaster(r.Context(), func(cli cocokv1.MasterServiceClient) error {
			var rErr error
			resp, rErr = cli.GetJob(r.Context(), &cocokv1.GetJobRequest{JobId: jobID})
			return rErr
		})
		if err != nil {
			writeProblem(w, r, http.StatusServiceUnavailable, "Master Unavailable", err.Error())
			return
		}
		if !resp.GetFound() {
			writeProblem(w, r, http.StatusNotFound, "Job Not Found", fmt.Sprintf("job %q not found", jobID))
			return
		}
		out = toJobJSON(resp.GetJob())
		if isTerminalState(out.State) {
			s.edgeJobs.Put(jobID, out, edgeTerminalJobTTL)
		}
	}

	encoded, _ := json.Marshal(out)
	sum := sha256.Sum256(encoded)
	etag := fmt.Sprintf(`"%s"`, hex.EncodeToString(sum[:8]))
	lastMod := out.UpdatedAt.Truncate(time.Second)

	w.Header().Set("ETag", etag)
	w.Header().Set("Last-Modified", lastMod.Format(http.TimeFormat))

	if inm := r.Header.Get("If-None-Match"); inm != "" && inm == etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if ims := r.Header.Get("If-Modified-Since"); ims != "" {
		if t, err := http.ParseTime(ims); err == nil && !lastMod.After(t) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(encoded)
}

func (s *Server) handleDeleteJob(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("job_id")
	if jobID == "" {
		writeProblem(w, r, http.StatusBadRequest, "Missing Job ID", "job_id is required")
		return
	}
	var resp *cocokv1.DeleteJobResponse
	err := s.withMaster(r.Context(), func(cli cocokv1.MasterServiceClient) error {
		var rErr error
		resp, rErr = cli.DeleteJob(r.Context(), &cocokv1.DeleteJobRequest{JobId: jobID})
		return rErr
	})
	if err != nil {
		writeProblem(w, r, http.StatusServiceUnavailable, "Master Unavailable", err.Error())
		return
	}
	// Evict from L1 edge cache on DELETE (PRD 8.1)
	s.edgeJobs.Delete(jobID)
	if !resp.GetDeleted() {
		writeProblem(w, r, http.StatusNotFound, "Job Not Found", fmt.Sprintf("job %q not found", jobID))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"deleted":     resp.GetDeleted(),
		"cancelled":   resp.GetCancelled(),
		"final_state": strings.TrimPrefix(resp.GetFinalState().String(), "JOB_STATE_"),
	})
}

// RecommendationItem is one recommended item in the online API response.
type RecommendationItem struct {
	ItemID   string  `json:"item_id"`
	Title    string  `json:"title"`
	Category string  `json:"category"`
	Score    float64 `json:"score"`
	Reason   string  `json:"reason"`
}

// BecauseYouLikedShelf enriches the streaming UI (PRD 9).
type BecauseYouLikedShelf struct {
	AnchorItemID string               `json:"anchor_item_id"`
	AnchorTitle  string               `json:"anchor_title"`
	Items        []RecommendationItem `json:"items"`
}

// RecommendationResponse is returned by GET /api/v1/users/{user_id}/recommendations.
type RecommendationResponse struct {
	UserID          string                `json:"user_id"`
	ModelVersion    string                `json:"model_version"`
	Source          string                `json:"source"` // "edge", "lease", or "chord"
	LatencyMs       float64               `json:"latency_ms"`
	ColdStart       bool                  `json:"cold_start"`
	Recommendations []RecommendationItem  `json:"recommendations"`
	BecauseYouLiked *BecauseYouLikedShelf `json:"because_you_liked,omitempty"`
	Popular         []RecommendationItem  `json:"popular,omitempty"`
}

func (s *Server) handleRecommendations(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	userID := r.PathValue("user_id")
	if strings.TrimSpace(userID) == "" || len(userID) > 128 {
		writeProblem(w, r, http.StatusBadRequest, "Invalid User ID", "user_id must be 1-128 characters")
		return
	}
	limit := defaultRecLimit
	if q := r.URL.Query().Get("limit"); q != "" {
		n, err := strconv.Atoi(q)
		if err != nil || n < 1 || n > maxRecLimit {
			writeProblem(w, r, http.StatusBadRequest, "Invalid Limit", fmt.Sprintf("limit must be an integer between 1 and %d", maxRecLimit))
			return
		}
		limit = n
	}

	cacheKey := fmt.Sprintf("%s|%d", userID, limit)
	if cached, ok := s.edgeRecs.Get(cacheKey); ok {
		resp := *cached
		resp.Source = "edge"
		resp.LatencyMs = float64(time.Since(start).Microseconds()) / 1000.0
		writeJSON(w, http.StatusOK, resp)
		return
	}

	// Singleflight deduplication on L1 miss (PRD 2.4)
	resp, err := s.doSingleflight(cacheKey, func() (*RecommendationResponse, error) {
		return s.computeRecommendations(r.Context(), userID, limit)
	})
	if err != nil {
		if errors.Is(err, errNoModel) {
			writeProblem(w, r, http.StatusServiceUnavailable, "Model Not Ready", err.Error())
			return
		}
		writeProblem(w, r, http.StatusBadGateway, "Chord Lookup Error", err.Error())
		return
	}

	s.edgeRecs.Put(cacheKey, resp, edgeRecTTL)
	out := *resp
	out.LatencyMs = float64(time.Since(start).Microseconds()) / 1000.0
	writeJSON(w, http.StatusOK, out)
}

var errNoModel = errors.New("no trained model committed in Chord DHT yet")

func (s *Server) doSingleflight(key string, fn func() (*RecommendationResponse, error)) (*RecommendationResponse, error) {
	s.sfMu.Lock()
	if call, ok := s.inFlight[key]; ok {
		s.sfMu.Unlock()
		call.wg.Wait()
		return call.val, call.err
	}
	call := &sfCall{}
	call.wg.Add(1)
	s.inFlight[key] = call
	s.sfMu.Unlock()

	call.val, call.err = fn()
	call.wg.Done()

	s.sfMu.Lock()
	delete(s.inFlight, key)
	s.sfMu.Unlock()
	return call.val, call.err
}

func (s *Server) computeRecommendations(ctx context.Context, userID string, limit int) (*RecommendationResponse, error) {
	// 1. Read model:current via L2 cache / Chord
	rawCommit, _, found, srcCommit, err := s.chordCli.GetWithSource(ctx, job.KeyModelCurrent())
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, errNoModel
	}
	var commit job.CurrentModelCommit
	if err := json.Unmarshal(rawCommit, &commit); err != nil {
		return nil, err
	}

	// 2. Read popular items (used for cold-start fallback & streaming UI shelf)
	var popularItems []job.PopularItem
	rawPop, _, popFound, _, _ := s.chordCli.GetWithSource(ctx, job.KeyPopular(commit.Version))
	if popFound {
		_ = json.Unmarshal(rawPop, &popularItems)
	}
	popularRecs := make([]RecommendationItem, 0, min(len(popularItems), 10))
	for i := 0; i < len(popularItems) && i < 10; i++ {
		p := popularItems[i]
		popularRecs = append(popularRecs, RecommendationItem{
			ItemID:   p.ItemID,
			Title:    p.Title,
			Category: p.Category,
			Score:    p.Score,
			Reason:   fmt.Sprintf("Sedang populer (%d rating)", p.Count),
		})
	}

	// 3. Read user profile
	rawUser, _, userFound, srcUser, err := s.chordCli.GetWithSource(ctx, job.KeyUserProfile(commit.Version, userID))
	if err != nil {
		return nil, err
	}
	overallSrc := srcCommit
	if srcUser == "chord" {
		overallSrc = "chord"
	}

	if !userFound {
		// Cold-start user: return popular items (PRD 7.2, FR-06)
		out := make([]RecommendationItem, 0, limit)
		for i := 0; i < len(popularItems) && i < limit; i++ {
			p := popularItems[i]
			out = append(out, RecommendationItem{
				ItemID:   p.ItemID,
				Title:    p.Title,
				Category: p.Category,
				Score:    p.Score,
				Reason:   "Sedang populer (pengguna baru)",
			})
		}
		return &RecommendationResponse{
			UserID:          userID,
			ModelVersion:    commit.Version,
			Source:          overallSrc,
			ColdStart:       true,
			Recommendations: out,
			Popular:         popularRecs,
		}, nil
	}

	var prof job.UserProfile
	if err := json.Unmarshal(rawUser, &prof); err != nil {
		return nil, err
	}

	rated := make(map[string]bool, len(prof.Ratings))
	itemKeys := make([]string, 0, len(prof.Ratings))
	ratingByItem := make(map[string]float64, len(prof.Ratings))
	var anchorItemID string
	bestAnchorRating := -1.0
	for _, r := range prof.Ratings {
		rated[r.ItemID] = true
		ratingByItem[r.ItemID] = r.Rating
		itemKeys = append(itemKeys, job.KeyItemRecord(commit.Version, r.ItemID))
		if r.Rating > bestAnchorRating {
			bestAnchorRating = r.Rating
			anchorItemID = r.ItemID
		}
	}

	// 4. Batch fetch rated item records (grouped by owner node in Chord!)
	blocks, blkSrc, err := s.chordCli.GetBlocks(ctx, itemKeys)
	if err != nil {
		return nil, err
	}
	if blkSrc == "chord" {
		overallSrc = "chord"
	}

	itemRecords := make(map[string]job.ItemRecord, len(blocks))
	scores := make(map[string]float64)
	bestDriver := make(map[string]string)
	bestDriverContrib := make(map[string]float64)
	metaLookup := make(map[string]struct{ title, cat string })
	for _, p := range popularItems {
		metaLookup[p.ItemID] = struct{ title, cat string }{p.Title, p.Category}
	}

	for _, r := range prof.Ratings {
		raw, ok := blocks[job.KeyItemRecord(commit.Version, r.ItemID)]
		if !ok {
			continue
		}
		var rec job.ItemRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			continue
		}
		itemRecords[r.ItemID] = rec
		metaLookup[rec.ItemID] = struct{ title, cat string }{rec.Title, rec.Category}

		for _, nb := range rec.Neighbors {
			if rated[nb.ItemID] {
				continue
			}
			contrib := nb.Similarity * r.Rating
			scores[nb.ItemID] += contrib
			if contrib > bestDriverContrib[nb.ItemID] {
				bestDriverContrib[nb.ItemID] = contrib
				bestDriver[nb.ItemID] = rec.Title
			}
		}
	}

	// Fetch missing candidate metadata if needed via GetBlocks
	missingMetaKeys := make([]string, 0)
	for id := range scores {
		if _, ok := metaLookup[id]; !ok {
			missingMetaKeys = append(missingMetaKeys, job.KeyItemRecord(commit.Version, id))
		}
	}
	if len(missingMetaKeys) > 0 {
		if mBlocks, _, mErr := s.chordCli.GetBlocks(ctx, missingMetaKeys); mErr == nil {
			for _, raw := range mBlocks {
				var rec job.ItemRecord
				if json.Unmarshal(raw, &rec) == nil {
					metaLookup[rec.ItemID] = struct{ title, cat string }{rec.Title, rec.Category}
				}
			}
		}
	}

	recs := make([]RecommendationItem, 0, len(scores))
	for id, sc := range scores {
		meta := metaLookup[id]
		title := meta.title
		if title == "" {
			title = id
		}
		cat := meta.cat
		if cat == "" {
			cat = "Item"
		}
		driver := bestDriver[id]
		if driver == "" {
			driver = "riwayatmu"
		}
		recs = append(recs, RecommendationItem{
			ItemID:   id,
			Title:    title,
			Category: cat,
			Score:    sc,
			Reason:   fmt.Sprintf("Mirip dengan %s", driver),
		})
	}
	sort.Slice(recs, func(i, j int) bool {
		if math.Abs(recs[i].Score-recs[j].Score) > 1e-12 {
			return recs[i].Score > recs[j].Score
		}
		return recs[i].ItemID < recs[j].ItemID
	})
	if len(recs) > limit {
		recs = recs[:limit]
	}

	// "Karena kamu menyukai X" shelf
	var becauseShelf *BecauseYouLikedShelf
	if anchorRec, ok := itemRecords[anchorItemID]; ok && len(anchorRec.Neighbors) > 0 {
		bItems := make([]RecommendationItem, 0, 6)
		for _, nb := range anchorRec.Neighbors {
			if rated[nb.ItemID] {
				continue
			}
			meta := metaLookup[nb.ItemID]
			title := meta.title
			if title == "" {
				title = nb.ItemID
			}
			bItems = append(bItems, RecommendationItem{
				ItemID:   nb.ItemID,
				Title:    title,
				Category: meta.cat,
				Score:    nb.Similarity,
				Reason:   fmt.Sprintf("Kemiripan %.2f dengan %s", nb.Similarity, anchorRec.Title),
			})
			if len(bItems) >= 6 {
				break
			}
		}
		if len(bItems) > 0 {
			becauseShelf = &BecauseYouLikedShelf{
				AnchorItemID: anchorRec.ItemID,
				AnchorTitle:  anchorRec.Title,
				Items:        bItems,
			}
		}
	}

	return &RecommendationResponse{
		UserID:          userID,
		ModelVersion:    commit.Version,
		Source:          overallSrc,
		ColdStart:       false,
		Recommendations: recs,
		BecauseYouLiked: becauseShelf,
		Popular:         popularRecs,
	}, nil
}

func (s *Server) handleCluster(w http.ResponseWriter, r *http.Request) {
	var resp *cocokv1.GetClusterResponse
	err := s.withMaster(r.Context(), func(cli cocokv1.MasterServiceClient) error {
		var rErr error
		resp, rErr = cli.GetCluster(r.Context(), &cocokv1.GetClusterRequest{})
		return rErr
	})
	if err != nil {
		// Even when master is temporarily down, try reporting current model from Chord so read path visibility remains!
		if raw, _, found, _, cErr := s.chordCli.GetWithSource(r.Context(), job.KeyModelCurrent()); cErr == nil && found {
			var cm job.CurrentModelCommit
			if json.Unmarshal(raw, &cm) == nil {
				writeJSON(w, http.StatusOK, map[string]any{
					"master_id":           "",
					"master_addr":         "",
					"master_role":         "UNREACHABLE",
					"ring_size":           len(s.knownPeers),
					"workers":             []any{},
					"max_clock_offset_ms": 0,
					"current_model": map[string]any{
						"version":        cm.Version,
						"num_items":      cm.NumItems,
						"num_users":      cm.NumUsers,
						"total_ratings":  cm.TotalRatings,
						"pairs_compared": cm.PairsCompared,
					},
				})
				return
			}
		}
		writeProblem(w, r, http.StatusServiceUnavailable, "Cluster Unavailable", err.Error())
		return
	}

	peerAddrs := make([]string, 0, len(resp.GetWorkers()))
	workers := make([]map[string]any, 0, len(resp.GetWorkers()))
	for _, wk := range resp.GetWorkers() {
		if wk.GetGrpcAddr() != "" && wk.GetStatus() != cocokv1.WorkerStatus_WORKER_STATUS_DEAD {
			peerAddrs = append(peerAddrs, wk.GetGrpcAddr())
		}
		workers = append(workers, map[string]any{
			"worker_id":       wk.GetWorkerId(),
			"chord_id":        wk.GetChordId(),
			"grpc_addr":       wk.GetGrpcAddr(),
			"status":          wk.GetStatus().String(),
			"role":            wk.GetRole().String(),
			"attributes":      wk.GetAttributes(),
			"rtt_ms":          wk.GetRttMs(),
			"clock_offset_ms": wk.GetClockOffsetMs(),
			"active_tasks":    wk.GetActiveTasks(),
		})
	}
	s.UpdatePeers(peerAddrs)

	var cmJSON any
	if cm := resp.GetCurrentModel(); cm != nil {
		cmJSON = map[string]any{
			"version":        cm.GetVersion(),
			"num_items":      cm.GetNumItems(),
			"num_users":      cm.GetNumUsers(),
			"total_ratings":  cm.GetTotalRatings(),
			"top_k":          cm.GetTopK(),
			"num_workers":    cm.GetNumWorkers(),
			"pairs_compared": cm.GetPairsCompared(),
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"master_id":           resp.GetMasterId(),
		"master_addr":         resp.GetMasterAddr(),
		"master_role":         resp.GetMasterRole().String(),
		"ring_size":           resp.GetRingSize(),
		"workers":             workers,
		"current_model":       cmJSON,
		"max_clock_offset_ms": resp.GetMaxClockOffsetMs(),
	})
}
