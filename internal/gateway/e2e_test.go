package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/gateway"
	"github.com/cocok/cocok/internal/master"
	"github.com/cocok/cocok/internal/rpc"
	cocoksync "github.com/cocok/cocok/internal/sync"
	"github.com/cocok/cocok/internal/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type memCluster struct {
	mu        sync.RWMutex
	listeners map[string]*bufconn.Listener
	servers   map[string]*grpc.Server
	master    *master.Server
	workers   map[string]*worker.Node
	gw        *gateway.Server
}

func newMemCluster() *memCluster {
	return &memCluster{
		listeners: make(map[string]*bufconn.Listener),
		servers:   make(map[string]*grpc.Server),
		workers:   make(map[string]*worker.Node),
	}
}

func (c *memCluster) dial(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	c.mu.RLock()
	lis, ok := c.listeners[addr]
	c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("node %s unreachable", addr)
	}
	return grpc.NewClient(
		"passthrough:///"+addr,
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(32<<20), grpc.MaxCallSendMsgSize(32<<20)),
	)
}

func (c *memCluster) startMaster(addr string, hbInterval time.Duration) *master.Server {
	mst := master.NewServer(master.Config{
		MasterID:          "master-1",
		MasterAddr:        addr,
		Active:            true,
		HeartbeatInterval: hbInterval,
		MissedLimit:       3,
		MaxAttempts:       3,
		Dialer:            c.dial,
	})
	srv := grpc.NewServer(grpc.UnaryInterceptor(rpc.UnaryServerInterceptor(rpc.ServerConfig{
		NodeID:      "master-1",
		Lamport:     &cocoksync.LamportClock{},
		VectorClock: cocoksync.NewVectorClock("master-1"),
	})))
	cocokv1.RegisterMasterServiceServer(srv, mst)
	lis := bufconn.Listen(1 << 20)
	c.mu.Lock()
	c.listeners[addr] = lis
	c.servers[addr] = srv
	c.master = mst
	c.mu.Unlock()
	mst.Start()
	go func() { _ = srv.Serve(lis) }()
	return mst
}

func (c *memCluster) crashNode(addr string) {
	c.mu.Lock()
	srv := c.servers[addr]
	lis := c.listeners[addr]
	w := c.workers[addr]
	delete(c.servers, addr)
	delete(c.listeners, addr)
	delete(c.workers, addr)
	c.mu.Unlock()

	if w != nil {
		w.Stop()
	}
	if addr == "master" && c.master != nil {
		c.master.Stop()
	}
	if srv != nil {
		srv.Stop()
	}
	if lis != nil {
		_ = lis.Close()
	}
}

func (c *memCluster) startWorker(id, addr, masterAddr string, hbInterval time.Duration, attrs map[string]string) *worker.Node {
	w := worker.NewNode(worker.Config{
		WorkerID:          id,
		GrpcAddr:          addr,
		MasterAddr:        masterAddr,
		ChordM:            16,
		ReplicationFactor: 2,
		Attributes:        attrs,
		HeartbeatInterval: hbInterval,
		MissedMasterLimit: 3,
		Dialer:            c.dial,
		EnableStandby:     true,
	})
	srv := grpc.NewServer(grpc.UnaryInterceptor(rpc.UnaryServerInterceptor(rpc.ServerConfig{
		NodeID:      id,
		Lamport:     &cocoksync.LamportClock{},
		VectorClock: cocoksync.NewVectorClock(id),
	})))
	w.RegisterServices(srv)
	lis := bufconn.Listen(1 << 20)
	c.mu.Lock()
	c.listeners[addr] = lis
	c.servers[addr] = srv
	c.workers[addr] = w
	c.mu.Unlock()
	go func() { _ = srv.Serve(lis) }()
	if err := w.Start(context.Background()); err != nil {
		panic(err)
	}
	return w
}

func (c *memCluster) startGateway(addr, masterAddr string, peers []string) *gateway.Server {
	gw := gateway.NewServer(gateway.Config{
		GatewayID:    "gw-1",
		MasterAddr:   masterAddr,
		KnownPeers:   peers,
		ChordM:       16,
		CallbackAddr: addr,
		Dialer:       c.dial,
	})
	srv := grpc.NewServer()
	cocokv1.RegisterChordServiceServer(srv, gw.InvalidateLeaseHandler())
	lis := bufconn.Listen(1 << 20)
	c.mu.Lock()
	c.listeners[addr] = lis
	c.servers[addr] = srv
	c.gw = gw
	c.mu.Unlock()
	go func() { _ = srv.Serve(lis) }()
	return gw
}

func (c *memCluster) shutdown() {
	c.mu.Lock()
	addrs := make([]string, 0, len(c.servers))
	for a := range c.servers {
		addrs = append(addrs, a)
	}
	gw := c.gw
	mst := c.master
	c.mu.Unlock()

	if gw != nil {
		gw.Close()
	}
	for _, a := range addrs {
		c.crashNode(a)
	}
	if mst != nil {
		mst.Stop()
	}
}

func httpDo(h http.Handler, method, path string, body any, headers map[string]string) *httptest.ResponseRecorder {
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, r)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func waitForJobTerminal(t *testing.T, h http.Handler, jobID string, timeout time.Duration) gateway.JobJSON {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		rec := httpDo(h, "GET", "/api/v1/jobs/"+jobID, nil, nil)
		if rec.Code == http.StatusOK {
			var jj gateway.JobJSON
			if err := json.Unmarshal(rec.Body.Bytes(), &jj); err == nil {
				if jj.State == "SUCCEEDED" || jj.State == "FAILED" || jj.State == "CANCELLED" {
					return jj
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("job %s did not reach terminal state within %s", jobID, timeout)
	return gateway.JobJSON{}
}

func TestFullE2ERESTTrainingCacheFaultsAndBullyElection(t *testing.T) {
	cl := newMemCluster()
	defer cl.shutdown()

	hb := 150 * time.Millisecond
	cl.startMaster("master", hb)
	cl.startWorker("worker-1", "w1", "master", hb, map[string]string{"os": "linux", "memory_gb": "16"})
	cl.startWorker("worker-2", "w2", "master", hb, map[string]string{"os": "linux", "memory_gb": "8"})
	cl.startWorker("worker-3", "w3", "master", hb, map[string]string{"os": "windows", "memory_gb": "8"})
	cl.startWorker("worker-4", "w4", "master", hb, map[string]string{"os": "linux", "memory_gb": "16"})

	gw := cl.startGateway("gw-cb", "master", []string{"w1", "w2", "w3", "w4"})
	h := gw.Handler()

	// Allow Chord ring to stabilize
	time.Sleep(600 * time.Millisecond)

	// 1. FR-09: Web UI served at GET /
	uiRec := httptest.NewRequest("GET", "/", nil)
	uiW := httptest.NewRecorder()
	h.ServeHTTP(uiW, uiRec)
	if uiW.Code != http.StatusOK || !strings.Contains(uiW.Body.String(), "COCOK") {
		t.Fatalf("expected embedded web UI at /, got code=%d", uiW.Code)
	}

	// 2. FR-01: Invalid payload -> RFC 9457 application/problem+json
	badRec := httpDo(h, "GET", "/api/v1/users/user-00001/recommendations?limit=999", nil, nil)
	if badRec.Code != http.StatusBadRequest || !strings.Contains(badRec.Header().Get("Content-Type"), "application/problem+json") {
		t.Fatalf("expected 400 problem+json, got %d %s", badRec.Code, badRec.Header().Get("Content-Type"))
	}

	// 3. FR-01 + FR-04 + FR-07: Submit job with attribute requirements (os=linux -> 3 workers)
	subRec := httpDo(h, "POST", "/api/v1/jobs", map[string]any{
		"source":       "synthetic",
		"seed":         42,
		"num_users":    80,
		"num_items":    40,
		"num_clusters": 4,
		"top_k":        10,
		"requirements": []string{"os=linux"},
	}, nil)
	if subRec.Code != http.StatusAccepted || subRec.Header().Get("Location") == "" {
		t.Fatalf("expected 202 Accepted with Location, got %d body=%s", subRec.Code, subRec.Body.String())
	}
	var submitted gateway.JobJSON
	_ = json.Unmarshal(subRec.Body.Bytes(), &submitted)

	doneJob := waitForJobTerminal(t, h, submitted.JobID, 10*time.Second)
	if doneJob.State != "SUCCEEDED" || doneJob.WorldSize != 3 || !doneJob.Result.Committed {
		t.Fatalf("expected SUCCEEDED with world_size=3 committed=true, got %+v", doneJob)
	}

	// 4. FR-01: Conditional GET (ETag / If-None-Match -> 304 Not Modified)
	getRec := httpDo(h, "GET", "/api/v1/jobs/"+submitted.JobID, nil, nil)
	etag := getRec.Header().Get("ETag")
	if etag == "" {
		t.Fatal("expected ETag header on GET /jobs/{id}")
	}
	condRec := httpDo(h, "GET", "/api/v1/jobs/"+submitted.JobID, nil, map[string]string{"If-None-Match": etag})
	if condRec.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified, got %d", condRec.Code)
	}

	// 5. FR-06 + FR-08: Online recommendations (1st -> chord, 2nd -> edge, cold-start -> popular)
	rec1 := httpDo(h, "GET", "/api/v1/users/user-00001/recommendations?limit=5", nil, nil)
	if rec1.Code != http.StatusOK {
		t.Fatalf("rec1 failed: %d %s", rec1.Code, rec1.Body.String())
	}
	var r1 gateway.RecommendationResponse
	_ = json.Unmarshal(rec1.Body.Bytes(), &r1)
	if r1.Source != "chord" || len(r1.Recommendations) != 5 {
		t.Fatalf("expected source=chord with 5 recs, got source=%s len=%d", r1.Source, len(r1.Recommendations))
	}

	rec2 := httpDo(h, "GET", "/api/v1/users/user-00001/recommendations?limit=5", nil, nil)
	var r2 gateway.RecommendationResponse
	_ = json.Unmarshal(rec2.Body.Bytes(), &r2)
	if r2.Source != "edge" {
		t.Fatalf("expected 2nd lookup source=edge, got %s", r2.Source)
	}

	coldRec := httpDo(h, "GET", "/api/v1/users/brand-new-user/recommendations?limit=5", nil, nil)
	var rCold gateway.RecommendationResponse
	_ = json.Unmarshal(coldRec.Body.Bytes(), &rCold)
	if !rCold.ColdStart || len(rCold.Recommendations) != 5 {
		t.Fatalf("expected cold_start=true with 5 popular items, got %+v", rCold)
	}

	// 6. Demo 4 / FR-08: Retrain with different seed -> callback invalidates L1 & L2 cache!
	sub2 := httpDo(h, "POST", "/api/v1/jobs", map[string]any{
		"source":    "synthetic",
		"seed":      101,
		"num_users": 80,
		"num_items": 40,
		"top_k":     10,
	}, nil)
	var s2 gateway.JobJSON
	_ = json.Unmarshal(sub2.Body.Bytes(), &s2)
	done2 := waitForJobTerminal(t, h, s2.JobID, 10*time.Second)
	if done2.State != "SUCCEEDED" {
		t.Fatalf("retrain failed: %+v", done2)
	}

	recAfterRetrain := httpDo(h, "GET", "/api/v1/users/user-00001/recommendations?limit=5", nil, nil)
	var r3 gateway.RecommendationResponse
	_ = json.Unmarshal(recAfterRetrain.Body.Bytes(), &r3)
	if r3.ModelVersion == r1.ModelVersion || r3.Source == "edge" {
		t.Fatalf("expected cache invalidated & new model version; old=%s new=%s src=%s", r1.ModelVersion, r3.ModelVersion, r3.Source)
	}

	// 7. FR-07 / NFR-02: Worker crash during running job -> job reschedules and succeeds on remaining workers!
	subCrash := httpDo(h, "POST", "/api/v1/jobs", map[string]any{
		"source":      "synthetic",
		"seed":        55,
		"num_users":   60,
		"num_items":   30,
		"top_k":       8,
		"throttle_ms": 150, // keep ring running briefly while we kill worker-3
	}, nil)
	var sCrash gateway.JobJSON
	_ = json.Unmarshal(subCrash.Body.Bytes(), &sCrash)
	time.Sleep(180 * time.Millisecond)
	cl.crashNode("w3")
	doneCrash := waitForJobTerminal(t, h, sCrash.JobID, 12*time.Second)
	if doneCrash.State != "SUCCEEDED" || doneCrash.Attempt < 2 {
		t.Fatalf("expected crashed job to reschedule & succeed (attempt >= 2), got state=%s attempt=%d err=%s",
			doneCrash.State, doneCrash.Attempt, doneCrash.Error)
	}

	// 8. NFR-02 + FR-12: Kill Master -> read path still serves recommendations AND Bully elects worker-4 as Acting Master!
	cl.crashNode("master")
	readWhileMasterDown := httpDo(h, "GET", "/api/v1/users/user-00002/recommendations?limit=5", nil, nil)
	if readWhileMasterDown.Code != http.StatusOK {
		t.Fatalf("expected read path alive while master down, got %d", readWhileMasterDown.Code)
	}

	// Wait for Bully election (3 missed heartbeats @ 150ms = ~450-800ms)
	deadline := time.Now().Add(6 * time.Second)
	var electedMasterID string
	for time.Now().Before(deadline) {
		cRec := httpDo(h, "GET", "/api/v1/cluster", nil, nil)
		if cRec.Code == http.StatusOK {
			var body map[string]any
			_ = json.Unmarshal(cRec.Body.Bytes(), &body)
			if role, _ := body["master_role"].(string); role == "NODE_ROLE_ACTING_MASTER" {
				electedMasterID, _ = body["master_id"].(string)
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if electedMasterID != "worker-4" {
		t.Fatalf("expected Bully election winner worker-4 (highest live ID), got %q", electedMasterID)
	}

	// Submit a new job after Master failover -> Acting Master executes it!
	subPostFailover := httpDo(h, "POST", "/api/v1/jobs", map[string]any{
		"source":    "synthetic",
		"seed":      77,
		"num_users": 50,
		"num_items": 25,
		"top_k":     5,
	}, nil)
	if subPostFailover.Code != http.StatusAccepted {
		t.Fatalf("expected job submit to recover on Acting Master, got %d %s", subPostFailover.Code, subPostFailover.Body.String())
	}
	var sFailover gateway.JobJSON
	_ = json.Unmarshal(subPostFailover.Body.Bytes(), &sFailover)
	donePost := waitForJobTerminal(t, h, sFailover.JobID, 10*time.Second)
	if donePost.State != "SUCCEEDED" {
		t.Fatalf("expected post-failover job SUCCEEDED, got %+v", donePost)
	}
}
