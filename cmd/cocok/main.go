// Command cocok is the single cross-platform binary for COCOK: Distributed Recommendation Engine.
// Subcommands:
//   - master:  Run the Master coordinator (gRPC)
//   - worker:  Run a Worker node (WorkerService + ChordService + standby MasterService)
//   - gateway: Run the HTTP/1.1 REST API & embedded Web UI Gateway
//   - local:   Run Master + Gateway + N Workers in one process (demo fallback)
//   - bench:   Run latency (NFR-01) and speedup (NFR-03) benchmarks
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/gateway"
	"github.com/cocok/cocok/internal/job"
	"github.com/cocok/cocok/internal/master"
	"github.com/cocok/cocok/internal/mpi"
	"github.com/cocok/cocok/internal/rpc"
	cocoksync "github.com/cocok/cocok/internal/sync"
	"github.com/cocok/cocok/internal/worker"
	"google.golang.org/grpc"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]

	switch sub {
	case "master":
		runMaster(args)
	case "worker":
		runWorker(args)
	case "gateway":
		runGateway(args)
	case "local":
		runLocal(args)
	case "bench":
		runBench(args)
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", sub)
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Println(`COCOK — Distributed Recommendation Engine v1.0

Usage:
  cocok <subcommand> [flags]

Subcommands:
  master    Start the Master coordinator (gRPC)
  worker    Start a Worker node (--join <master-addr>)
  gateway   Start the REST & Web UI Gateway (HTTP/1.1)
  local     Run Master + Gateway + P Workers in a single process
  bench     Run serving latency (NFR-01) and training speedup (NFR-03) benchmarks`)
}

type attrFlags map[string]string

func (a attrFlags) String() string { return fmt.Sprintf("%v", map[string]string(a)) }
func (a attrFlags) Set(v string) error {
	kv := strings.SplitN(v, "=", 2)
	if len(kv) != 2 || kv[0] == "" {
		return fmt.Errorf("attribute must be key=value, got %q", v)
	}
	a[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
	return nil
}

func resolveAdvertiseAddr(listenAddr, advertise string) string {
	if advertise != "" {
		return advertise
	}
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return listenAddr
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		if ip := detectLANIP(); ip != "" {
			return net.JoinHostPort(ip, port)
		}
		return net.JoinHostPort("127.0.0.1", port)
	}
	return listenAddr
}

func detectLANIP() string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return ""
	}
	for _, iface := range ifaces {
		if (iface.Flags&net.FlagUp) == 0 || (iface.Flags&net.FlagLoopback) != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			if ipNet, ok := a.(*net.IPNet); ok && ipNet.IP.To4() != nil {
				return ipNet.IP.To4().String()
			}
		}
	}
	return ""
}

func waitSignal() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
}

func runMaster(args []string) {
	fs := flag.NewFlagSet("master", flag.ExitOnError)
	id := fs.String("id", "master-1", "Master ID")
	listen := fs.String("listen", ":9000", "gRPC listen address")
	advertise := fs.String("advertise", "", "Advertised gRPC address for peers")
	hb := fs.Duration("heartbeat", 2*time.Second, "Heartbeat interval")
	token := fs.String("token", "", "Optional shared RPC token")
	dropSubmit := fs.Int("fault-drop-submit", 0, "Inject dropped SubmitJob responses for at-most-once demo")
	_ = fs.Parse(args)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	adv := resolveAdvertiseAddr(*listen, *advertise)

	faults := rpc.NewFaultInjector()
	if *dropSubmit > 0 {
		faults.DropNextResponses(cocokv1.MasterService_SubmitJob_FullMethodName, *dropSubmit)
	}

	mst := master.NewServer(master.Config{
		MasterID:          *id,
		MasterAddr:        adv,
		Active:            true,
		HeartbeatInterval: *hb,
		MissedLimit:       3,
		MaxAttempts:       3,
		Logger:            logger,
		RPCClientCfg: rpc.ClientConfig{
			ClientID:    *id,
			SharedToken: *token,
			Logger:      logger,
		},
	})

	srv := grpc.NewServer(
		grpc.UnaryInterceptor(rpc.UnaryServerInterceptor(rpc.ServerConfig{
			NodeID:      *id,
			Lamport:     &cocoksync.LamportClock{},
			VectorClock: cocoksync.NewVectorClock(*id),
			SharedToken: *token,
			Logger:      logger,
			Faults:      faults,
		})),
		grpc.MaxRecvMsgSize(64<<20),
		grpc.MaxSendMsgSize(64<<20),
	)
	cocokv1.RegisterMasterServiceServer(srv, mst)

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		logger.Error("master listen failed", "err", err)
		os.Exit(1)
	}
	if strings.HasSuffix(adv, ":0") {
		adv = resolveAdvertiseAddr(lis.Addr().String(), *advertise)
		mst.SetAddr(adv)
	}

	mst.Start()
	go func() {
		logger.Info("COCOK Master listening", "id", *id, "listen", *listen, "advertise", adv)
		if err := srv.Serve(lis); err != nil {
			logger.Error("master serve stopped", "err", err)
		}
	}()

	waitSignal()
	logger.Info("shutting down Master...")
	mst.Stop()
	srv.GracefulStop()
}

func runWorker(args []string) {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	host, _ := os.Hostname()
	if host == "" {
		host = "worker"
	}
	id := fs.String("id", host, "Unique Worker ID (higher ID wins Bully election)")
	listen := fs.String("listen", ":9001", "gRPC listen address")
	advertise := fs.String("advertise", "", "Advertised gRPC address")
	join := fs.String("join", "127.0.0.1:9000", "Master gRPC address")
	chordSeed := fs.String("chord-seed", "", "Optional Chord seed peer address")
	hb := fs.Duration("heartbeat", 2*time.Second, "Heartbeat interval")
	token := fs.String("token", "", "Optional shared RPC token")
	abort2PC := fs.Bool("fault-abort-2pc", false, "Inject 2PC abort before commit for demo")
	attrs := make(attrFlags)
	fs.Var(attrs, "attr", "Custom worker attribute key=value (repeatable)")
	_ = fs.Parse(args)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		logger.Error("worker listen failed", "err", err)
		os.Exit(1)
	}
	adv := resolveAdvertiseAddr(lis.Addr().String(), *advertise)
	if !strings.HasSuffix(*listen, ":0") && *advertise == "" {
		adv = resolveAdvertiseAddr(*listen, *advertise)
	}

	lamport := &cocoksync.LamportClock{}
	vc := cocoksync.NewVectorClock(*id)

	w := worker.NewNode(worker.Config{
		WorkerID:          *id,
		GrpcAddr:          adv,
		MasterAddr:        *join,
		ChordSeedAddr:     *chordSeed,
		ChordM:            32,
		ReplicationFactor: 2,
		Attributes:        map[string]string(attrs),
		HeartbeatInterval: *hb,
		MissedMasterLimit: 3,
		SharedToken:       *token,
		Logger:            logger,
		EnableStandby:     true,
		AbortBeforeCommit: *abort2PC,
		Lamport:           lamport,
		VectorClock:       vc,
	})

	srv := grpc.NewServer(
		grpc.UnaryInterceptor(rpc.UnaryServerInterceptor(rpc.ServerConfig{
			NodeID:      *id,
			Lamport:     lamport,
			VectorClock: vc,
			SharedToken: *token,
			Logger:      logger,
		})),
		grpc.MaxRecvMsgSize(64<<20),
		grpc.MaxSendMsgSize(64<<20),
	)
	w.RegisterServices(srv)

	go func() {
		logger.Info("COCOK Worker gRPC listening", "worker_id", *id, "addr", adv, "master", *join)
		if err := srv.Serve(lis); err != nil {
			logger.Error("worker serve stopped", "err", err)
		}
	}()

	if err := w.Start(context.Background()); err != nil {
		logger.Error("worker start failed", "err", err)
		os.Exit(1)
	}

	waitSignal()
	logger.Info("shutting down Worker...", "worker_id", *id)
	_ = w.ChordNode().Leave(context.Background())
	w.Stop()
	srv.GracefulStop()
}

func runGateway(args []string) {
	fs := flag.NewFlagSet("gateway", flag.ExitOnError)
	httpAddr := fs.String("http", ":8080", "HTTP listen address for REST and Web UI")
	masterAddr := fs.String("master", "127.0.0.1:9000", "Master gRPC address")
	peersCSV := fs.String("peers", "", "Comma-separated Chord/Worker seed gRPC addresses")
	cbListen := fs.String("callback-listen", ":0", "gRPC callback listen address for lease invalidation")
	token := fs.String("token", "", "Optional shared RPC token")
	_ = fs.Parse(args)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	var peers []string
	for _, p := range strings.Split(*peersCSV, ",") {
		if p = strings.TrimSpace(p); p != "" {
			peers = append(peers, p)
		}
	}

	cbLis, err := net.Listen("tcp", *cbListen)
	if err != nil {
		logger.Error("gateway callback listen failed", "err", err)
		os.Exit(1)
	}
	cbAdv := resolveAdvertiseAddr(cbLis.Addr().String(), "")

	gw := gateway.NewServer(gateway.Config{
		GatewayID:    "gateway-1",
		MasterAddr:   *masterAddr,
		KnownPeers:   peers,
		ChordM:       32,
		CallbackAddr: cbAdv,
		SharedToken:  *token,
		Logger:       logger,
	})

	cbSrv := grpc.NewServer()
	cocokv1.RegisterChordServiceServer(cbSrv, gw.InvalidateLeaseHandler())
	go func() { _ = cbSrv.Serve(cbLis) }()

	httpSrv := &http.Server{
		Addr:              *httpAddr,
		Handler:           gw.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		logger.Info("COCOK Gateway HTTP listening", "http", *httpAddr, "master", *masterAddr, "callback", cbAdv)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("gateway http failed", "err", err)
			os.Exit(1)
		}
	}()

	waitSignal()
	logger.Info("shutting down Gateway...")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_ = httpSrv.Shutdown(ctx)
	cancel()
	gw.Close()
	cbSrv.GracefulStop()
}

func runLocal(args []string) {
	fs := flag.NewFlagSet("local", flag.ExitOnError)
	httpAddr := fs.String("http", ":8080", "HTTP listen address for REST and Web UI")
	numWorkers := fs.Int("workers", 4, "Number of local workers")
	hb := fs.Duration("heartbeat", 2*time.Second, "Heartbeat interval")
	token := fs.String("token", "", "Optional shared RPC token")
	_ = fs.Parse(args)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// 1. Start Master on ephemeral TCP port
	mLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		logger.Error("local master listen failed", "err", err)
		os.Exit(1)
	}
	mAddr := mLis.Addr().String()
	mst := master.NewServer(master.Config{
		MasterID:          "master-local",
		MasterAddr:        mAddr,
		Active:            true,
		HeartbeatInterval: *hb,
		MissedLimit:       3,
		MaxAttempts:       3,
		Logger:            logger,
		RPCClientCfg:      rpc.ClientConfig{ClientID: "master-local", SharedToken: *token, Logger: logger},
	})
	mSrv := grpc.NewServer(
		grpc.UnaryInterceptor(rpc.UnaryServerInterceptor(rpc.ServerConfig{
			NodeID:      "master-local",
			Lamport:     &cocoksync.LamportClock{},
			VectorClock: cocoksync.NewVectorClock("master-local"),
			SharedToken: *token,
			Logger:      logger,
		})),
		grpc.MaxRecvMsgSize(64<<20),
		grpc.MaxSendMsgSize(64<<20),
	)
	cocokv1.RegisterMasterServiceServer(mSrv, mst)
	mst.Start()
	go func() { _ = mSrv.Serve(mLis) }()

	// 2. Start N Workers on ephemeral TCP ports
	var workers []*worker.Node
	var wSrvs []*grpc.Server
	var peerAddrs []string
	for i := 1; i <= *numWorkers; i++ {
		wid := fmt.Sprintf("worker-%d", i)
		wLis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			logger.Error("local worker listen failed", "err", err)
			os.Exit(1)
		}
		wAddr := wLis.Addr().String()
		peerAddrs = append(peerAddrs, wAddr)

		lamport := &cocoksync.LamportClock{}
		vc := cocoksync.NewVectorClock(wid)
		w := worker.NewNode(worker.Config{
			WorkerID:          wid,
			GrpcAddr:          wAddr,
			MasterAddr:        mAddr,
			ChordM:            32,
			ReplicationFactor: 2,
			Attributes:        map[string]string{"zone": fmt.Sprintf("local-%d", i)},
			HeartbeatInterval: *hb,
			MissedMasterLimit: 3,
			SharedToken:       *token,
			Logger:            logger,
			EnableStandby:     true,
			Lamport:           lamport,
			VectorClock:       vc,
		})
		wSrv := grpc.NewServer(
			grpc.UnaryInterceptor(rpc.UnaryServerInterceptor(rpc.ServerConfig{
				NodeID:      wid,
				Lamport:     lamport,
				VectorClock: vc,
				SharedToken: *token,
				Logger:      logger,
			})),
			grpc.MaxRecvMsgSize(64<<20),
			grpc.MaxSendMsgSize(64<<20),
		)
		w.RegisterServices(wSrv)
		go func(s *grpc.Server, l net.Listener) { _ = s.Serve(l) }(wSrv, wLis)
		if err := w.Start(context.Background()); err != nil {
			logger.Error("local worker start failed", "worker_id", wid, "err", err)
			os.Exit(1)
		}
		workers = append(workers, w)
		wSrvs = append(wSrvs, wSrv)
	}

	// 3. Start Gateway + callback listener
	cbLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		logger.Error("local gateway callback listen failed", "err", err)
		os.Exit(1)
	}
	gw := gateway.NewServer(gateway.Config{
		GatewayID:    "gateway-local",
		MasterAddr:   mAddr,
		KnownPeers:   peerAddrs,
		ChordM:       32,
		CallbackAddr: cbLis.Addr().String(),
		SharedToken:  *token,
		Logger:       logger,
	})
	cbSrv := grpc.NewServer()
	cocokv1.RegisterChordServiceServer(cbSrv, gw.InvalidateLeaseHandler())
	go func() { _ = cbSrv.Serve(cbLis) }()

	httpSrv := &http.Server{
		Addr:              *httpAddr,
		Handler:           gw.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		logger.Info("COCOK Local Mode ready", "web_ui", "http://localhost"+*httpAddr, "workers", *numWorkers, "master", mAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http serve error", "err", err)
			os.Exit(1)
		}
	}()

	waitSignal()
	logger.Info("shutting down COCOK local cluster...")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_ = httpSrv.Shutdown(ctx)
	cancel()
	gw.Close()
	cbSrv.GracefulStop()
	for _, w := range workers {
		w.Stop()
	}
	for _, s := range wSrvs {
		s.Stop()
	}
	mst.Stop()
	mSrv.Stop()
}

func runBench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	numUsers := fs.Int("users", 20000, "Benchmark number of users (NFR-03)")
	numItems := fs.Int("items", 4000, "Benchmark number of items (NFR-03)")
	topK := fs.Int("k", 20, "Top-K neighbors")
	requests := fs.Int("requests", 200, "Number of recommendation requests for latency benchmark (NFR-01)")
	_ = fs.Parse(args)

	fmt.Printf("=== COCOK Benchmark Suite ===\n")
	fmt.Printf("Dataset: %d users, %d items, top_k=%d\n\n", *numUsers, *numItems, *topK)

	ctx := context.Background()
	params := &cocokv1.TrainParams{
		Source:      "synthetic",
		Seed:        42,
		NumUsers:    int32(*numUsers),
		NumItems:    int32(*numItems),
		NumClusters: 8,
		TopK:        int32(*topK),
	}

	runTrainP := func(P int) (time.Duration, *job.MemoryStore, *cocokv1.JobResult) {
		store := job.NewMemoryStore()
		bus := mpi.NewInProcessBus()
		tj := &job.TrainJob{}
		var res0 *cocokv1.JobResult
		var wg sync.WaitGroup
		wg.Add(P)
		t0 := time.Now()
		for r := 0; r < P; r++ {
			mb := bus.Register("bench", int32(P), r)
			comm := mpi.NewCommunicator("bench", int32(P), r, P, bus, mb)
			go func(rank int, c *mpi.Communicator) {
				defer wg.Done()
				res, err := tj.Run(ctx, c, store, params, "v1", 1, job.RunOptions{})
				if err != nil {
					fmt.Fprintf(os.Stderr, "bench rank %d error: %v\n", rank, err)
					return
				}
				if rank == 0 {
					res0 = res
				}
			}(r, comm)
		}
		wg.Wait()
		return time.Since(t0), store, res0
	}

	d1, _, r1 := runTrainP(1)
	fmt.Printf("[NFR-03] Training P=1: %v (PhaseA=%dms, PhaseB=%dms, Pairs=%d, Ratings=%d)\n",
		d1.Round(time.Millisecond), r1.GetPhaseAMs(), r1.GetPhaseBMs(), r1.GetPairsCompared(), r1.GetTotalRatings())

	d4, _, r4 := runTrainP(4)
	speedup := float64(d1) / float64(d4)
	fmt.Printf("[NFR-03] Training P=4: %v (PhaseA=%dms, PhaseB=%dms, Pairs=%d)\n",
		d4.Round(time.Millisecond), r4.GetPhaseAMs(), r4.GetPhaseBMs(), r4.GetPairsCompared())
	fmt.Printf("[NFR-03] Speedup (P=4 vs P=1): %.2fx\n\n", speedup)

	// NFR-01 Latency Benchmark on live 4-worker local cluster via HTTP Handler
	mLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintf(os.Stderr, "bench tcp listen error: %v\n", err)
		os.Exit(1)
	}
	mAddr := mLis.Addr().String()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mst := master.NewServer(master.Config{MasterID: "bench-m", MasterAddr: mAddr, Active: true, Logger: logger})
	mSrv := grpc.NewServer()
	cocokv1.RegisterMasterServiceServer(mSrv, mst)
	mst.Start()
	go func() { _ = mSrv.Serve(mLis) }()

	var peers []string
	var ws []*worker.Node
	var wSrvs []*grpc.Server
	for i := 1; i <= 4; i++ {
		wl, _ := net.Listen("tcp", "127.0.0.1:0")
		wa := wl.Addr().String()
		peers = append(peers, wa)
		w := worker.NewNode(worker.Config{
			WorkerID: fmt.Sprintf("bw-%d", i),
			GrpcAddr: wa,
			MasterAddr: mAddr,
			ChordM: 32,
			ReplicationFactor: 2,
			Logger: logger,
		})
		s := grpc.NewServer()
		w.RegisterServices(s)
		go func(gs *grpc.Server, l net.Listener) { _ = gs.Serve(l) }(s, wl)
		_ = w.Start(ctx)
		ws = append(ws, w)
		wSrvs = append(wSrvs, s)
	}
	time.Sleep(500 * time.Millisecond)

	gw := gateway.NewServer(gateway.Config{
		GatewayID:  "bench-gw",
		MasterAddr: mAddr,
		KnownPeers: peers,
		ChordM:     32,
		Logger:     logger,
	})
	defer func() {
		gw.Close()
		for _, w := range ws {
			w.Stop()
		}
		for _, s := range wSrvs {
			s.Stop()
		}
		mst.Stop()
		mSrv.Stop()
	}()

	// Train a quick serving model (500 users, 250 items)
	subBody, _ := json.Marshal(map[string]any{
		"source": "synthetic", "seed": 42, "num_users": 500, "num_items": 250, "top_k": 15,
	})
	rec := httptest.NewRecorder()
	gw.Handler().ServeHTTP(rec, httptest.NewRequest("POST", "/api/v1/jobs", strings.NewReader(string(subBody))))
	var jj gateway.JobJSON
	_ = json.Unmarshal(rec.Body.Bytes(), &jj)
	for {
		gr := httptest.NewRecorder()
		gw.Handler().ServeHTTP(gr, httptest.NewRequest("GET", "/api/v1/jobs/"+jj.JobID, nil))
		_ = json.Unmarshal(gr.Body.Bytes(), &jj)
		if jj.State == "SUCCEEDED" || jj.State == "FAILED" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Measure cold cache latencies (distinct users) & warm cache latencies (repeated users)
	coldLat := make([]float64, 0, *requests)
	warmLat := make([]float64, 0, *requests)
	for i := 1; i <= *requests; i++ {
		uid := fmt.Sprintf("user-%05d", i)
		t0 := time.Now()
		rr := httptest.NewRecorder()
		gw.Handler().ServeHTTP(rr, httptest.NewRequest("GET", "/api/v1/users/"+uid+"/recommendations?limit=10", nil))
		coldLat = append(coldLat, float64(time.Since(t0).Microseconds())/1000.0)
	}
	for i := 1; i <= *requests; i++ {
		uid := fmt.Sprintf("user-%05d", (i%20)+1)
		t0 := time.Now()
		rr := httptest.NewRecorder()
		gw.Handler().ServeHTTP(rr, httptest.NewRequest("GET", "/api/v1/users/"+uid+"/recommendations?limit=10", nil))
		warmLat = append(warmLat, float64(time.Since(t0).Microseconds())/1000.0)
	}

	sort.Float64s(coldLat)
	sort.Float64s(warmLat)
	p := func(arr []float64, q float64) float64 {
		idx := int(math.Ceil(q*float64(len(arr)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(arr) {
			idx = len(arr) - 1
		}
		return arr[idx]
	}
	fmt.Printf("[NFR-01] Cold Cache Latency (%d reqs): p50=%.2fms p95=%.2fms p99=%.2fms\n",
		len(coldLat), p(coldLat, 0.50), p(coldLat, 0.95), p(coldLat, 0.99))
	fmt.Printf("[NFR-01] Warm Cache Latency (%d reqs): p50=%.2fms p95=%.2fms p99=%.2fms\n",
		len(warmLat), p(warmLat, 0.50), p(warmLat, 0.95), p(warmLat, 0.99))
	_ = strconv.Itoa(0)
}
