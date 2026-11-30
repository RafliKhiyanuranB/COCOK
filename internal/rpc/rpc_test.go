package rpc

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	cocoksync "github.com/cocok/cocok/internal/sync"
	"google.golang.org/grpc"
)

func TestMethodSemanticsCompleteness(t *testing.T) {
	seen := make(map[string]bool)
	for _, desc := range AllServiceDescriptors() {
		for _, m := range desc.Methods {
			full := fmt.Sprintf("/%s/%s", desc.ServiceName, m.MethodName)
			seen[full] = true
			if _, ok := MethodSemantics[full]; !ok {
				t.Fatalf("missing semantics classification for RPC method %s", full)
			}
		}
	}
	for k := range MethodSemantics {
		if !seen[k] {
			t.Fatalf("extra unknown RPC method in MethodSemantics: %s", k)
		}
	}
}

type mockMaster struct {
	cocokv1.UnimplementedMasterServiceServer
	execCount atomic.Int32
}

func (m *mockMaster) SubmitJob(_ context.Context, _ *cocokv1.SubmitJobRequest) (*cocokv1.SubmitJobResponse, error) {
	n := m.execCount.Add(1)
	return &cocokv1.SubmitJobResponse{
		Job: &cocokv1.JobRecord{
			JobId: fmt.Sprintf("job-%d", n),
			State: cocokv1.JobState_JOB_STATE_PENDING,
		},
	}, nil
}

func (m *mockMaster) RegisterWorker(_ context.Context, req *cocokv1.RegisterWorkerRequest) (*cocokv1.RegisterWorkerResponse, error) {
	return &cocokv1.RegisterWorkerResponse{
		Accepted: true,
		Peers: []*cocokv1.WorkerInfo{
			{WorkerId: req.GetWorkerId(), Attributes: req.GetAttributes()},
		},
	}, nil
}

func TestAtMostOnceLostReplyCreatesSingleJob(t *testing.T) {
	faults := NewFaultInjector()
	// Drop the first response after handler execution to simulate a lost reply.
	faults.DropNextResponses(cocokv1.MasterService_SubmitJob_FullMethodName, 1)

	srvLamport := &cocoksync.LamportClock{}
	srvVC := cocoksync.NewVectorClock("master")
	srv := grpc.NewServer(grpc.UnaryInterceptor(UnaryServerInterceptor(ServerConfig{
		NodeID:      "master",
		Lamport:     srvLamport,
		VectorClock: srvVC,
		SharedToken: "secret-token",
		Faults:      faults,
	})))
	mm := &mockMaster{}
	cocokv1.RegisterMasterServiceServer(srv, mm)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	cliLamport := &cocoksync.LamportClock{}
	cliVC := cocoksync.NewVectorClock("gw")
	conn, err := Dial(lis.Addr().String(), ClientConfig{
		ClientID:       "gw-1",
		Lamport:        cliLamport,
		VectorClock:    cliVC,
		SharedToken:    "secret-token",
		MaxRetries:     3,
		BaseBackoff:    10 * time.Millisecond,
		DefaultTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	client := cocokv1.NewMasterServiceClient(conn)
	resp, err := client.SubmitJob(context.Background(), &cocokv1.SubmitJobRequest{JobType: "train"})
	if err != nil {
		t.Fatalf("SubmitJob failed after retry: %v", err)
	}
	if resp.GetJob().GetJobId() != "job-1" {
		t.Fatalf("expected job-1, got %s", resp.GetJob().GetJobId())
	}
	if got := mm.execCount.Load(); got != 1 {
		t.Fatalf("expected SubmitJob handler to run exactly once, ran %d times", got)
	}
	if cliLamport.Now() == 0 || srvLamport.Now() == 0 {
		t.Fatal("expected Lamport clocks to advance across RPC")
	}
}

func TestCRC32CCorruptionTriggersRetry(t *testing.T) {
	faults := NewFaultInjector()
	faults.CorruptNextCRC(cocokv1.MasterService_SubmitJob_FullMethodName, 1)

	srv := grpc.NewServer(grpc.UnaryInterceptor(UnaryServerInterceptor(ServerConfig{
		NodeID: "master",
		Faults: faults,
	})))
	mm := &mockMaster{}
	cocokv1.RegisterMasterServiceServer(srv, mm)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := Dial(lis.Addr().String(), ClientConfig{
		ClientID:    "gw-2",
		MaxRetries:  2,
		BaseBackoff: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	client := cocokv1.NewMasterServiceClient(conn)
	resp, err := client.SubmitJob(context.Background(), &cocokv1.SubmitJobRequest{JobType: "train"})
	if err != nil {
		t.Fatalf("expected retry to recover from corrupted CRC, got: %v", err)
	}
	if resp.GetJob().GetJobId() != "job-1" || mm.execCount.Load() != 1 {
		t.Fatalf("expected single execution job-1, got %s count=%d", resp.GetJob().GetJobId(), mm.execCount.Load())
	}
}

func TestCRC32CWithMapFieldsDeterministic(t *testing.T) {
	srv := grpc.NewServer(grpc.UnaryInterceptor(UnaryServerInterceptor(ServerConfig{
		NodeID: "master",
	})))
	cocokv1.RegisterMasterServiceServer(srv, &mockMaster{})

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := Dial(lis.Addr().String(), ClientConfig{
		ClientID:   "w-map",
		MaxRetries: 0, // no retries: even a single mismatch fails immediately
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	client := cocokv1.NewMasterServiceClient(conn)
	attrs := map[string]string{
		"os": "windows", "arch": "amd64", "cpu_cores": "16",
		"memory_gb": "32", "zone": "local-1", "hostname": "laptop-a",
	}
	for i := 0; i < 50; i++ {
		resp, err := client.RegisterWorker(context.Background(), &cocokv1.RegisterWorkerRequest{
			WorkerId:   "worker-1",
			GrpcAddr:   "127.0.0.1:9001",
			Attributes: attrs,
		})
		if err != nil || !resp.GetAccepted() {
			t.Fatalf("iter %d failed CRC32C map check: err=%v", i, err)
		}
	}
}
