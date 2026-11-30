package master

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"net"
)

type fakeWorker struct {
	cocokv1.UnimplementedWorkerServiceServer
	mst         *Server
	runningNow  atomic.Int32
	maxParallel atomic.Int32
	execOrder   []string
	mu          sync.Mutex
}

func (f *fakeWorker) StartTask(_ context.Context, req *cocokv1.StartTaskRequest) (*cocokv1.StartTaskResponse, error) {
	cur := f.runningNow.Add(1)
	for {
		old := f.maxParallel.Load()
		if cur <= old || f.maxParallel.CompareAndSwap(old, cur) {
			break
		}
	}
	f.mu.Lock()
	f.execOrder = append(f.execOrder, req.GetJobId())
	f.mu.Unlock()

	go func() {
		time.Sleep(120 * time.Millisecond)
		f.runningNow.Add(-1)
		_, _ = f.mst.ReportTaskResult(context.Background(), &cocokv1.ReportTaskResultRequest{
			JobId:    req.GetJobId(),
			Attempt:  req.GetAttempt(),
			Rank:     req.GetRank(),
			WorkerId: "w1",
			Success:  true,
			Result: &cocokv1.JobResult{
				ModelVersion: req.GetModelVersion(),
				Committed:    true,
			},
		})
	}()
	return &cocokv1.StartTaskResponse{Started: true}, nil
}

func (f *fakeWorker) CancelTask(_ context.Context, _ *cocokv1.CancelTaskRequest) (*cocokv1.CancelTaskResponse, error) {
	return &cocokv1.CancelTaskResponse{Cancelled: true}, nil
}

func TestCentralizedMutualExclusionAndFIFOQueue(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	defer lis.Close()

	dial := func(ctx context.Context, _ string) (*grpc.ClientConn, error) {
		return grpc.NewClient(
			"passthrough:///w1",
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
	}

	mst := NewServer(Config{
		MasterID:          "m1",
		MasterAddr:        "m1",
		Active:            true,
		HeartbeatInterval: 2 * time.Second,
		Dialer:            dial,
	})
	fw := &fakeWorker{mst: mst}
	srv := grpc.NewServer()
	cocokv1.RegisterWorkerServiceServer(srv, fw)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	mst.Start()
	defer mst.Stop()

	_, err := mst.RegisterWorker(context.Background(), &cocokv1.RegisterWorkerRequest{
		WorkerId: "w1",
		GrpcAddr: "w1",
	})
	if err != nil {
		t.Fatal(err)
	}

	r1, err := mst.SubmitJob(context.Background(), &cocokv1.SubmitJobRequest{JobType: "train"})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := mst.SubmitJob(context.Background(), &cocokv1.SubmitJobRequest{JobType: "train"})
	if err != nil {
		t.Fatal(err)
	}

	// Wait for both jobs to complete
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		g1, _ := mst.GetJob(context.Background(), &cocokv1.GetJobRequest{JobId: r1.GetJob().GetJobId()})
		g2, _ := mst.GetJob(context.Background(), &cocokv1.GetJobRequest{JobId: r2.GetJob().GetJobId()})
		if g1.GetJob().GetState() == cocokv1.JobState_JOB_STATE_SUCCEEDED &&
			g2.GetJob().GetState() == cocokv1.JobState_JOB_STATE_SUCCEEDED {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	if fw.maxParallel.Load() != 1 {
		t.Fatalf("mutual exclusion violated: maxParallel=%d, want 1", fw.maxParallel.Load())
	}
	fw.mu.Lock()
	defer fw.mu.Unlock()
	if len(fw.execOrder) != 2 || fw.execOrder[0] != r1.GetJob().GetJobId() || fw.execOrder[1] != r2.GetJob().GetJobId() {
		t.Fatalf("expected FIFO order [%s, %s], got %v", r1.GetJob().GetJobId(), r2.GetJob().GetJobId(), fw.execOrder)
	}
}
