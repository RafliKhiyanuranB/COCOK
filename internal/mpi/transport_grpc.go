package mpi

import (
	"context"
	"fmt"
	"sync"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"github.com/cocok/cocok/internal/rpc"
	"github.com/cocok/cocok/internal/wire"
	"google.golang.org/grpc"
)

// GRPCTransport sends MPI envelopes over gRPC WorkerService/MPISend using
// explicit CRC32C payload verification and at-most-once RPC semantics.
type GRPCTransport struct {
	mu       sync.RWMutex
	peers    map[int]string // rank -> grpc addr
	conns    map[string]*grpc.ClientConn
	rpcCfg   rpc.ClientConfig
}

// NewGRPCTransport creates a gRPC MPI transport for a communicator's peer rank table.
func NewGRPCTransport(peers map[int]string, rpcCfg rpc.ClientConfig) *GRPCTransport {
	pCopy := make(map[int]string, len(peers))
	for k, v := range peers {
		pCopy[k] = v
	}
	return &GRPCTransport{
		peers:  pCopy,
		conns:  make(map[string]*grpc.ClientConn),
		rpcCfg: rpcCfg,
	}
}

func (t *GRPCTransport) getClient(addr string) (cocokv1.WorkerServiceClient, error) {
	t.mu.RLock()
	conn, ok := t.conns[addr]
	t.mu.RUnlock()
	if ok {
		return cocokv1.NewWorkerServiceClient(conn), nil
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if conn, ok := t.conns[addr]; ok {
		return cocokv1.NewWorkerServiceClient(conn), nil
	}
	conn, err := rpc.Dial(addr, t.rpcCfg)
	if err != nil {
		return nil, err
	}
	t.conns[addr] = conn
	return cocokv1.NewWorkerServiceClient(conn), nil
}

// Send delivers an MPI envelope to the destination rank via WorkerService/MPISend.
func (t *GRPCTransport) Send(ctx context.Context, env Envelope) error {
	t.mu.RLock()
	addr, ok := t.peers[env.DstRank]
	t.mu.RUnlock()
	if !ok {
		return fmt.Errorf("mpi grpc: unknown destination rank %d", env.DstRank)
	}
	cli, err := t.getClient(addr)
	if err != nil {
		return err
	}
	sum := wire.ChecksumCRC32C(env.Payload)
	resp, err := cli.MPISend(ctx, &cocokv1.MPISendRequest{
		JobId:   env.JobID,
		Attempt: env.Attempt,
		SrcRank: int32(env.SrcRank),
		DstRank: int32(env.DstRank),
		Tag:     int32(env.Tag),
		Seq:     env.Seq,
		Payload: env.Payload,
		Crc32C:  sum,
	})
	if err != nil {
		return err
	}
	if !resp.GetDelivered() {
		return fmt.Errorf("mpi grpc: envelope to rank %d not delivered", env.DstRank)
	}
	return nil
}

// Close closes all cached peer gRPC connections.
func (t *GRPCTransport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, conn := range t.conns {
		_ = conn.Close()
	}
	t.conns = make(map[string]*grpc.ClientConn)
}
