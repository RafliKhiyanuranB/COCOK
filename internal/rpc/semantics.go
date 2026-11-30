// Package rpc implements COCOK's internal gRPC communication layer:
//   - Invocation semantics table (AtLeastOnce vs AtMostOnce)
//   - Chain-of-Responsibility client & server unary interceptors
//   - Lamport & Vector clock propagation, sequence numbers, duplicate filtering
//   - End-to-end CRC32C payload integrity, deadlines, retries with backoff
//   - Optional shared token authentication and fault injection for demos/tests
package rpc

import (
	"fmt"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"google.golang.org/grpc"
)

// Semantics classifies the RPC invocation guarantee for a method (PRD 5.4).
type Semantics int

const (
	// AtLeastOnce allows retransmission without duplicate filtering (idempotent methods).
	AtLeastOnce Semantics = iota
	// AtMostOnce uses retransmission plus server-side duplicate filtering and reply replay.
	AtMostOnce
)

func (s Semantics) String() string {
	switch s {
	case AtLeastOnce:
		return "at-least-once"
	case AtMostOnce:
		return "at-most-once"
	default:
		return fmt.Sprintf("unknown(%d)", s)
	}
}

// MethodSemantics maps every full gRPC method name to its invocation semantics.
// PRD 5.4: table of method classifications resides in one place and is tested for completeness.
var MethodSemantics = map[string]Semantics{
	// MasterService
	cocokv1.MasterService_RegisterWorker_FullMethodName:   AtLeastOnce,
	cocokv1.MasterService_Heartbeat_FullMethodName:        AtLeastOnce,
	cocokv1.MasterService_SubmitJob_FullMethodName:        AtMostOnce,
	cocokv1.MasterService_GetJob_FullMethodName:           AtLeastOnce,
	cocokv1.MasterService_DeleteJob_FullMethodName:        AtMostOnce,
	cocokv1.MasterService_GetCluster_FullMethodName:       AtLeastOnce,
	cocokv1.MasterService_ReportTaskResult_FullMethodName: AtMostOnce,

	// WorkerService
	cocokv1.WorkerService_StartTask_FullMethodName:        AtMostOnce,
	cocokv1.WorkerService_CancelTask_FullMethodName:       AtLeastOnce,
	cocokv1.WorkerService_MPISend_FullMethodName:          AtMostOnce,
	cocokv1.WorkerService_BullyElection_FullMethodName:    AtLeastOnce,
	cocokv1.WorkerService_BullyCoordinator_FullMethodName: AtLeastOnce,
	cocokv1.WorkerService_Ping_FullMethodName:             AtLeastOnce,

	// ChordService
	cocokv1.ChordService_FindSuccessor_FullMethodName:    AtLeastOnce,
	cocokv1.ChordService_GetPredecessor_FullMethodName:   AtLeastOnce,
	cocokv1.ChordService_GetSuccessorList_FullMethodName: AtLeastOnce,
	cocokv1.ChordService_Notify_FullMethodName:           AtLeastOnce,
	cocokv1.ChordService_GetKey_FullMethodName:           AtLeastOnce,
	cocokv1.ChordService_GetBlocks_FullMethodName:        AtLeastOnce,
	cocokv1.ChordService_PutKey_FullMethodName:           AtLeastOnce, // versioned/idempotent overwrites
	cocokv1.ChordService_ReplicateKey_FullMethodName:     AtLeastOnce,
	cocokv1.ChordService_DeleteKey_FullMethodName:        AtLeastOnce,
	cocokv1.ChordService_CheckVersion_FullMethodName:     AtLeastOnce,
	cocokv1.ChordService_TransferKeys_FullMethodName:     AtLeastOnce,
	cocokv1.ChordService_InvalidateLease_FullMethodName:  AtLeastOnce,
}

// AllServiceDescriptors returns all gRPC service descriptors used to validate MethodSemantics.
func AllServiceDescriptors() []grpc.ServiceDesc {
	return []grpc.ServiceDesc{
		cocokv1.MasterService_ServiceDesc,
		cocokv1.WorkerService_ServiceDesc,
		cocokv1.ChordService_ServiceDesc,
	}
}

// LookupSemantics returns the semantics for a full method name (defaults to AtLeastOnce if unknown).
func LookupSemantics(fullMethod string) (Semantics, bool) {
	sem, ok := MethodSemantics[fullMethod]
	return sem, ok
}
