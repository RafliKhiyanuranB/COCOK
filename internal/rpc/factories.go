package rpc

import (
	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
	"google.golang.org/protobuf/proto"
)

func init() {
	RegisterResponseFactory(cocokv1.MasterService_RegisterWorker_FullMethodName, func() proto.Message { return &cocokv1.RegisterWorkerResponse{} })
	RegisterResponseFactory(cocokv1.MasterService_Heartbeat_FullMethodName, func() proto.Message { return &cocokv1.HeartbeatResponse{} })
	RegisterResponseFactory(cocokv1.MasterService_SubmitJob_FullMethodName, func() proto.Message { return &cocokv1.SubmitJobResponse{} })
	RegisterResponseFactory(cocokv1.MasterService_GetJob_FullMethodName, func() proto.Message { return &cocokv1.GetJobResponse{} })
	RegisterResponseFactory(cocokv1.MasterService_DeleteJob_FullMethodName, func() proto.Message { return &cocokv1.DeleteJobResponse{} })
	RegisterResponseFactory(cocokv1.MasterService_GetCluster_FullMethodName, func() proto.Message { return &cocokv1.GetClusterResponse{} })
	RegisterResponseFactory(cocokv1.MasterService_ReportTaskResult_FullMethodName, func() proto.Message { return &cocokv1.ReportTaskResultResponse{} })

	RegisterResponseFactory(cocokv1.WorkerService_StartTask_FullMethodName, func() proto.Message { return &cocokv1.StartTaskResponse{} })
	RegisterResponseFactory(cocokv1.WorkerService_CancelTask_FullMethodName, func() proto.Message { return &cocokv1.CancelTaskResponse{} })
	RegisterResponseFactory(cocokv1.WorkerService_MPISend_FullMethodName, func() proto.Message { return &cocokv1.MPISendResponse{} })
	RegisterResponseFactory(cocokv1.WorkerService_BullyElection_FullMethodName, func() proto.Message { return &cocokv1.BullyElectionResponse{} })
	RegisterResponseFactory(cocokv1.WorkerService_BullyCoordinator_FullMethodName, func() proto.Message { return &cocokv1.BullyCoordinatorResponse{} })
	RegisterResponseFactory(cocokv1.WorkerService_Ping_FullMethodName, func() proto.Message { return &cocokv1.PingResponse{} })

	RegisterResponseFactory(cocokv1.ChordService_FindSuccessor_FullMethodName, func() proto.Message { return &cocokv1.FindSuccessorResponse{} })
	RegisterResponseFactory(cocokv1.ChordService_GetPredecessor_FullMethodName, func() proto.Message { return &cocokv1.GetPredecessorResponse{} })
	RegisterResponseFactory(cocokv1.ChordService_GetSuccessorList_FullMethodName, func() proto.Message { return &cocokv1.GetSuccessorListResponse{} })
	RegisterResponseFactory(cocokv1.ChordService_Notify_FullMethodName, func() proto.Message { return &cocokv1.NotifyResponse{} })
	RegisterResponseFactory(cocokv1.ChordService_GetKey_FullMethodName, func() proto.Message { return &cocokv1.GetKeyResponse{} })
	RegisterResponseFactory(cocokv1.ChordService_GetBlocks_FullMethodName, func() proto.Message { return &cocokv1.GetBlocksResponse{} })
	RegisterResponseFactory(cocokv1.ChordService_PutKey_FullMethodName, func() proto.Message { return &cocokv1.PutKeyResponse{} })
	RegisterResponseFactory(cocokv1.ChordService_ReplicateKey_FullMethodName, func() proto.Message { return &cocokv1.ReplicateKeyResponse{} })
	RegisterResponseFactory(cocokv1.ChordService_DeleteKey_FullMethodName, func() proto.Message { return &cocokv1.DeleteKeyResponse{} })
	RegisterResponseFactory(cocokv1.ChordService_CheckVersion_FullMethodName, func() proto.Message { return &cocokv1.CheckVersionResponse{} })
	RegisterResponseFactory(cocokv1.ChordService_TransferKeys_FullMethodName, func() proto.Message { return &cocokv1.TransferKeysResponse{} })
	RegisterResponseFactory(cocokv1.ChordService_InvalidateLease_FullMethodName, func() proto.Message { return &cocokv1.InvalidateLeaseResponse{} })
}
