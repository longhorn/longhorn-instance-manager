package disk

import (
	"context"

	"google.golang.org/protobuf/types/known/emptypb"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	rpc "github.com/longhorn/types/pkg/generated/imrpc"
)

// NoSPDKTargetBlockDiskOps serves block disk requests in an instance manager without spdk_tgt: a v1
// one, or an initiator-only v2 one.
type NoSPDKTargetBlockDiskOps struct{}

func errNoSPDKTarget(diskName string) error {
	return grpcstatus.Errorf(grpccodes.FailedPrecondition,
		"block disk %v needs spdk_tgt, which this instance manager does not run", diskName)
}

func (ops NoSPDKTargetBlockDiskOps) DiskCreate(ctx context.Context, req *rpc.DiskCreateRequest) (*rpc.Disk, error) {
	return nil, errNoSPDKTarget(req.DiskName)
}

func (ops NoSPDKTargetBlockDiskOps) DiskDelete(req *rpc.DiskDeleteRequest) (*emptypb.Empty, error) {
	return nil, errNoSPDKTarget(req.DiskName)
}

func (ops NoSPDKTargetBlockDiskOps) DiskGet(req *rpc.DiskGetRequest) (*rpc.Disk, error) {
	return nil, errNoSPDKTarget(req.DiskName)
}

func (ops NoSPDKTargetBlockDiskOps) DiskHealthGet(req *rpc.DiskHealthGetRequest) (*rpc.DiskHealthGetResponse, error) {
	return nil, errNoSPDKTarget(req.DiskName)
}

func (ops NoSPDKTargetBlockDiskOps) DiskReplicaInstanceList(req *rpc.DiskReplicaInstanceListRequest) (*rpc.DiskReplicaInstanceListResponse, error) {
	return nil, errNoSPDKTarget(req.DiskName)
}

func (ops NoSPDKTargetBlockDiskOps) DiskReplicaInstanceDelete(req *rpc.DiskReplicaInstanceDeleteRequest) (*emptypb.Empty, error) {
	return nil, errNoSPDKTarget(req.DiskName)
}

func (ops NoSPDKTargetBlockDiskOps) MetricsGet(req *rpc.DiskGetRequest) (*rpc.DiskMetricsGetReply, error) {
	return nil, errNoSPDKTarget(req.DiskName)
}
