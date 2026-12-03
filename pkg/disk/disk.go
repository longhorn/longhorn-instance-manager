package disk

import (
	"context"
	"crypto/tls"
	"fmt"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/emptypb"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/longhorn/go-lvm-helper/pkg/lvm"
	"github.com/longhorn/longhorn-spdk-engine/pkg/api"

	spdkclient "github.com/longhorn/longhorn-spdk-engine/pkg/client"
	enginerpc "github.com/longhorn/types/pkg/generated/enginerpc"
	rpc "github.com/longhorn/types/pkg/generated/imrpc"
	spdkrpc "github.com/longhorn/types/pkg/generated/spdkrpc"

	"github.com/longhorn/longhorn-instance-manager/pkg/meta"
	"github.com/longhorn/longhorn-instance-manager/pkg/types"
	"github.com/longhorn/longhorn-instance-manager/pkg/util"
)

const (
	spdkTgtReadinessProbeTimeout = 60 * time.Second
)

type DiskOps interface {
	DiskCreate(context.Context, *rpc.DiskCreateRequest) (*rpc.Disk, error)
	DiskDelete(*rpc.DiskDeleteRequest) (*emptypb.Empty, error)
	DiskGet(req *rpc.DiskGetRequest) (*rpc.Disk, error)
	DiskHealthGet(req *rpc.DiskHealthGetRequest) (*rpc.DiskHealthGetResponse, error)
	DiskReplicaInstanceList(*rpc.DiskReplicaInstanceListRequest) (*rpc.DiskReplicaInstanceListResponse, error)
	DiskReplicaInstanceDelete(*rpc.DiskReplicaInstanceDeleteRequest) (*emptypb.Empty, error)
	MetricsGet(*rpc.DiskGetRequest) (*rpc.DiskMetricsGetReply, error)
}

type FilesystemDiskOps struct{}
type BlockDiskOps struct {
	spdkClient *spdkclient.SPDKClient
}
type LVMDiskOps struct {
	disk lvm.Disk
}

type Server struct {
	rpc.UnimplementedDiskServiceServer
	sync.RWMutex

	ctx           context.Context
	HealthChecker HealthChecker

	spdkServiceAddress string
	ops                map[rpc.DiskType]DiskOps
}

func NewServer(ctx context.Context, spdkTgtEnabled bool, spdkServiceAddress string, tlsConfig *tls.Config, localDataEngineEnabled bool) (srv *Server, err error) {
	var blockDiskOps DiskOps = NoSPDKTargetBlockDiskOps{}

	if spdkTgtEnabled {
		logrus.Info("Disk Server: Creating SPDK client since SPDK is enabled")

		if !util.IsSPDKTgtReady(spdkTgtReadinessProbeTimeout) {
			return nil, fmt.Errorf("spdk_tgt is not ready in %v", spdkTgtReadinessProbeTimeout)
		}

		var spdkClient *spdkclient.SPDKClient
		if tlsConfig != nil {
			spdkClient, err = spdkclient.NewSPDKClientWithTLSConfig(spdkServiceAddress, tlsConfig)
		} else {
			spdkClient, err = spdkclient.NewSPDKClient(spdkServiceAddress)
		}
		if err != nil {
			return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create SPDK client").Error())
		}
		blockDiskOps = BlockDiskOps{
			spdkClient: spdkClient,
		}
	}

	ops := map[rpc.DiskType]DiskOps{
		rpc.DiskType_filesystem: FilesystemDiskOps{},
		rpc.DiskType_block:      blockDiskOps,
	}
	// Only the local data engine instance manager serves LVM disks, like the
	// instance server only serves local instances behind the same flag. The
	// others answer LVM disk requests as an unsupported disk type.
	if localDataEngineEnabled {
		ops[rpc.DiskType_lvm] = LVMDiskOps{disk: lvm.NewDisk()}
	}

	s := &Server{
		ctx:                ctx,
		spdkServiceAddress: spdkServiceAddress,
		HealthChecker:      &GRPCHealthChecker{},
		ops:                ops,
	}

	go s.startMonitoring()

	return s, nil
}

func (s *Server) startMonitoring() {
	<-s.ctx.Done()
	logrus.Infof("%s: stopped monitoring due to the context done", types.DiskGrpcService)
}

func (s *Server) VersionGet(ctx context.Context, req *emptypb.Empty) (*rpc.DiskVersionResponse, error) {
	v := meta.GetDiskServiceVersion()
	return &rpc.DiskVersionResponse{
		Version:   v.Version,
		GitCommit: v.GitCommit,
		BuildDate: v.BuildDate,

		InstanceManagerDiskServiceAPIVersion:    int64(v.InstanceManagerDiskServiceAPIVersion),
		InstanceManagerDiskServiceAPIMinVersion: int64(v.InstanceManagerDiskServiceAPIMinVersion),
	}, nil
}

func (s *Server) DiskCreate(ctx context.Context, req *rpc.DiskCreateRequest) (*rpc.Disk, error) {
	log := logrus.WithFields(logrus.Fields{
		"diskType":   req.DiskType,
		"diskName":   req.DiskName,
		"diskPath":   req.DiskPath,
		"blockSize":  req.BlockSize,
		"diskDriver": req.DiskDriver,
	})

	log.Info("Disk Server: Creating disk")

	if req.DiskName == "" || req.DiskPath == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "disk name and disk path are required")
	}

	ops, ok := s.ops[req.DiskType]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
	}
	return ops.DiskCreate(ctx, req)
}

func (ops FilesystemDiskOps) DiskCreate(ctx context.Context, req *rpc.DiskCreateRequest) (*rpc.Disk, error) {
	return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
}

func (ops BlockDiskOps) DiskCreate(ctx context.Context, req *rpc.DiskCreateRequest) (*rpc.Disk, error) {
	ret, err := ops.spdkClient.DiskCreate(req.DiskName, req.DiskUuid, req.DiskPath, req.DiskDriver, req.BlockSize)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	return spdkDiskToDisk(ret), nil
}

func (ops LVMDiskOps) DiskCreate(_ context.Context, req *rpc.DiskCreateRequest) (*rpc.Disk, error) {
	return ops.disk.Create(req)
}

func (s *Server) DiskDelete(ctx context.Context, req *rpc.DiskDeleteRequest) (*emptypb.Empty, error) {
	log := logrus.WithFields(logrus.Fields{
		"diskType":   req.DiskType,
		"diskName":   req.DiskName,
		"diskUUID":   req.DiskUuid,
		"diskPath":   req.DiskPath,
		"diskDriver": req.DiskDriver,
	})

	log.Info("Disk Server: Deleting disk")

	if req.DiskName == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "disk name is required")
	}

	ops, ok := s.ops[req.DiskType]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
	}
	return ops.DiskDelete(req)
}

func (ops FilesystemDiskOps) DiskDelete(req *rpc.DiskDeleteRequest) (*emptypb.Empty, error) {
	return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
}

func (ops BlockDiskOps) DiskDelete(req *rpc.DiskDeleteRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, ops.spdkClient.DiskDelete(req.DiskName, req.DiskUuid, req.DiskPath, req.DiskDriver)
}

func (ops LVMDiskOps) DiskDelete(req *rpc.DiskDeleteRequest) (*emptypb.Empty, error) {
	return ops.disk.Delete(req)
}

func (s *Server) DiskGet(ctx context.Context, req *rpc.DiskGetRequest) (*rpc.Disk, error) {
	log := logrus.WithFields(logrus.Fields{
		"diskType": req.DiskType,
		"diskName": req.DiskName,
		"diskPath": req.DiskPath,
	})

	log.Trace("Disk Server: Getting disk info")

	if req.DiskName == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "disk name is required")
	}

	ops, ok := s.ops[req.DiskType]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
	}
	return ops.DiskGet(req)
}

func (ops FilesystemDiskOps) DiskGet(req *rpc.DiskGetRequest) (*rpc.Disk, error) {
	return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
}

func (ops BlockDiskOps) DiskGet(req *rpc.DiskGetRequest) (*rpc.Disk, error) {
	ret, err := ops.spdkClient.DiskGet(req.DiskName, req.DiskPath, req.DiskDriver)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	return spdkDiskToDisk(ret), nil
}

func (ops LVMDiskOps) DiskGet(req *rpc.DiskGetRequest) (*rpc.Disk, error) {
	return ops.disk.Get(req)
}

func (s *Server) DiskHealthGet(ctx context.Context, req *rpc.DiskHealthGetRequest) (*rpc.DiskHealthGetResponse, error) {
	if req.DiskName == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "disk name is required")
	}

	ops, ok := s.ops[req.DiskType]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
	}
	return ops.DiskHealthGet(req)
}

func (op FilesystemDiskOps) DiskHealthGet(req *rpc.DiskHealthGetRequest) (*rpc.DiskHealthGetResponse, error) {
	return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
}

func (op BlockDiskOps) DiskHealthGet(req *rpc.DiskHealthGetRequest) (*rpc.DiskHealthGetResponse, error) {
	health, err := op.spdkClient.DiskHealthGet(req.DiskName, req.DiskPath, req.DiskDriver)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}

	return &rpc.DiskHealthGetResponse{
		ModelNumber:                             health.ModelNumber,
		SerialNumber:                            health.SerialNumber,
		FirmwareRevision:                        health.FirmwareRevision,
		Traddr:                                  health.Traddr,
		CriticalWarning:                         health.CriticalWarning,
		TemperatureCelsius:                      health.TemperatureCelsius,
		AvailableSparePercentage:                health.AvailableSparePercentage,
		AvailableSpareThresholdPercentage:       health.AvailableSpareThresholdPercentage,
		PercentageUsed:                          health.PercentageUsed,
		DataUnitsRead:                           health.DataUnitsRead,
		DataUnitsWritten:                        health.DataUnitsWritten,
		HostReadCommands:                        health.HostReadCommands,
		HostWriteCommands:                       health.HostWriteCommands,
		ControllerBusyTime:                      health.ControllerBusyTime,
		PowerCycles:                             health.PowerCycles,
		PowerOnHours:                            health.PowerOnHours,
		UnsafeShutdowns:                         health.UnsafeShutdowns,
		MediaErrors:                             health.MediaErrors,
		NumErrLogEntries:                        health.NumErrLogEntries,
		WarningTemperatureTimeMinutes:           health.WarningTemperatureTimeMinutes,
		CriticalCompositeTemperatureTimeMinutes: health.CriticalCompositeTemperatureTimeMinutes,
	}, nil
}

func (ops LVMDiskOps) DiskHealthGet(req *rpc.DiskHealthGetRequest) (*rpc.DiskHealthGetResponse, error) {
	return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
}

func (s *Server) DiskReplicaInstanceList(ctx context.Context, req *rpc.DiskReplicaInstanceListRequest) (*rpc.DiskReplicaInstanceListResponse, error) {
	log := logrus.WithFields(logrus.Fields{
		"diskType": req.DiskType,
		"diskName": req.DiskName,
	})

	log.Trace("Disk Server: Listing disk replica instances")

	if req.DiskName == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "disk name is required")
	}

	ops, ok := s.ops[req.DiskType]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
	}
	return ops.DiskReplicaInstanceList(req)
}

func (ops FilesystemDiskOps) DiskReplicaInstanceList(req *rpc.DiskReplicaInstanceListRequest) (*rpc.DiskReplicaInstanceListResponse, error) {
	return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
}

func (ops BlockDiskOps) DiskReplicaInstanceList(req *rpc.DiskReplicaInstanceListRequest) (*rpc.DiskReplicaInstanceListResponse, error) {
	if req.DiskUuid == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "disk UUID is required")
	}
	replicas, err := ops.spdkClient.ReplicaList()
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	instances := map[string]*rpc.ReplicaInstance{}
	for name, replica := range replicas {
		// Skip replicas on other disks. A block disk's UUID is its lvstore UUID.
		if replica.LvsUUID != req.DiskUuid {
			continue
		}
		instances[name] = replicaToReplicaInstance(replica)
	}
	return &rpc.DiskReplicaInstanceListResponse{
		ReplicaInstances: instances,
	}, nil
}

func (ops LVMDiskOps) DiskReplicaInstanceList(_ *rpc.DiskReplicaInstanceListRequest) (*rpc.DiskReplicaInstanceListResponse, error) {
	// TODO: List replica LVs in this disk's VG for local orphan detection.
	return &rpc.DiskReplicaInstanceListResponse{
		ReplicaInstances: map[string]*rpc.ReplicaInstance{},
	}, nil
}

func (s *Server) DiskReplicaInstanceDelete(ctx context.Context, req *rpc.DiskReplicaInstanceDeleteRequest) (*emptypb.Empty, error) {
	log := logrus.WithFields(logrus.Fields{
		"diskType":            req.DiskType,
		"diskName":            req.DiskName,
		"diskUUID":            req.DiskUuid,
		"replciaInstanceName": req.ReplciaInstanceName,
	})

	log.Info("Disk Server: Deleting disk replica instance")

	if req.DiskName == "" || req.DiskUuid == "" || req.ReplciaInstanceName == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "disk name, disk UUID and replica instance name are required")
	}

	ops, ok := s.ops[req.DiskType]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
	}
	return ops.DiskReplicaInstanceDelete(req)
}

func (ops FilesystemDiskOps) DiskReplicaInstanceDelete(req *rpc.DiskReplicaInstanceDeleteRequest) (*emptypb.Empty, error) {
	return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
}

func (ops BlockDiskOps) DiskReplicaInstanceDelete(req *rpc.DiskReplicaInstanceDeleteRequest) (*emptypb.Empty, error) {
	replica, err := ops.spdkClient.ReplicaGet(req.ReplciaInstanceName)
	if err != nil && grpcstatus.Code(err) != grpccodes.NotFound {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if err != nil || replica == nil {
		// SPDK has no replica with this name, so there is nothing to delete.
		logrus.Warnf("Disk Server: Skipped the delete of replica instance %v on disk %v with UUID %v: the replica is not found",
			req.ReplciaInstanceName, req.DiskName, req.DiskUuid)
		return &emptypb.Empty{}, nil
	}
	// SPDK deletes a replica by name, whichever lvstore holds it. Refuse the
	// delete when the replica is not on the requested disk.
	if replica.LvsUUID != req.DiskUuid {
		err = grpcstatus.Errorf(grpccodes.NotFound, "cannot find replica instance %v on disk %v with UUID %v: it is on lvstore %v with UUID %v",
			req.ReplciaInstanceName, req.DiskName, req.DiskUuid, replica.LvsName, replica.LvsUUID)
		logrus.WithError(err).Warn("Disk Server: Skipped the delete of the replica instance on another lvstore")
		return nil, err
	}

	err = ops.spdkClient.ReplicaDelete(req.ReplciaInstanceName, true)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	return &emptypb.Empty{}, nil
}

func (ops LVMDiskOps) DiskReplicaInstanceDelete(req *rpc.DiskReplicaInstanceDeleteRequest) (*emptypb.Empty, error) {
	// TODO: Remove a confirmed orphan replica LV after validating its VG UUID.
	return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
}

func (s *Server) MetricsGet(ctx context.Context, req *rpc.DiskGetRequest) (*rpc.DiskMetricsGetReply, error) {
	log := logrus.WithFields(logrus.Fields{
		"diskType": req.DiskType,
		"diskName": req.DiskName,
		"diskPath": req.DiskPath,
	})

	log.Trace("Disk Server: Getting disk metrics")

	if req.DiskName == "" {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "disk name is required")
	}

	ops, ok := s.ops[req.DiskType]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
	}
	return ops.MetricsGet(req)
}

func (ops FilesystemDiskOps) MetricsGet(req *rpc.DiskGetRequest) (*rpc.DiskMetricsGetReply, error) {
	return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported disk type %v", req.DiskType)
}

func (ops BlockDiskOps) MetricsGet(req *rpc.DiskGetRequest) (*rpc.DiskMetricsGetReply, error) {
	metrics, err := ops.spdkClient.MetricsGet(req.DiskName)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}

	// Convert SPDK metrics to ptypes.Metrics format
	return &rpc.DiskMetricsGetReply{
		Metrics: &enginerpc.Metrics{
			ReadThroughput:  metrics.ReadThroughput,
			WriteThroughput: metrics.WriteThroughput,
			ReadLatency:     metrics.ReadLatency,
			WriteLatency:    metrics.WriteLatency,
			ReadIOPS:        metrics.ReadIOPS,
			WriteIOPS:       metrics.WriteIOPS,
		},
	}, nil
}

func (ops LVMDiskOps) MetricsGet(req *rpc.DiskGetRequest) (*rpc.DiskMetricsGetReply, error) {
	return ops.disk.Metrics(req)
}

func spdkDiskToDisk(disk *spdkrpc.Disk) *rpc.Disk {
	return &rpc.Disk{
		Id:          disk.Id,
		Name:        disk.Name,
		Uuid:        disk.Uuid,
		Path:        disk.Path,
		Type:        disk.Type,
		Driver:      disk.Driver,
		TotalSize:   disk.TotalSize,
		FreeSize:    disk.FreeSize,
		TotalBlocks: disk.TotalBlocks,
		FreeBlocks:  disk.FreeBlocks,
		BlockSize:   disk.BlockSize,
		ClusterSize: disk.ClusterSize,
		State:       disk.State,
		Message:     disk.Message,
	}
}

func replicaToReplicaInstance(r *api.Replica) *rpc.ReplicaInstance {
	return &rpc.ReplicaInstance{
		Name:       r.Name,
		DiskName:   r.LvsName,
		DiskUuid:   r.LvsUUID,
		SpecSize:   r.SpecSize,
		ActualSize: r.ActualSize,
	}
}
