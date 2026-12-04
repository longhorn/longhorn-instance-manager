package instance

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/emptypb"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	lhLonghorn "github.com/longhorn/go-common-libs/longhorn"
	"github.com/longhorn/go-lvm-helper/pkg/lvm"
	spdkapi "github.com/longhorn/longhorn-spdk-engine/pkg/api"
	spdkclient "github.com/longhorn/longhorn-spdk-engine/pkg/client"
	rpc "github.com/longhorn/types/pkg/generated/imrpc"
	spdkrpc "github.com/longhorn/types/pkg/generated/spdkrpc"

	"github.com/longhorn/longhorn-instance-manager/pkg/client"
	"github.com/longhorn/longhorn-instance-manager/pkg/meta"
	"github.com/longhorn/longhorn-instance-manager/pkg/types"
	"github.com/longhorn/longhorn-instance-manager/pkg/util/broadcaster"
)

const (
	maxMonitorRetryCount     = 10
	monitorRetryPollInterval = 1 * time.Second
)

type InstanceOps interface {
	InstanceCreate(*rpc.InstanceCreateRequest) (*rpc.InstanceResponse, error)
	InstanceDelete(*rpc.InstanceDeleteRequest) (*rpc.InstanceResponse, error)
	InstanceGet(*rpc.InstanceGetRequest) (*rpc.InstanceResponse, error)
	InstanceList(map[string]*rpc.InstanceResponse) error
	InstanceReplace(*rpc.InstanceReplaceRequest) (*rpc.InstanceResponse, error)
	InstanceLog(*rpc.InstanceLogRequest, rpc.InstanceService_InstanceLogServer) error
	InstanceSuspend(*rpc.InstanceSuspendRequest) (*emptypb.Empty, error)
	InstanceResume(*rpc.InstanceResumeRequest) (*emptypb.Empty, error)
	InstanceSwitchOverTarget(*rpc.InstanceSwitchOverTargetRequest) (*emptypb.Empty, error)
	InstanceDeleteTarget(*rpc.InstanceDeleteTargetRequest) (*emptypb.Empty, error)

	LogSetLevel(context.Context, *rpc.LogSetLevelRequest) (*emptypb.Empty, error)
	LogSetFlags(context.Context, *rpc.LogSetFlagsRequest) (*emptypb.Empty, error)
	LogGetLevel(context.Context, *rpc.LogGetLevelRequest) (*rpc.LogGetLevelResponse, error)
	LogGetFlags(context.Context, *rpc.LogGetFlagsRequest) (*rpc.LogGetFlagsResponse, error)
}

// Context-aware creation is optional to preserve the exported InstanceOps API.
type contextualInstanceCreator interface {
	instanceCreate(context.Context, *rpc.InstanceCreateRequest) (*rpc.InstanceResponse, error)
}

type V1DataEngineInstanceOps struct {
	processManagerServiceAddress string
	clientTLSConfig              *tls.Config
}
type V2DataEngineInstanceOps struct {
	spdkServiceAddress string
	spdkTLSConfig      *tls.Config
}
type LocalDataEngineInstanceOps struct {
	instance lvm.Instance
}

type Server struct {
	rpc.UnimplementedInstanceServiceServer
	ctx           context.Context
	logsDir       string
	HealthChecker HealthChecker

	v2DataEngineEnabled    bool
	localDataEngineEnabled bool
	ops                    map[rpc.DataEngine]InstanceOps

	// localUpdateCh/localBroadcaster relay local data engine state changes to
	// the instance watch streams: unlike v1/v2 there is no external service to
	// watch, so the local ops report their own changes in-process.
	localUpdateCh    chan interface{}
	localBroadcaster *broadcaster.Broadcaster
}

func NewServer(ctx context.Context, logsDir, processManagerServiceAddress, spdkServiceAddress string, clientTLSConfig *tls.Config, v2DataEngineEnabled, localDataEngineEnabled bool) (*Server, error) {
	ops := map[rpc.DataEngine]InstanceOps{
		rpc.DataEngine_DATA_ENGINE_V1: V1DataEngineInstanceOps{
			processManagerServiceAddress: processManagerServiceAddress,
			clientTLSConfig:              clientTLSConfig,
		},
		rpc.DataEngine_DATA_ENGINE_V2: V2DataEngineInstanceOps{
			spdkServiceAddress: spdkServiceAddress,
			spdkTLSConfig:      clientTLSConfig,
		},
	}
	s := &Server{
		ctx:                    ctx,
		logsDir:                logsDir,
		v2DataEngineEnabled:    v2DataEngineEnabled,
		localDataEngineEnabled: localDataEngineEnabled,
		HealthChecker:          &GRPCHealthChecker{},
		ops:                    ops,
	}

	// Register the local ops only in the local data engine instance manager so
	// v1/v2 instance managers on the same node neither claim the local LVs nor
	// depend on the lvm2 tools.
	if localDataEngineEnabled {
		s.localUpdateCh = make(chan interface{}, 100)
		s.localBroadcaster = &broadcaster.Broadcaster{}
		// Kickstart the broadcaster so it drains localUpdateCh even before the
		// first watcher connects.
		if _, err := s.localBroadcaster.Subscribe(ctx, s.localBroadcastConnector); err != nil {
			return nil, err
		}
		ops[rpc.DataEngine_DATA_ENGINE_LOCAL] = LocalDataEngineInstanceOps{
			instance: lvm.NewInstance(s.notifyLocalChange),
		}
	}

	go s.startMonitoring()

	return s, nil
}

func (s *Server) localBroadcastConnector() (chan interface{}, error) {
	return s.localUpdateCh, nil
}

// notifyLocalChange rings the instance watch doorbell after a local instance
// state change. Non-blocking: a dropped signal only delays the manager until
// its fallback poll.
func (s *Server) notifyLocalChange() {
	select {
	case s.localUpdateCh <- nil:
	default:
	}
}

func (s *Server) startMonitoring() {
	<-s.ctx.Done()
	logrus.Infof("%s: stopped monitoring due to the context done", types.InstanceGrpcService)
}

func (ops V1DataEngineInstanceOps) newProcessManagerClient(ctx context.Context, cancel context.CancelFunc) (*client.ProcessManagerClient, error) {
	return client.NewProcessManagerClient(ctx, cancel, "tcp://"+ops.processManagerServiceAddress, ops.clientTLSConfig)
}

func (ops V2DataEngineInstanceOps) newSPDKClient() (*spdkclient.SPDKClient, error) {
	if ops.spdkTLSConfig != nil {
		return spdkclient.NewSPDKClientWithTLSConfig(ops.spdkServiceAddress, ops.spdkTLSConfig)
	}
	return spdkclient.NewSPDKClient(ops.spdkServiceAddress)
}

func (s *Server) VersionGet(ctx context.Context, req *emptypb.Empty) (*rpc.VersionResponse, error) {
	v := meta.GetVersion()
	return &rpc.VersionResponse{
		Version:   v.Version,
		GitCommit: v.GitCommit,
		BuildDate: v.BuildDate,

		InstanceManagerAPIVersion:    int64(v.InstanceManagerAPIVersion),
		InstanceManagerAPIMinVersion: int64(v.InstanceManagerAPIMinVersion),

		InstanceManagerProxyAPIVersion:    int64(v.InstanceManagerProxyAPIVersion),
		InstanceManagerProxyAPIMinVersion: int64(v.InstanceManagerProxyAPIMinVersion),
	}, nil
}

func (s *Server) InstanceCreate(ctx context.Context, req *rpc.InstanceCreateRequest) (*rpc.InstanceResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, grpcstatus.FromContextError(err).Err()
	}
	logrus.WithFields(logrus.Fields{
		"name":            req.Spec.Name,
		"type":            req.Spec.Type,
		"dataEngine":      req.Spec.DataEngine,
		"upgradeRequired": req.Spec.UpgradeRequired,
	}).Info("Creating instance")

	ops, ok := s.ops[req.Spec.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.Spec.DataEngine)
	}
	if creator, ok := ops.(contextualInstanceCreator); ok {
		return creator.instanceCreate(ctx, req)
	}
	return ops.InstanceCreate(req)
}

func (ops V1DataEngineInstanceOps) InstanceCreate(req *rpc.InstanceCreateRequest) (*rpc.InstanceResponse, error) {
	return ops.instanceCreate(context.Background(), req)
}

func (ops V1DataEngineInstanceOps) instanceCreate(ctx context.Context, req *rpc.InstanceCreateRequest) (*rpc.InstanceResponse, error) {
	if req.DataLayoutType == rpc.DataLayoutType_DATA_LAYOUT_TYPE_SHARDED {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "data_layout_type SHARDED is not supported on the V1 data engine")
	}
	if req.Spec.ProcessInstanceSpec == nil {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "ProcessInstanceSpec is required for longhorn data engine")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	pmClient, err := ops.newProcessManagerClient(ctx, cancel)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create ProcessManagerClient").Error())
	}

	defer func() {
		if closeErr := pmClient.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":            req.Spec.Name,
				"type":            req.Spec.Type,
				"dataEngine":      req.Spec.DataEngine,
				"upgradeRequired": req.Spec.UpgradeRequired,
			}).WithError(closeErr).Warn("Failed to close ProcessManager client")
		}
	}()

	process, err := pmClient.ProcessCreate(req.Spec.Name, req.Spec.ProcessInstanceSpec.Binary, int(req.Spec.PortCount), req.Spec.ProcessInstanceSpec.Args, req.Spec.PortArgs)
	if err != nil {
		return nil, err
	}
	return processResponseToInstanceResponse(process, req.Spec.Type), nil
}

func (ops V2DataEngineInstanceOps) InstanceCreate(req *rpc.InstanceCreateRequest) (*rpc.InstanceResponse, error) {
	c, err := ops.newSPDKClient()
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create SPDK client").Error())
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":            req.Spec.Name,
				"type":            req.Spec.Type,
				"dataEngine":      req.Spec.DataEngine,
				"upgradeRequired": req.Spec.UpgradeRequired,
			}).WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	switch req.Spec.Type {
	case types.InstanceTypeEngine:
		// Engine creation is topology-agnostic. For RAID1 volumes the
		// replica_address_map carries N replica endpoints; for EC volumes it
		// carries a single ShardGroup endpoint. The engine itself owns no
		// EC-specific state.
		engine, err := c.EngineCreate(req.Spec.Name, req.Spec.VolumeName, req.Spec.SpdkInstanceSpec.Frontend, req.Spec.SpdkInstanceSpec.Size,
			req.Spec.SpdkInstanceSpec.ReplicaAddressMap, req.Spec.PortCount, req.Spec.SpdkInstanceSpec.SalvageRequested,
			req.Spec.SpdkInstanceSpec.SnapshotMaxCount,
			convertIMDataLayoutTypeToSPDKDataLayoutType(req.DataLayoutType))
		if err != nil {
			return nil, err
		}
		return engineResponseToInstanceResponse(engine), nil
	case types.InstanceTypeEngineFrontend:
		engineFrontend, err := c.EngineFrontendCreate(req.Spec.Name, req.Spec.VolumeName, req.Spec.EngineName, req.Spec.SpdkInstanceSpec.Frontend, req.Spec.SpdkInstanceSpec.Size,
			req.Spec.TargetAddress, int32(req.Spec.SpdkInstanceSpec.UblkQueueDepth), int32(req.Spec.SpdkInstanceSpec.UblkNumberOfQueue), int32(req.Spec.SpdkInstanceSpec.NvmeTcpNrIoQueues))
		if err != nil {
			return nil, err
		}
		return engineFrontendResponseToInstanceResponse(engineFrontend), nil
	case types.InstanceTypeReplica:
		replica, err := c.ReplicaCreate(req.Spec.Name, req.Spec.SpdkInstanceSpec.DiskName, req.Spec.SpdkInstanceSpec.DiskUuid, req.Spec.SpdkInstanceSpec.Size, req.Spec.PortCount, req.Spec.SpdkInstanceSpec.BackingImageName)
		if err != nil {
			return nil, err
		}
		return replicaResponseToInstanceResponse(replica), nil
	case types.InstanceTypeShard:
		derivedName := fmt.Sprintf("%s-%d", req.Spec.VolumeName, req.Spec.SpdkInstanceSpec.SlotIndex)
		if req.Spec.Name != "" && req.Spec.Name != derivedName {
			return nil, grpcstatus.Errorf(grpccodes.InvalidArgument,
				"shard instance name %q does not match derived form %q", req.Spec.Name, derivedName)
		}
		shard, err := c.ShardCreate(req.Spec.VolumeName, req.Spec.SpdkInstanceSpec.SlotIndex, req.Spec.SpdkInstanceSpec.Size, req.Spec.SpdkInstanceSpec.LvsName, req.Spec.SpdkInstanceSpec.LvsUuid, req.Spec.PortCount)
		if err != nil {
			return nil, err
		}
		logrus.WithFields(logrus.Fields{
			"name":    req.Spec.Name,
			"shardID": shard.ShardID,
			"state":   shard.State,
			"ip":      shard.IP,
			"port":    shard.Port,
		}).Info("Created shard instance")
		return shardResponseToInstanceResponse(shard), nil
	case types.InstanceTypeShardGroup:
		spec := req.Spec.SpdkInstanceSpec.ShardGroupSpec
		if spec == nil {
			return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "shard_group_spec is required for shardgroup instance %v", req.Spec.Name)
		}
		if len(spec.Shards) == 0 {
			return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "shard_group_spec.shards is empty for shardgroup instance %v", req.Spec.Name)
		}
		shards := make(map[string]*spdkrpc.ShardEndpoint, len(spec.Shards))
		for k, v := range spec.Shards {
			shards[k] = &spdkrpc.ShardEndpoint{
				Address:   v.Address,
				SlotIndex: v.SlotIndex,
			}
		}
		shardGroup, err := c.ShardGroupCreate(req.Spec.Name, req.Spec.VolumeName, req.Spec.SpdkInstanceSpec.Size,
			spec.DataChunks, spec.ParityChunks, spec.StripSizeKb, shards, req.Spec.PortCount, spec.SalvageRequested)
		if err != nil {
			return nil, err
		}
		logrus.WithFields(logrus.Fields{
			"name":             req.Spec.Name,
			"dataChunks":       spec.DataChunks,
			"parityChunks":     spec.ParityChunks,
			"stripSizeKb":      spec.StripSizeKb,
			"shardCount":       len(shards),
			"salvageRequested": spec.SalvageRequested,
			"processState":     shardGroup.ProcessState,
			"ip":               shardGroup.Ip,
			"port":             shardGroup.Port,
		}).Info("Created shardgroup instance")
		return shardGroupResponseToInstanceResponse(shardGroup), nil
	default:
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "unknown instance type %v", req.Spec.Type)
	}
}

func (ops LocalDataEngineInstanceOps) InstanceCreate(req *rpc.InstanceCreateRequest) (*rpc.InstanceResponse, error) {
	return ops.instance.Create(req)
}

func (s *Server) InstanceDelete(ctx context.Context, req *rpc.InstanceDeleteRequest) (*rpc.InstanceResponse, error) {
	logrus.WithFields(logrus.Fields{
		"name":            req.Name,
		"uuid":            req.Uuid,
		"type":            req.Type,
		"dataEngine":      req.DataEngine,
		"diskUuid":        req.DiskUuid,
		"cleanupRequired": req.CleanupRequired,
	}).Info("Deleting instance")

	ops, ok := s.ops[req.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.DataEngine)
	}
	return ops.InstanceDelete(req)
}

func (ops V1DataEngineInstanceOps) InstanceDelete(req *rpc.InstanceDeleteRequest) (*rpc.InstanceResponse, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pmClient, err := ops.newProcessManagerClient(ctx, cancel)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create ProcessManagerClient").Error())
	}
	defer func() {
		if closeErr := pmClient.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":            req.Name,
				"uuid":            req.Uuid,
				"type":            req.Type,
				"dataEngine":      req.DataEngine,
				"diskUuid":        req.DiskUuid,
				"cleanupRequired": req.CleanupRequired,
			}).WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	process, err := pmClient.ProcessDelete(req.Name, req.Uuid)
	if err != nil {
		return nil, err
	}
	return processResponseToInstanceResponse(process, req.Type), nil
}

func (ops V2DataEngineInstanceOps) InstanceDelete(req *rpc.InstanceDeleteRequest) (*rpc.InstanceResponse, error) {
	c, err := ops.newSPDKClient()
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create SPDK client").Error())
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":            req.Name,
				"uuid":            req.Uuid,
				"type":            req.Type,
				"dataEngine":      req.DataEngine,
				"diskUuid":        req.DiskUuid,
				"cleanupRequired": req.CleanupRequired,
			}).WithError(closeErr).Warn("Failed to close SPDK Client")
		}
	}()

	if req.Uuid != "" {
		logrus.Debugf("Deleting instance %v with UUID %v", req.Name, req.Uuid)
	}

	switch req.Type {
	case types.InstanceTypeEngine:
		if req.CleanupRequired {
			err = c.EngineDelete(req.Name)
		}
	case types.InstanceTypeEngineFrontend:
		err = c.EngineFrontendDelete(req.Name)
	case types.InstanceTypeReplica:
		err = c.ReplicaDelete(req.Name, req.CleanupRequired)
	case types.InstanceTypeShard:
		err = c.ShardDelete(req.Name, req.CleanupRequired)
	case types.InstanceTypeShardGroup:
		// cleanup_required gates lvstore + head lvol destruction inside the
		// ShardGroup process. Detach must pass cleanup_required=false to
		// preserve user data across pod re-create cycles.
		err = c.ShardGroupDelete(req.Name, req.CleanupRequired)
	default:
		err = grpcstatus.Errorf(grpccodes.InvalidArgument, "unknown instance type %v", req.Type)
	}
	if err != nil {
		return nil, err
	}

	return &rpc.InstanceResponse{
		Spec: &rpc.InstanceSpec{
			Name: req.Name,
		},
		Status: &rpc.InstanceStatus{
			State: types.ProcessStateStopped,
		},
		Deleted: true,
	}, nil
}

func (ops LocalDataEngineInstanceOps) InstanceDelete(req *rpc.InstanceDeleteRequest) (*rpc.InstanceResponse, error) {
	return ops.instance.Delete(req)
}

func (s *Server) InstanceGet(ctx context.Context, req *rpc.InstanceGetRequest) (*rpc.InstanceResponse, error) {
	logrus.WithFields(logrus.Fields{
		"name":       req.Name,
		"type":       req.Type,
		"dataEngine": req.DataEngine,
	}).Trace("Getting instance")

	ops, ok := s.ops[req.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.DataEngine)
	}
	return ops.InstanceGet(req)
}

func (ops V1DataEngineInstanceOps) InstanceGet(req *rpc.InstanceGetRequest) (*rpc.InstanceResponse, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pmClient, err := ops.newProcessManagerClient(ctx, cancel)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create ProcessManagerClient").Error())
	}
	defer func() {
		if closeErr := pmClient.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":       req.Name,
				"type":       req.Type,
				"dataEngine": req.DataEngine,
			}).WithError(closeErr).Warn("Failed to ProcessManager client")
		}
	}()

	process, err := pmClient.ProcessGet(req.Name)
	if err != nil {
		return nil, err
	}
	return processResponseToInstanceResponse(process, req.Type), nil
}

func (ops V2DataEngineInstanceOps) InstanceGet(req *rpc.InstanceGetRequest) (*rpc.InstanceResponse, error) {
	c, err := ops.newSPDKClient()
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create SPDK client").Error())
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":       req.Name,
				"type":       req.Type,
				"dataEngine": req.DataEngine,
			}).WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	switch req.Type {
	case types.InstanceTypeEngine:
		engine, err := c.EngineGet(req.Name)
		if err != nil {
			return nil, err
		}
		return engineResponseToInstanceResponse(engine), nil
	case types.InstanceTypeEngineFrontend:
		engineFrontend, err := c.EngineFrontendGet(req.Name)
		if err != nil {
			return nil, err
		}
		return engineFrontendResponseToInstanceResponse(engineFrontend), nil
	case types.InstanceTypeReplica:
		replica, err := c.ReplicaGet(req.Name)
		if err != nil {
			return nil, err
		}
		return replicaResponseToInstanceResponse(replica), nil
	case types.InstanceTypeShard:
		shard, err := c.ShardGet(req.Name)
		if err != nil {
			return nil, err
		}
		return shardResponseToInstanceResponse(shard), nil
	case types.InstanceTypeShardGroup:
		shardGroup, err := c.ShardGroupGet(req.Name)
		if err != nil {
			return nil, err
		}
		return shardGroupResponseToInstanceResponse(shardGroup), nil
	default:
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "unknown instance type %v", req.Type)
	}
}

func (ops LocalDataEngineInstanceOps) InstanceGet(req *rpc.InstanceGetRequest) (*rpc.InstanceResponse, error) {
	return ops.instance.Get(req)
}

func (s *Server) InstanceList(ctx context.Context, req *emptypb.Empty) (*rpc.InstanceListResponse, error) {
	logrus.WithFields(logrus.Fields{}).Trace("Listing instances")

	instances := map[string]*rpc.InstanceResponse{}

	err := s.ops[rpc.DataEngine_DATA_ENGINE_V1].InstanceList(instances)
	if err != nil {
		return nil, err
	}

	if s.v2DataEngineEnabled {
		err := s.ops[rpc.DataEngine_DATA_ENGINE_V2].InstanceList(instances)
		if err != nil {
			return nil, err
		}
	}

	if localOps, ok := s.ops[rpc.DataEngine_DATA_ENGINE_LOCAL]; ok {
		if err := localOps.InstanceList(instances); err != nil {
			return nil, err
		}
	}

	return &rpc.InstanceListResponse{
		Instances: instances,
	}, nil
}

func (ops V1DataEngineInstanceOps) InstanceList(instances map[string]*rpc.InstanceResponse) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pmClient, err := ops.newProcessManagerClient(ctx, cancel)
	if err != nil {
		return grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create ProcessManagerClient").Error())
	}
	defer func() {
		if closeErr := pmClient.Close(); closeErr != nil {
			logrus.WithError(closeErr).Warn("Failed to close ProcessManager client")
		}
	}()

	processes, err := pmClient.ProcessList()
	if err != nil {
		return err
	}
	for _, process := range processes {
		processType := types.InstanceTypeReplica
		if lhLonghorn.IsEngineProcess(process.Spec.Name) {
			processType = types.InstanceTypeEngine
		}
		instances[process.Spec.Name] = processResponseToInstanceResponse(process, processType)
	}
	return nil
}

func (ops V2DataEngineInstanceOps) InstanceList(instances map[string]*rpc.InstanceResponse) error {
	c, err := ops.newSPDKClient()
	if err != nil {
		return grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create SPDK client").Error())
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	replicas, err := c.ReplicaList()
	if err != nil {
		return err
	}
	for _, replica := range replicas {
		instances[replica.Name] = replicaResponseToInstanceResponse(replica)
	}

	engines, err := c.EngineList()
	if err != nil {
		return err
	}
	for _, engine := range engines {
		instances[engine.Name] = engineResponseToInstanceResponse(engine)
	}

	engineFrontends, err := c.EngineFrontendList()
	if err != nil {
		return err
	}
	for _, engineFrontend := range engineFrontends {
		instances[engineFrontend.Name] = engineFrontendResponseToInstanceResponse(engineFrontend)
	}

	shards, err := c.ShardList()
	if err != nil {
		return err
	}
	for _, shard := range shards {
		instances[shard.ShardID] = shardResponseToInstanceResponse(shard)
		logrus.WithFields(logrus.Fields{
			"shardID": shard.ShardID,
			"state":   shard.State,
			"ip":      shard.IP,
			"port":    shard.Port,
		}).Trace("Listed shard instance")
	}

	shardGroups, err := c.ShardGroupList()
	if err != nil {
		return err
	}
	for _, shardGroup := range shardGroups {
		instances[shardGroup.Name] = shardGroupResponseToInstanceResponse(shardGroup)
		logrus.WithFields(logrus.Fields{
			"name":         shardGroup.Name,
			"processState": shardGroup.ProcessState,
			"ip":           shardGroup.Ip,
			"port":         shardGroup.Port,
		}).Trace("Listed shardgroup instance")
	}
	return nil
}

func (ops LocalDataEngineInstanceOps) InstanceList(instances map[string]*rpc.InstanceResponse) error {
	return ops.instance.List(instances)
}

func (s *Server) InstanceReplace(ctx context.Context, req *rpc.InstanceReplaceRequest) (*rpc.InstanceResponse, error) {
	logrus.WithFields(logrus.Fields{
		"name":       req.Spec.Name,
		"type":       req.Spec.Type,
		"dataEngine": req.Spec.DataEngine,
	}).Info("Replacing instance")

	ops, ok := s.ops[req.Spec.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.Spec.DataEngine)
	}
	return ops.InstanceReplace(req)
}

func (ops V1DataEngineInstanceOps) InstanceReplace(req *rpc.InstanceReplaceRequest) (*rpc.InstanceResponse, error) {
	if req.Spec.ProcessInstanceSpec == nil {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "ProcessInstanceSpec is required for longhorn data engine")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pmClient, err := ops.newProcessManagerClient(ctx, cancel)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create ProcessManagerClient").Error())
	}
	defer func() {
		if closeErr := pmClient.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":       req.Spec.Name,
				"type":       req.Spec.Type,
				"dataEngine": req.Spec.DataEngine,
			}).WithError(closeErr).Warn("Failed to close ProcessManager client")
		}
	}()

	process, err := pmClient.ProcessReplace(req.Spec.Name,
		req.Spec.ProcessInstanceSpec.Binary, int(req.Spec.PortCount), req.Spec.ProcessInstanceSpec.Args, req.Spec.PortArgs, req.TerminateSignal)
	if err != nil {
		return nil, err
	}

	return processResponseToInstanceResponse(process, req.Spec.Type), nil
}

func (ops V2DataEngineInstanceOps) InstanceReplace(req *rpc.InstanceReplaceRequest) (*rpc.InstanceResponse, error) {
	return nil, grpcstatus.Error(grpccodes.Unimplemented, "v2 data engine instance replace is not supported")
}

func (ops LocalDataEngineInstanceOps) InstanceReplace(req *rpc.InstanceReplaceRequest) (*rpc.InstanceResponse, error) {
	return ops.instance.Replace(req)
}

func (s *Server) InstanceLog(req *rpc.InstanceLogRequest, srv rpc.InstanceService_InstanceLogServer) error {
	logrus.WithFields(logrus.Fields{
		"name":       req.Name,
		"type":       req.Type,
		"dataEngine": req.DataEngine,
	}).Info("Getting instance log")

	ops, ok := s.ops[req.DataEngine]
	if !ok {
		return grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.DataEngine)
	}
	return ops.InstanceLog(req, srv)
}

func (ops V1DataEngineInstanceOps) InstanceLog(req *rpc.InstanceLogRequest, srv rpc.InstanceService_InstanceLogServer) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pmClient, err := ops.newProcessManagerClient(ctx, cancel)
	if err != nil {
		return grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create ProcessManagerClient").Error())
	}
	defer func() {
		if closeErr := pmClient.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":       req.Name,
				"type":       req.Type,
				"dataEngine": req.DataEngine,
			}).WithError(closeErr).Warn("Failed to close ProcessManager client")
		}
	}()

	stream, err := pmClient.ProcessLog(context.Background(), req.Name)
	if err != nil {
		return err
	}
	for {
		line, err := stream.Recv()
		if err == io.EOF {
			break
		} else if err != nil {
			logrus.WithError(err).Error("Failed to receive log")
			return err
		}

		if err := srv.Send(&rpc.LogResponse{Line: line}); err != nil {
			return err
		}
	}
	return nil
}

func (ops V2DataEngineInstanceOps) InstanceLog(req *rpc.InstanceLogRequest, srv rpc.InstanceService_InstanceLogServer) error {
	return grpcstatus.Error(grpccodes.Unimplemented, "v2 data engine instance log is not supported")
}

func (ops LocalDataEngineInstanceOps) InstanceLog(_ *rpc.InstanceLogRequest, _ rpc.InstanceService_InstanceLogServer) error {
	return grpcstatus.Error(grpccodes.Unimplemented, "local data engine instance log is not supported")
}

func (s *Server) handleNotify(ctx context.Context, notifyChan chan struct{}, srv rpc.InstanceService_InstanceWatchServer) error {
	logrus.Info("Start handling notify")

	for {
		select {
		case <-ctx.Done():
			logrus.Info("Stopped handling notify due to the context done")
			return ctx.Err()
		case <-notifyChan:
			if err := srv.Send(&emptypb.Empty{}); err != nil {
				return errors.Wrap(err, "failed to send instance response")
			}
		}
	}
}

func (s *Server) InstanceWatch(req *emptypb.Empty, srv rpc.InstanceService_InstanceWatchServer) error {
	logrus.Info("Start watching instances")

	done := make(chan struct{})

	clients := map[string]interface{}{}
	go func() {
		<-done

		logrus.Info("Stopped clients for watching instances")
		for name, c := range clients {
			switch c := c.(type) {
			case *client.ProcessManagerClient:
				if closeErr := c.Close(); closeErr != nil {
					logrus.WithError(closeErr).Warn("Failed to close ProcessManager client")
				}
			case *spdkclient.SPDKClient:
				if closeErr := c.Close(); closeErr != nil {
					logrus.WithError(closeErr).Warn("Failed to close SPDK client")
				}
			}
			delete(clients, name)
		}
		close(done)
	}()

	// Create a client for watching processes
	ops := s.ops[rpc.DataEngine_DATA_ENGINE_V1].(V1DataEngineInstanceOps)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pmClient, err := ops.newProcessManagerClient(ctx, cancel)
	if err != nil {
		done <- struct{}{}
		return grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create ProcessManagerClient").Error())
	}
	clients["processManagerClient"] = pmClient

	var spdkClient *spdkclient.SPDKClient
	if s.v2DataEngineEnabled {
		// Create a client for watching SPDK engines and replicas
		ops := s.ops[rpc.DataEngine_DATA_ENGINE_V2].(V2DataEngineInstanceOps)
		spdkClient, err = ops.newSPDKClient()
		if err != nil {
			done <- struct{}{}
			return grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create SPDK client").Error())
		}
		clients["spdkClient"] = spdkClient
	}

	notifyChan := make(chan struct{}, 1024)
	defer close(notifyChan)

	g, ctx := errgroup.WithContext(s.ctx)

	g.Go(func() error {
		defer func() {
			// Close the clients for closing streams and unblocking notifier Recv() with error.
			done <- struct{}{}
		}()
		err := s.handleNotify(ctx, notifyChan, srv)
		if err != nil {
			logrus.WithError(err).Error("Failed to handle notify")
		}
		return err
	})

	g.Go(func() error {
		return s.watchProcess(ctx, req, pmClient, notifyChan)
	})

	if s.v2DataEngineEnabled {
		g.Go(func() error {
			return s.watchSPDKEngine(ctx, req, spdkClient, notifyChan)
		})

		g.Go(func() error {
			return s.watchSPDKEngineFrontend(ctx, req, spdkClient, notifyChan)
		})

		g.Go(func() error {
			return s.watchSPDKReplica(ctx, req, spdkClient, notifyChan)
		})

		g.Go(func() error {
			return s.watchSPDKShard(ctx, req, spdkClient, notifyChan)
		})

		g.Go(func() error {
			return s.watchSPDKShardGroup(ctx, req, spdkClient, notifyChan)
		})
	}

	if s.localDataEngineEnabled {
		g.Go(func() error {
			return s.watchLocal(ctx, notifyChan)
		})
	}

	if err := g.Wait(); err != nil {
		logrus.WithError(err).Error("Failed to watch instances")
		return errors.Wrap(err, "failed to watch instances")
	}

	return nil
}

func (s *Server) watchSPDKReplica(ctx context.Context, req *emptypb.Empty, client *spdkclient.SPDKClient, notifyChan chan struct{}) error {
	logrus.Info("Start watching SPDK replicas")

	notifier, err := client.ReplicaWatch(context.Background())
	if err != nil {
		return errors.Wrap(err, "failed to create SPDK replica watch notifier")
	}

	failureCount := 0
	for {
		if failureCount >= maxMonitorRetryCount {
			logrus.Errorf("Continuously receiving errors for %v times, stopping watching SPDK replicas", maxMonitorRetryCount)
			return fmt.Errorf("continuously receiving errors for %v times, stopping watching SPDK replicas", maxMonitorRetryCount)
		}

		select {
		case <-ctx.Done():
			logrus.Info("Stopped watching SPDK replicas")
			return ctx.Err()
		default:
			_, err := notifier.Recv()
			if err != nil {
				status, ok := grpcstatus.FromError(err)
				if ok && status.Code() == grpccodes.Canceled {
					logrus.WithError(err).Warn("SPDK replica watch is canceled")
					return err
				}
				logrus.WithError(err).Error("Failed to receive next item in SPDK replica watch")
				time.Sleep(monitorRetryPollInterval)
				failureCount++
			} else {
				notifyChan <- struct{}{}
			}
		}
	}
}

// watchLocal forwards local data engine state changes to the watch stream.
// The source is the in-process broadcaster fed by the local ops themselves —
// there is no external service to watch, so no client or retry loop is needed.
func (s *Server) watchLocal(ctx context.Context, notifyChan chan struct{}) error {
	logrus.Info("Start watching local data engine instances")

	sub, err := s.localBroadcaster.Subscribe(ctx, s.localBroadcastConnector)
	if err != nil {
		return errors.Wrap(err, "failed to subscribe to local data engine updates")
	}
	// Prompt the manager to perform an initial list after every IM restart.
	notifyChan <- struct{}{}

	for {
		select {
		case <-ctx.Done():
			logrus.Info("Stopped watching local data engine instances")
			return ctx.Err()
		case _, ok := <-sub:
			if !ok {
				logrus.Info("Stopped watching local data engine instances: update channel closed")
				return nil
			}
			notifyChan <- struct{}{}
		}
	}
}

func (s *Server) watchSPDKEngine(ctx context.Context, req *emptypb.Empty, client *spdkclient.SPDKClient, notifyChan chan struct{}) error {
	logrus.Info("Start watching SPDK engines")

	notifier, err := client.EngineWatch(context.Background())
	if err != nil {
		return errors.Wrap(err, "failed to create SPDK engine watch notifier")
	}

	failureCount := 0
	for {
		if failureCount >= maxMonitorRetryCount {
			logrus.Errorf("Continuously receiving errors for %v times, stopping watching SPDK engines", maxMonitorRetryCount)
			return fmt.Errorf("continuously receiving errors for %v times, stopping watching SPDK engines", maxMonitorRetryCount)
		}

		select {
		case <-ctx.Done():
			logrus.Info("Stopped watching SPDK engines")
			return ctx.Err()
		default:
			_, err := notifier.Recv()
			if err != nil {
				status, ok := grpcstatus.FromError(err)
				if ok && status.Code() == grpccodes.Canceled {
					logrus.WithError(err).Warn("SPDK engine watch is canceled")
					return err
				}
				logrus.WithError(err).Error("Failed to receive next item in SPDK engine watch")
				time.Sleep(monitorRetryPollInterval)
				failureCount++
			} else {
				notifyChan <- struct{}{}
			}
		}
	}
}

func (s *Server) watchSPDKEngineFrontend(ctx context.Context, req *emptypb.Empty, client *spdkclient.SPDKClient, notifyChan chan struct{}) error {
	logrus.Info("Start watching SPDK engine frontends")

	notifier, err := client.EngineFrontendWatch(context.Background())
	if err != nil {
		return errors.Wrap(err, "failed to create SPDK engine frontend watch notifier")
	}

	failureCount := 0
	for {
		if failureCount >= maxMonitorRetryCount {
			logrus.Errorf("Continuously receiving errors for %v times, stopping watching SPDK engine frontends", maxMonitorRetryCount)
			return fmt.Errorf("continuously receiving errors for %v times, stopping watching SPDK engine frontends", maxMonitorRetryCount)
		}

		select {
		case <-ctx.Done():
			logrus.Info("Stopped watching SPDK engine frontends")
			return ctx.Err()
		default:
			_, err := notifier.Recv()
			if err != nil {
				status, ok := grpcstatus.FromError(err)
				if ok && status.Code() == grpccodes.Canceled {
					logrus.WithError(err).Warn("SPDK engine frontend watch is canceled")
					return err
				}
				logrus.WithError(err).Error("Failed to receive next item in SPDK engine frontend watch")
				time.Sleep(monitorRetryPollInterval)
				failureCount++
			} else {
				notifyChan <- struct{}{}
			}
		}
	}
}

func (s *Server) watchSPDKShard(ctx context.Context, req *emptypb.Empty, client *spdkclient.SPDKClient, notifyChan chan struct{}) error {
	logrus.Info("Start watching SPDK shards")

	notifier, err := client.ShardWatch(context.Background())
	if err != nil {
		return errors.Wrap(err, "failed to create SPDK shard watch notifier")
	}

	failureCount := 0
	for {
		if failureCount >= maxMonitorRetryCount {
			logrus.Errorf("Continuously receiving errors for %v times, stopping watching SPDK shards", maxMonitorRetryCount)
			return fmt.Errorf("continuously receiving errors for %v times, stopping watching SPDK shards", maxMonitorRetryCount)
		}

		select {
		case <-ctx.Done():
			logrus.Info("Stopped watching SPDK shards")
			return ctx.Err()
		default:
			_, err := notifier.Recv()
			if err != nil {
				status, ok := grpcstatus.FromError(err)
				if ok && status.Code() == grpccodes.Canceled {
					logrus.WithError(err).Warn("SPDK shard watch is canceled")
					return err
				}
				logrus.WithError(err).Error("Failed to receive next item in SPDK shard watch")
				time.Sleep(monitorRetryPollInterval)
				failureCount++
			} else {
				notifyChan <- struct{}{}
			}
		}
	}
}

func (s *Server) watchSPDKShardGroup(ctx context.Context, req *emptypb.Empty, client *spdkclient.SPDKClient, notifyChan chan struct{}) error {
	logrus.Info("Start watching SPDK shardgroups")

	notifier, err := client.ShardGroupWatch(context.Background())
	if err != nil {
		return errors.Wrap(err, "failed to create SPDK shardgroup watch notifier")
	}

	failureCount := 0
	for {
		if failureCount >= maxMonitorRetryCount {
			logrus.Errorf("Continuously receiving errors for %v times, stopping watching SPDK shardgroups", maxMonitorRetryCount)
			return fmt.Errorf("continuously receiving errors for %v times, stopping watching SPDK shardgroups", maxMonitorRetryCount)
		}

		select {
		case <-ctx.Done():
			logrus.Info("Stopped watching SPDK shardgroups")
			return ctx.Err()
		default:
			_, err := notifier.Recv()
			if err != nil {
				status, ok := grpcstatus.FromError(err)
				if ok && status.Code() == grpccodes.Canceled {
					logrus.WithError(err).Warn("SPDK shardgroup watch is canceled")
					return err
				}
				logrus.WithError(err).Error("Failed to receive next item in SPDK shardgroup watch")
				time.Sleep(monitorRetryPollInterval)
				failureCount++
			} else {
				notifyChan <- struct{}{}
			}
		}
	}
}

func (s *Server) watchProcess(ctx context.Context, req *emptypb.Empty, client *client.ProcessManagerClient, notifyChan chan struct{}) error {
	logrus.Info("Start watching processes")

	notifier, err := client.ProcessWatch(context.Background())
	if err != nil {
		return errors.Wrap(err, "failed to create process watch notifier")
	}

	failureCount := 0
	for {
		if failureCount >= maxMonitorRetryCount {
			logrus.Errorf("Continuously receiving errors for %v times, stopping watching processes", maxMonitorRetryCount)
			return fmt.Errorf("continuously receiving errors for %v times, stopping watching processes", maxMonitorRetryCount)
		}

		select {
		case <-ctx.Done():
			logrus.Info("Stopped watching processes")
			return ctx.Err()
		default:
			_, err := notifier.Recv()
			if err != nil {
				status, ok := grpcstatus.FromError(err)
				if ok && status.Code() == grpccodes.Canceled {
					logrus.WithError(err).Warn("Process watch is canceled")
					return err
				}
				logrus.WithError(err).Error("Failed to receive next item in process watch")
				time.Sleep(monitorRetryPollInterval)
				failureCount++
			} else {
				notifyChan <- struct{}{}
			}
		}
	}
}

func processResponseToInstanceResponse(p *rpc.ProcessResponse, processType string) *rpc.InstanceResponse {
	// v1 data engine doesn't support the separation of initiator and target, so
	// initiator and target are always on the same node.
	targetPortStart := int32(0)
	targetPortEnd := int32(0)
	if processType == types.InstanceTypeEngine {
		targetPortStart = p.Status.PortStart
		targetPortEnd = p.Status.PortEnd
	}
	return &rpc.InstanceResponse{
		Spec: &rpc.InstanceSpec{
			Name: p.Spec.Name,
			Type: processType,
			//lint:ignore SA1019 replaced with DataEngine
			BackendStoreDriver: rpc.BackendStoreDriver_v1, // nolint: staticcheck
			DataEngine:         rpc.DataEngine_DATA_ENGINE_V1,
			ProcessInstanceSpec: &rpc.ProcessInstanceSpec{
				Binary: p.Spec.Binary,
				Args:   p.Spec.Args,
			},
			PortCount: int32(p.Spec.PortCount),
			PortArgs:  p.Spec.PortArgs,
		},
		Status: &rpc.InstanceStatus{
			State:           p.Status.State,
			PortStart:       p.Status.PortStart,
			PortEnd:         p.Status.PortEnd,
			TargetPortStart: targetPortStart,
			TargetPortEnd:   targetPortEnd,
			ErrorMsg:        p.Status.ErrorMsg,
			Conditions:      p.Status.Conditions,
			Uuid:            p.Status.Uuid,
		},
		Deleted: p.Deleted,
	}
}

func replicaResponseToInstanceResponse(r *spdkapi.Replica) *rpc.InstanceResponse {
	return &rpc.InstanceResponse{
		Spec: &rpc.InstanceSpec{
			Name: r.Name,
			Type: types.InstanceTypeReplica,
			//lint:ignore SA1019 replaced with DataEngine
			BackendStoreDriver: rpc.BackendStoreDriver_v2, // nolint: staticcheck
			DataEngine:         rpc.DataEngine_DATA_ENGINE_V2,
		},
		Status: &rpc.InstanceStatus{
			State:      r.State,
			ErrorMsg:   r.ErrorMsg,
			PortStart:  r.PortStart,
			PortEnd:    r.PortEnd,
			Conditions: make(map[string]bool),
			Uuid:       r.UUID,
		},
	}
}

func engineResponseToInstanceResponse(e *spdkapi.Engine) *rpc.InstanceResponse {
	return &rpc.InstanceResponse{
		Spec: &rpc.InstanceSpec{
			Name: e.Name,
			Type: types.InstanceTypeEngine,
			//lint:ignore SA1019 replaced with DataEngine
			BackendStoreDriver: rpc.BackendStoreDriver_v2, // nolint: staticcheck
			DataEngine:         rpc.DataEngine_DATA_ENGINE_V2,
		},
		Status: &rpc.InstanceStatus{
			State:                  e.State,
			ErrorMsg:               e.ErrorMsg,
			PortStart:              e.Port,
			PortEnd:                e.Port,
			TargetPortStart:        0,
			TargetPortEnd:          0,
			StandbyTargetPortStart: 0,
			StandbyTargetPortEnd:   0,
			Conditions:             make(map[string]bool),
			UblkId:                 0,
			Uuid:                   e.UUID,
		},
	}
}

func engineFrontendResponseToInstanceResponse(e *spdkapi.EngineFrontend) *rpc.InstanceResponse {
	paths := make([]*rpc.EngineFrontendNvmeTcpPath, 0, len(e.Paths))
	for _, path := range e.Paths {
		if path == nil {
			continue
		}
		paths = append(paths, &rpc.EngineFrontendNvmeTcpPath{
			TargetIp:   path.TargetIP,
			TargetPort: path.TargetPort,
			EngineName: path.EngineName,
			Nqn:        path.NQN,
			Nguid:      path.NGUID,
			AnaState:   path.ANAState,
		})
	}

	return &rpc.InstanceResponse{
		Spec: &rpc.InstanceSpec{
			Name: e.Name,
			Type: types.InstanceTypeEngineFrontend,
			//lint:ignore SA1019 replaced with DataEngine
			BackendStoreDriver: rpc.BackendStoreDriver_v2, // nolint: staticcheck
			DataEngine:         rpc.DataEngine_DATA_ENGINE_V2,
		},
		Status: &rpc.InstanceStatus{
			State:           e.State,
			ErrorMsg:        e.ErrorMsg,
			TargetPortStart: int32(e.TargetPort),
			TargetPortEnd:   int32(e.TargetPort),
			Conditions:      make(map[string]bool),
			UblkId:          int32(e.UblkID),
			Uuid:            e.UUID,
			EngineName:      e.EngineName,
			Endpoint:        e.Endpoint,
			Frontend:        e.Frontend,
			ActivePath:      e.ActivePath,
			PreferredPath:   e.PreferredPath,
			Paths:           paths,
		},
	}
}

func shardResponseToInstanceResponse(s *spdkapi.Shard) *rpc.InstanceResponse {
	return &rpc.InstanceResponse{
		Spec: &rpc.InstanceSpec{
			Name: s.ShardID,
			Type: types.InstanceTypeShard,
			//lint:ignore SA1019 replaced with DataEngine
			BackendStoreDriver: rpc.BackendStoreDriver_v2, // nolint: staticcheck
			DataEngine:         rpc.DataEngine_DATA_ENGINE_V2,
		},
		Status: &rpc.InstanceStatus{
			State:      s.State,
			ErrorMsg:   s.ErrorMsg,
			PortStart:  s.Port,
			PortEnd:    s.Port,
			Conditions: make(map[string]bool),
			Endpoint:   s.NvmfNqn,
			Uuid:       s.UUID,
		},
	}
}

func shardGroupResponseToInstanceResponse(sg *spdkrpc.ShardGroup) *rpc.InstanceResponse {
	return &rpc.InstanceResponse{
		Spec: &rpc.InstanceSpec{
			Name:       sg.Name,
			Type:       types.InstanceTypeShardGroup,
			VolumeName: sg.VolumeName,
			//lint:ignore SA1019 replaced with DataEngine
			BackendStoreDriver: rpc.BackendStoreDriver_v2, // nolint: staticcheck
			DataEngine:         rpc.DataEngine_DATA_ENGINE_V2,
		},
		Status: &rpc.InstanceStatus{
			State:      sg.ProcessState,
			ErrorMsg:   sg.ErrorMsg,
			PortStart:  sg.Port,
			PortEnd:    sg.Port,
			Conditions: make(map[string]bool),
			Endpoint:   sg.NvmfNqn,
			Uuid:       sg.HeadLvolUuid,
		},
	}
}

func (s *Server) InstanceSuspend(ctx context.Context, req *rpc.InstanceSuspendRequest) (*emptypb.Empty, error) {
	logrus.WithFields(logrus.Fields{
		"name":       req.Name,
		"type":       req.Type,
		"dataEngine": req.DataEngine,
	}).Info("Suspending instance")

	ops, ok := s.ops[req.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.DataEngine)
	}
	return ops.InstanceSuspend(req)
}

func (ops V1DataEngineInstanceOps) InstanceSuspend(req *rpc.InstanceSuspendRequest) (*emptypb.Empty, error) {
	return nil, grpcstatus.Error(grpccodes.Unimplemented, "v1 data engine instance suspend is not supported")
}

func (ops V2DataEngineInstanceOps) InstanceSuspend(req *rpc.InstanceSuspendRequest) (*emptypb.Empty, error) {
	c, err := ops.newSPDKClient()
	if err != nil {
		return nil, toSPDKGRPCError(err, grpccodes.Internal, "failed to create SPDK client")
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":       req.Name,
				"type":       req.Type,
				"dataEngine": req.DataEngine,
			}).WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	switch req.Type {
	case types.InstanceTypeEngine:
		// Not supported for Engine anymore
		return nil, grpcstatus.Error(grpccodes.Unimplemented, "suspend is not supported for instance type engine")
	case types.InstanceTypeEngineFrontend:
		err := c.EngineFrontendSuspend(req.Name)
		if err != nil {
			return nil, toSPDKGRPCError(err, grpccodes.Internal, "failed to suspend engine frontend %v", req.Name)
		}
		return &emptypb.Empty{}, nil
	case types.InstanceTypeReplica, types.InstanceTypeShard, types.InstanceTypeShardGroup:
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "suspend is not supported for instance type %v", req.Type)
	default:
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "unknown instance type %v", req.Type)
	}
}

func (ops LocalDataEngineInstanceOps) InstanceSuspend(_ *rpc.InstanceSuspendRequest) (*emptypb.Empty, error) {
	return nil, grpcstatus.Error(grpccodes.Unimplemented, "local data engine instance suspend is not supported")
}

func (s *Server) InstanceResume(ctx context.Context, req *rpc.InstanceResumeRequest) (*emptypb.Empty, error) {
	logrus.WithFields(logrus.Fields{
		"name":       req.Name,
		"type":       req.Type,
		"dataEngine": req.DataEngine,
	}).Info("Resuming instance")

	ops, ok := s.ops[req.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.DataEngine)
	}
	return ops.InstanceResume(req)
}

func (ops V1DataEngineInstanceOps) InstanceResume(req *rpc.InstanceResumeRequest) (*emptypb.Empty, error) {
	return nil, grpcstatus.Error(grpccodes.Unimplemented, "v1 data engine instance resume is not supported")
}

func (ops V2DataEngineInstanceOps) InstanceResume(req *rpc.InstanceResumeRequest) (*emptypb.Empty, error) {
	c, err := ops.newSPDKClient()
	if err != nil {
		return nil, toSPDKGRPCError(err, grpccodes.Internal, "failed to create SPDK client")
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":       req.Name,
				"type":       req.Type,
				"dataEngine": req.DataEngine,
			}).WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	switch req.Type {
	case types.InstanceTypeEngine:
		// Not supported for Engine anymore
		return nil, grpcstatus.Error(grpccodes.Unimplemented, "resume is not supported for instance type engine")
	case types.InstanceTypeEngineFrontend:
		err := c.EngineFrontendResume(req.Name)
		if err != nil {
			return nil, toSPDKGRPCError(err, grpccodes.Internal, "failed to resume engine frontend %v", req.Name)
		}
		return &emptypb.Empty{}, nil
	case types.InstanceTypeReplica, types.InstanceTypeShard, types.InstanceTypeShardGroup:
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "resume is not supported for instance type %v", req.Type)
	default:
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "unknown instance type %v", req.Type)
	}
}

func (ops LocalDataEngineInstanceOps) InstanceResume(_ *rpc.InstanceResumeRequest) (*emptypb.Empty, error) {
	return nil, grpcstatus.Error(grpccodes.Unimplemented, "local data engine instance resume is not supported")
}

func (s *Server) InstanceSwitchOverTarget(ctx context.Context, req *rpc.InstanceSwitchOverTargetRequest) (*emptypb.Empty, error) {
	logrus.WithFields(logrus.Fields{
		"name":          req.Name,
		"type":          req.Type,
		"dataEngine":    req.DataEngine,
		"targetAddress": req.TargetAddress,
	}).Info("Switching over target instance")

	ops, ok := s.ops[req.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.DataEngine)
	}
	return ops.InstanceSwitchOverTarget(req)
}

func (ops V1DataEngineInstanceOps) InstanceSwitchOverTarget(req *rpc.InstanceSwitchOverTargetRequest) (*emptypb.Empty, error) {
	return nil, grpcstatus.Error(grpccodes.Unimplemented, "v1 data engine instance target switch over is not supported")
}

func (ops V2DataEngineInstanceOps) InstanceSwitchOverTarget(req *rpc.InstanceSwitchOverTargetRequest) (*emptypb.Empty, error) {
	c, err := ops.newSPDKClient()
	if err != nil {
		return nil, toSPDKGRPCError(err, grpccodes.Internal, "failed to create SPDK client")
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":          req.Name,
				"type":          req.Type,
				"dataEngine":    req.DataEngine,
				"targetAddress": req.TargetAddress,
			}).WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	switch req.Type {
	case types.InstanceTypeEngine:
		// Note: EngineSwitchOverTarget is no longer available in SPDKClient in newer versions,
		// but since we are modifying EngineFrontend to handle this, we will use EngineFrontend.
		// Kept for backward compatibility if engine is passed instead of EngineFrontend, but EngineFrontendSwitchOver has EngineName argument
		return nil, grpcstatus.Error(grpccodes.Unimplemented, "switch over target for engine has been replaced by engine frontend switch over")
	case types.InstanceTypeEngineFrontend:
		err := c.EngineFrontendSwitchOver(req.Name, req.EngineName, req.TargetAddress, req.SwitchoverPhase)
		if err != nil {
			return nil, toSPDKGRPCError(err, grpccodes.Internal, "failed to switch over target for engine frontend %v", req.Name)
		}
		return &emptypb.Empty{}, nil
	case types.InstanceTypeReplica, types.InstanceTypeShard, types.InstanceTypeShardGroup:
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "target switch over is not supported for instance type %v", req.Type)
	default:
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "unknown instance type %v", req.Type)
	}
}

func toSPDKGRPCError(err error, defaultCode grpccodes.Code, format string, args ...interface{}) error {
	code := defaultCode
	if statusErr, ok := grpcstatus.FromError(errors.UnwrapAll(err)); ok {
		code = statusErr.Code()
	}
	return grpcstatus.Error(code, errors.Wrapf(err, format, args...).Error())
}

func convertIMDataLayoutTypeToSPDKDataLayoutType(layout rpc.DataLayoutType) spdkrpc.DataLayoutType {
	switch layout {
	case rpc.DataLayoutType_DATA_LAYOUT_TYPE_SHARDED:
		return spdkrpc.DataLayoutType_DATA_LAYOUT_TYPE_SHARDED
	default:
		return spdkrpc.DataLayoutType_DATA_LAYOUT_TYPE_REPLICATED
	}
}

func (ops LocalDataEngineInstanceOps) InstanceSwitchOverTarget(_ *rpc.InstanceSwitchOverTargetRequest) (*emptypb.Empty, error) {
	return nil, grpcstatus.Error(grpccodes.Unimplemented, "local data engine instance target switch over is not supported")
}

func (s *Server) InstanceDeleteTarget(ctx context.Context, req *rpc.InstanceDeleteTargetRequest) (*emptypb.Empty, error) {
	logrus.WithFields(logrus.Fields{
		"name":       req.Name,
		"type":       req.Type,
		"dataEngine": req.DataEngine,
	}).Info("Deleting target")

	ops, ok := s.ops[req.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.DataEngine)
	}
	return ops.InstanceDeleteTarget(req)
}

func (ops V1DataEngineInstanceOps) InstanceDeleteTarget(req *rpc.InstanceDeleteTargetRequest) (*emptypb.Empty, error) {
	return nil, grpcstatus.Error(grpccodes.Unimplemented, "v1 data engine instance target delete is not supported")
}

func (ops V2DataEngineInstanceOps) InstanceDeleteTarget(req *rpc.InstanceDeleteTargetRequest) (*emptypb.Empty, error) {
	c, err := ops.newSPDKClient()
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create SPDK client").Error())
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"name":       req.Name,
				"type":       req.Type,
				"dataEngine": req.DataEngine,
			}).WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	switch req.Type {
	case types.InstanceTypeEngine:
		err := c.EngineDeleteTarget(req.Name)
		if err != nil {
			return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to delete target for engine %v", req.Name).Error())
		}
		return &emptypb.Empty{}, nil
	case types.InstanceTypeReplica, types.InstanceTypeShard, types.InstanceTypeShardGroup:
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "target deletion is not supported for instance type %v", req.Type)
	default:
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "unknown instance type %v", req.Type)
	}
}

func (ops LocalDataEngineInstanceOps) InstanceDeleteTarget(_ *rpc.InstanceDeleteTargetRequest) (*emptypb.Empty, error) {
	return nil, grpcstatus.Error(grpccodes.Unimplemented, "local data engine instance target delete is not supported")
}
