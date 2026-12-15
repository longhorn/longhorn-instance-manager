package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/emptypb"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/longhorn/types/pkg/generated/spdkrpc"

	backupstore "github.com/longhorn/backupstore"
	butil "github.com/longhorn/backupstore/util"
	eclient "github.com/longhorn/longhorn-engine/pkg/controller/client"
	rclient "github.com/longhorn/longhorn-engine/pkg/replica/client"
	esync "github.com/longhorn/longhorn-engine/pkg/sync"
	etypes "github.com/longhorn/longhorn-engine/pkg/types"
	spdkclient "github.com/longhorn/longhorn-spdk-engine/pkg/client"
	spdktypes "github.com/longhorn/longhorn-spdk-engine/pkg/types"
	rpc "github.com/longhorn/types/pkg/generated/imrpc"

	"github.com/longhorn/longhorn-instance-manager/pkg/util"
)

func (p *Proxy) CleanupBackupMountPoints(ctx context.Context, req *emptypb.Empty) (resp *emptypb.Empty, err error) {
	if err := backupstore.CleanUpAllMounts(); err != nil {
		return &emptypb.Empty{}, grpcstatus.Errorf(grpccodes.Internal, "failed to unmount all mount points: %v", err)
	}
	return &emptypb.Empty{}, nil
}

func (p *Proxy) SnapshotBackup(ctx context.Context, req *rpc.EngineSnapshotBackupRequest) (resp *rpc.EngineSnapshotBackupProxyResponse, err error) {
	log := logrus.WithFields(logrus.Fields{
		"serviceURL": req.ProxyEngineRequest.Address,
		"engineName": req.ProxyEngineRequest.EngineName,
		"volumeName": req.ProxyEngineRequest.VolumeName,
		"dataEngine": req.ProxyEngineRequest.DataEngine,
	})
	log.Infof("Backing up snapshot %v to backup %v", req.SnapshotName, req.BackupName)

	if err := setEnv(req.Envs); err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to set envs").Error())
	}

	credential, err := butil.GetBackupCredential(req.BackupTarget)
	if err != nil {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "failed to get backup credential: %v", err)
	}

	credential = withRequestScopedBackupEnv(credential, req.Envs)

	labels := getLabels(req.Labels)

	ops, ok := p.ops[req.ProxyEngineRequest.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.ProxyEngineRequest.DataEngine)
	}
	return ops.SnapshotBackup(ctx, req, credential, labels)
}

func (ops V1DataEngineProxyOps) SnapshotBackup(ctx context.Context, req *rpc.EngineSnapshotBackupRequest, credential map[string]string, labels []string) (resp *rpc.EngineSnapshotBackupProxyResponse, err error) {
	task, err := esync.NewTask(ctx, req.ProxyEngineRequest.Address, req.ProxyEngineRequest.VolumeName, req.ProxyEngineRequest.EngineName)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create task").Error())
	}

	recv, err := task.CreateBackup(
		req.BackupName,
		req.SnapshotName,
		req.BackupTarget,
		req.BackingImageName,
		req.BackingImageChecksum,
		req.CompressionMethod,
		int(req.ConcurrentLimit),
		req.StorageClassName,
		labels,
		credential,
		req.Parameters,
	)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create backup").Error())
	}

	return &rpc.EngineSnapshotBackupProxyResponse{
		BackupId:      recv.BackupID,
		Replica:       recv.ReplicaAddress,
		IsIncremental: recv.IsIncremental,
	}, nil
}

func (ops V2DataEngineProxyOps) SnapshotBackup(ctx context.Context, req *rpc.EngineSnapshotBackupRequest, credential map[string]string, labels []string) (resp *rpc.EngineSnapshotBackupProxyResponse, err error) {
	c, err := getSPDKClientFromAddress(req.ProxyEngineRequest.Address, ops.spdkTLSConfig)
	if err != nil {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to get SPDK client from engine address %v: %v", req.ProxyEngineRequest.Address, err)
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"serviceURL": req.ProxyEngineRequest.Address,
				"engineName": req.ProxyEngineRequest.EngineName,
				"volumeName": req.ProxyEngineRequest.VolumeName,
				"dataEngine": req.ProxyEngineRequest.DataEngine,
			}).WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	snapshotName := req.SnapshotName
	if snapshotName == "" {
		snapshotName = util.UUID()
	}

	recv, err := c.EngineBackupCreate(&spdkclient.BackupCreateRequest{
		BackupName:           req.BackupName,
		SnapshotName:         snapshotName,
		VolumeName:           req.ProxyEngineRequest.VolumeName,
		EngineName:           req.ProxyEngineRequest.EngineName,
		BackupTarget:         req.BackupTarget,
		StorageClassName:     req.StorageClassName,
		BackingImageName:     req.BackingImageName,
		BackingImageChecksum: req.BackingImageChecksum,
		CompressionMethod:    req.CompressionMethod,
		ConcurrentLimit:      req.ConcurrentLimit,
		Labels:               labels,
		Parameters:           req.Parameters,
		Credential:           credential,
	})
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create backup").Error())
	}

	return &rpc.EngineSnapshotBackupProxyResponse{
		BackupId:      recv.Backup,
		Replica:       recv.ReplicaAddress,
		IsIncremental: recv.IsIncremental,
	}, nil
}

func (p *Proxy) SnapshotBackupStatus(ctx context.Context, req *rpc.EngineSnapshotBackupStatusRequest) (resp *rpc.EngineSnapshotBackupStatusProxyResponse, err error) {
	log := logrus.WithFields(logrus.Fields{
		"serviceURL": req.ProxyEngineRequest.Address,
		"engineName": req.ProxyEngineRequest.EngineName,
		"volumeName": req.ProxyEngineRequest.VolumeName,
		"dataEngine": req.ProxyEngineRequest.DataEngine,
	})
	log.Tracef("Getting %v backup status from replica %v", req.BackupName, req.ReplicaAddress)

	ops, ok := p.ops[req.ProxyEngineRequest.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.ProxyEngineRequest.DataEngine)
	}
	return ops.SnapshotBackupStatus(ctx, req)
}

func (ops V1DataEngineProxyOps) SnapshotBackupStatus(ctx context.Context, req *rpc.EngineSnapshotBackupStatusRequest) (resp *rpc.EngineSnapshotBackupStatusProxyResponse, err error) {
	log := logrus.WithFields(logrus.Fields{
		"serviceURL": req.ProxyEngineRequest.Address,
		"engineName": req.ProxyEngineRequest.EngineName,
		"volumeName": req.ProxyEngineRequest.VolumeName,
		"dataEngine": req.ProxyEngineRequest.DataEngine,
	})

	c, err := eclient.NewControllerClient(req.ProxyEngineRequest.Address, req.ProxyEngineRequest.VolumeName,
		req.ProxyEngineRequest.EngineName)
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			log.WithError(closeErr).Warn("Failed to close Controller client")
		}
	}()

	replicas, err := ops.ReplicaList(ctx, req.ProxyEngineRequest)
	if err != nil {
		return nil, err
	}

	replicaAddress := req.ReplicaAddress
	if replicaAddress == "" {
		// find a replica which has the corresponding backup
		for _, r := range replicas.ReplicaList.Replicas {
			mode := etypes.GRPCReplicaModeToReplicaMode(r.Mode)
			if mode != etypes.RW {
				continue
			}

			// We don't know the replicaName here since we retrieved address from the engine, which doesn't know it.
			// Pass it anyway, since the default empty string disables validation and we may know it with a future
			// code change.
			cReplica, err := rclient.NewReplicaClient(r.Address.Address, req.ProxyEngineRequest.VolumeName,
				r.Address.InstanceName)
			if err != nil {
				log.WithError(err).Debugf("Failed to create Replica client with %v", r.Address.Address)
				continue
			}

			_, err = esync.FetchBackupStatus(cReplica, req.BackupName, r.Address.Address)
			if closeErr := cReplica.Close(); closeErr != nil {
				log.WithError(closeErr).Warn("Failed to close Replica client")
			}
			if err == nil {
				replicaAddress = r.Address.Address
				break
			}
		}
	}

	if replicaAddress == "" {
		return nil, errors.Errorf("failed to find a replica with backup %s", req.BackupName)
	}

	for _, r := range replicas.ReplicaList.Replicas {
		if r.Address.Address != replicaAddress {
			continue
		}
		mode := etypes.GRPCReplicaModeToReplicaMode(r.Mode)
		if mode != etypes.RW {
			return nil, errors.Errorf("failed to get backup %v status on unknown replica %s", req.BackupName, replicaAddress)
		}
	}

	// We may know replicaName here. If we don't, we pass an empty string, which disables validation.
	cReplica, err := rclient.NewReplicaClient(replicaAddress, req.ProxyEngineRequest.VolumeName, req.ReplicaName)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to create Replica client with %v", replicaAddress)
	}
	defer func() {
		if closeErr := cReplica.Close(); closeErr != nil {
			log.WithError(closeErr).Warn("Failed to close Replica client")
		}
	}()

	status, err := esync.FetchBackupStatus(cReplica, req.BackupName, replicaAddress)
	if err != nil {
		return nil, err
	}

	return &rpc.EngineSnapshotBackupStatusProxyResponse{
		BackupUrl:      status.BackupURL,
		Error:          status.Error,
		Progress:       int32(status.Progress),
		SnapshotName:   status.SnapshotName,
		State:          status.State,
		ReplicaAddress: replicaAddress,
	}, nil
}

func (ops V2DataEngineProxyOps) SnapshotBackupStatus(ctx context.Context, req *rpc.EngineSnapshotBackupStatusRequest) (resp *rpc.EngineSnapshotBackupStatusProxyResponse, err error) {
	c, err := getSPDKClientFromAddress(req.ProxyEngineRequest.Address, ops.spdkTLSConfig)
	if err != nil {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to get SPDK client from engine address %v: %v", req.ProxyEngineRequest.Address, err)
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"serviceURL": req.ProxyEngineRequest.Address,
				"engineName": req.ProxyEngineRequest.EngineName,
				"volumeName": req.ProxyEngineRequest.VolumeName,
				"dataEngine": req.ProxyEngineRequest.DataEngine,
			}).WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	replicaAddress := req.ReplicaAddress
	var status *spdkrpc.BackupStatusResponse
	if replicaAddress == "" {
		engine, engineErr := c.EngineGet(req.ProxyEngineRequest.EngineName)
		if engineErr != nil {
			return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to get engine %v for backup status recovery: %v", req.ProxyEngineRequest.EngineName, engineErr)
		}

		status, replicaAddress, err = getV2BackupStatusFromReplicas(c, req.BackupName, req.ProxyEngineRequest.EngineName,
			findV2BackupReplicaAddresses(engine.ReplicaModeMap, engine.ReplicaAddressMap))
		if err != nil && grpcstatus.Code(err) != grpccodes.NotFound {
			return nil, err
		}
		if replicaAddress == "" {
			logrus.WithFields(logrus.Fields{
				"backupName":     req.BackupName,
				"engineName":     req.ProxyEngineRequest.EngineName,
				"volumeName":     req.ProxyEngineRequest.VolumeName,
				"dataEngine":     req.ProxyEngineRequest.DataEngine,
				"replicaModeMap": engine.ReplicaModeMap,
			}).WithError(err).Error("Failed to find an available replica with the backup")
			return nil, errors.Errorf("failed to find a replica with backup %s", req.BackupName)
		}
	} else {
		status, err = c.EngineBackupStatus(req.BackupName, req.ProxyEngineRequest.EngineName, replicaAddress)
		if err != nil {
			return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to get backup status: %v", err)
		}
	}

	if status == nil {
		return nil, errors.Errorf(`received an empty backup status from replica address "%s"`, replicaAddress)
	}

	// Prefer the replica address returned by SPDK, falling back to the requested or probed address.
	if status.ReplicaAddress != "" {
		replicaAddress = status.ReplicaAddress
	}
	return &rpc.EngineSnapshotBackupStatusProxyResponse{
		BackupUrl:      status.BackupUrl,
		Error:          status.Error,
		Progress:       int32(status.Progress),
		SnapshotName:   status.SnapshotName,
		State:          status.State,
		ReplicaAddress: replicaAddress,
	}, nil
}

type v2BackupStatusClient interface {
	EngineBackupStatus(backupName, engineName, replicaAddress string) (*spdkrpc.BackupStatusResponse, error)
}

func getV2BackupStatusFromReplicas(c v2BackupStatusClient, backupName, engineName string,
	replicaAddresses []string) (*spdkrpc.BackupStatusResponse, string, error) {
	var firstErr error
	var notFoundErr error
	for _, replicaAddress := range replicaAddresses {
		status, err := c.EngineBackupStatus(backupName, engineName, replicaAddress)
		if err == nil {
			if status != nil {
				return status, replicaAddress, nil
			}
			err = errors.Errorf("received an empty backup status from replica %s", replicaAddress)
		}
		if grpcstatus.Code(err) == grpccodes.NotFound {
			notFoundErr = err
			continue
		}
		if firstErr == nil {
			firstErr = err
		}
	}

	if firstErr != nil {
		return nil, "", firstErr
	}
	return nil, "", notFoundErr
}

func findV2BackupReplicaAddresses(replicaModeMap map[string]spdktypes.Mode, replicaAddressMap map[string]string) []string {
	replicaNames := make([]string, 0, len(replicaModeMap))
	for replicaName := range replicaModeMap {
		replicaNames = append(replicaNames, replicaName)
	}
	sort.Strings(replicaNames)

	replicaAddresses := make([]string, 0, len(replicaNames))
	for _, replicaName := range replicaNames {
		if replicaModeMap[replicaName] != spdktypes.ModeRW {
			continue
		}

		if replicaAddress := replicaAddressMap[replicaName]; replicaAddress != "" {
			replicaAddresses = append(replicaAddresses, replicaAddress)
		}
	}

	return replicaAddresses
}

func (p *Proxy) BackupRestore(ctx context.Context, req *rpc.EngineBackupRestoreRequest) (resp *rpc.EngineBackupRestoreProxyResponse, err error) {
	log := logrus.WithFields(logrus.Fields{
		"serviceURL": req.ProxyEngineRequest.Address,
		"engineName": req.ProxyEngineRequest.EngineName,
		"volumeName": req.ProxyEngineRequest.VolumeName,
		"dataEngine": req.ProxyEngineRequest.DataEngine,
	})
	log.Infof("Restoring backup %v to %v", req.Url, req.VolumeName)

	if err := setEnv(req.Envs); err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to set envs").Error())
	}

	credential, err := butil.GetBackupCredential(req.Target)
	if err != nil {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "failed to get backup credential: %v", err)
	}

	credential = withRequestScopedBackupEnv(credential, req.Envs)

	resp = &rpc.EngineBackupRestoreProxyResponse{
		TaskError: []byte{},
	}

	ops, ok := p.ops[req.ProxyEngineRequest.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.ProxyEngineRequest.DataEngine)
	}
	err = ops.BackupRestore(ctx, req, credential)
	if err != nil {
		errInfo, jsonErr := json.Marshal(err)
		if jsonErr != nil {
			log.WithError(jsonErr).Debugf("Cannot marshal err [%v] to json", err)
		}
		// If the error is not `TaskError`, the marshaled result is an empty json string.
		if string(errInfo) != "{}" {
			resp.TaskError = errInfo
		} else {
			resp.TaskError = []byte(err.Error())
		}
	}

	return resp, nil
}

func (ops V1DataEngineProxyOps) BackupRestore(ctx context.Context, req *rpc.EngineBackupRestoreRequest, credential map[string]string) error {
	task, err := esync.NewTask(ctx, req.ProxyEngineRequest.Address, req.ProxyEngineRequest.VolumeName,
		req.ProxyEngineRequest.EngineName)
	if err != nil {
		return err
	}
	return task.RestoreBackup(req.Url, credential, int(req.ConcurrentLimit), req.NeedCorrectEncryptedVolumeSize)
}

func (ops V2DataEngineProxyOps) BackupRestore(ctx context.Context, req *rpc.EngineBackupRestoreRequest, credential map[string]string) error {
	c, err := getSPDKClientFromAddress(req.ProxyEngineRequest.Address, ops.spdkTLSConfig)
	if err != nil {
		return grpcstatus.Errorf(grpccodes.Internal, "failed to get SPDK client from engine address %v: %v", req.ProxyEngineRequest.Address, err)
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"serviceURL": req.ProxyEngineRequest.Address,
				"engineName": req.ProxyEngineRequest.EngineName,
				"volumeName": req.ProxyEngineRequest.VolumeName,
				"dataEngine": req.ProxyEngineRequest.DataEngine,
			}).WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	return c.EngineBackupRestore(&spdkclient.BackupRestoreRequest{
		BackupUrl:       req.Url,
		EngineName:      req.ProxyEngineRequest.EngineName,
		Credential:      credential,
		ConcurrentLimit: req.ConcurrentLimit,
	})
}

func (p *Proxy) BackupRestoreStatus(ctx context.Context, req *rpc.ProxyEngineRequest) (resp *rpc.EngineBackupRestoreStatusProxyResponse, err error) {
	log := logrus.WithFields(logrus.Fields{
		"serviceURL": req.Address,
		"engineName": req.EngineName,
		"volumeName": req.VolumeName,
		"dataEngine": req.DataEngine,
	})
	log.Trace("Getting backup restore status")

	ops, ok := p.ops[req.DataEngine]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "unsupported data engine %v", req.DataEngine)
	}
	return ops.BackupRestoreStatus(ctx, req)
}

func (ops V1DataEngineProxyOps) BackupRestoreStatus(ctx context.Context, req *rpc.ProxyEngineRequest) (resp *rpc.EngineBackupRestoreStatusProxyResponse, err error) {
	task, err := esync.NewTask(ctx, req.Address, req.VolumeName, req.EngineName)
	if err != nil {
		return nil, err
	}

	recv, err := task.RestoreStatus()
	if err != nil {
		return nil, err
	}

	resp = &rpc.EngineBackupRestoreStatusProxyResponse{
		Status: map[string]*rpc.EngineBackupRestoreStatus{},
	}
	for k, v := range recv {
		resp.Status[k] = &rpc.EngineBackupRestoreStatus{
			IsRestoring:            v.IsRestoring,
			LastRestored:           v.LastRestored,
			CurrentRestoringBackup: v.CurrentRestoringBackup,
			Progress:               int32(v.Progress),
			Error:                  v.Error,
			Filename:               v.Filename,
			State:                  v.State,
			BackupUrl:              v.BackupURL,
		}
	}

	return resp, nil
}

func (ops V2DataEngineProxyOps) BackupRestoreStatus(ctx context.Context, req *rpc.ProxyEngineRequest) (resp *rpc.EngineBackupRestoreStatusProxyResponse, err error) {
	c, err := getSPDKClientFromAddress(req.Address, ops.spdkTLSConfig)
	if err != nil {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to get SPDK client from engine address %v: %v", req.Address, err)
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithFields(logrus.Fields{
				"serviceURL": req.Address,
				"engineName": req.EngineName,
				"volumeName": req.VolumeName,
				"dataEngine": req.DataEngine,
			}).WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	recv, err := c.EngineRestoreStatus(req.EngineName)
	if err != nil {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to get restore status: %v", err)
	}

	return convertRestoreStatusToProxyResponse(recv), nil
}

// convertRestoreStatusToProxyResponse converts the SPDK restore status into
// the proxy gRPC response. Beyond field copying it prefixes replica addresses
// with "tcp://" and maps DestFileName to Filename.
func convertRestoreStatusToProxyResponse(spdkResp *spdkrpc.RestoreStatusResponse) *rpc.EngineBackupRestoreStatusProxyResponse {
	resp := &rpc.EngineBackupRestoreStatusProxyResponse{
		Status:      map[string]*rpc.EngineBackupRestoreStatus{},
		EngineError: spdkResp.EngineError,
	}
	for address, status := range spdkResp.Status {
		replicaURL := "tcp://" + address
		resp.Status[replicaURL] = &rpc.EngineBackupRestoreStatus{
			IsRestoring:            status.IsRestoring,
			LastRestored:           status.LastRestored,
			CurrentRestoringBackup: status.CurrentRestoringBackup,
			Progress:               int32(status.Progress),
			Error:                  status.Error,
			State:                  status.State,
			BackupUrl:              status.BackupUrl,
			Filename:               status.DestFileName,
		}
	}
	return resp
}

// setEnv exports caller-supplied KEY=VALUE entries into the process
// environment so that github.com/longhorn/backupstore helpers (which consume
// credentials through os.Getenv) can observe them.
//
// Keys are first validated against backupEnvAllowlist. Any unknown key -
// including LD_PRELOAD, LD_LIBRARY_PATH, LD_AUDIT, PATH, and similar loader
// variables - causes the whole request to be rejected before any os.Setenv
// call is made, so partially-applied state cannot leak. See
// GHSA-wgh7-5vxp-4qr4.
func setEnv(envs []string) error {
	if err := validateBackupEnv(envs); err != nil {
		return err
	}
	for _, env := range envs {
		key, value, ok := strings.Cut(env, "=")
		if !ok {
			return fmt.Errorf("invalid environment entry %q: expected KEY=VALUE", env)
		}
		if _, scoped := requestScopedBackupEnv[key]; scoped {
			continue
		}
		if err := os.Setenv(key, value); err != nil {
			return err
		}
	}
	return nil
}

// withRequestScopedBackupEnv returns a copy of credential with the request-scoped entries of
// envs added. It works for every backup target type, including NFS, whose env-derived
// credential is nil. envs must already have passed validateBackupEnv.
func withRequestScopedBackupEnv(credential map[string]string, envs []string) map[string]string {
	merged := make(map[string]string, len(credential)+len(requestScopedBackupEnv))
	for k, v := range credential {
		merged[k] = v
	}
	for _, env := range envs {
		key, value, ok := strings.Cut(env, "=")
		if !ok {
			continue
		}
		if _, scoped := requestScopedBackupEnv[key]; scoped {
			merged[key] = value
		}
	}
	return merged
}

func getLabels(labels map[string]string) []string {
	kvs := []string{}
	for k, v := range labels {
		kvs = append(kvs, fmt.Sprintf("%s=%s", k, v))
	}
	return kvs
}
