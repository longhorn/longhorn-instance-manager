package instance

import (
	"context"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/emptypb"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	rpc "github.com/longhorn/types/pkg/generated/imrpc"

	"github.com/longhorn/longhorn-instance-manager/pkg/types"
)

// V2InitiatorOnlyInstanceOps accepts engine frontends only: every other v2 instance type needs
// spdk_tgt, which an initiator-only instance manager does not run.
type V2InitiatorOnlyInstanceOps struct {
	V2DataEngineInstanceOps
}

func (s *Server) v2DataEngineInstanceOps() V2DataEngineInstanceOps {
	switch ops := s.ops[rpc.DataEngine_DATA_ENGINE_V2].(type) {
	case V2InitiatorOnlyInstanceOps:
		return ops.V2DataEngineInstanceOps
	case V2DataEngineInstanceOps:
		return ops
	}
	return V2DataEngineInstanceOps{}
}

func checkInitiatorOnlyInstanceType(instanceType string) error {
	if instanceType == types.InstanceTypeEngineFrontend {
		return nil
	}
	return grpcstatus.Errorf(grpccodes.FailedPrecondition,
		"instance type %v is not supported by an initiator-only instance manager, which runs engine frontends only", instanceType)
}

func (ops V2InitiatorOnlyInstanceOps) InstanceCreate(req *rpc.InstanceCreateRequest) (*rpc.InstanceResponse, error) {
	if err := checkInitiatorOnlyInstanceType(req.Spec.Type); err != nil {
		return nil, err
	}
	return ops.V2DataEngineInstanceOps.InstanceCreate(req)
}

func (ops V2InitiatorOnlyInstanceOps) InstanceDelete(req *rpc.InstanceDeleteRequest) (*rpc.InstanceResponse, error) {
	if err := checkInitiatorOnlyInstanceType(req.Type); err != nil {
		return nil, err
	}
	return ops.V2DataEngineInstanceOps.InstanceDelete(req)
}

func (ops V2InitiatorOnlyInstanceOps) InstanceGet(req *rpc.InstanceGetRequest) (*rpc.InstanceResponse, error) {
	if err := checkInitiatorOnlyInstanceType(req.Type); err != nil {
		return nil, err
	}
	return ops.V2DataEngineInstanceOps.InstanceGet(req)
}

func (ops V2InitiatorOnlyInstanceOps) InstanceSuspend(req *rpc.InstanceSuspendRequest) (*emptypb.Empty, error) {
	if err := checkInitiatorOnlyInstanceType(req.Type); err != nil {
		return nil, err
	}
	return ops.V2DataEngineInstanceOps.InstanceSuspend(req)
}

func (ops V2InitiatorOnlyInstanceOps) InstanceResume(req *rpc.InstanceResumeRequest) (*emptypb.Empty, error) {
	if err := checkInitiatorOnlyInstanceType(req.Type); err != nil {
		return nil, err
	}
	return ops.V2DataEngineInstanceOps.InstanceResume(req)
}

func (ops V2InitiatorOnlyInstanceOps) InstanceSwitchOverTarget(req *rpc.InstanceSwitchOverTargetRequest) (*emptypb.Empty, error) {
	if err := checkInitiatorOnlyInstanceType(req.Type); err != nil {
		return nil, err
	}
	return ops.V2DataEngineInstanceOps.InstanceSwitchOverTarget(req)
}

func (ops V2InitiatorOnlyInstanceOps) InstanceDeleteTarget(req *rpc.InstanceDeleteTargetRequest) (*emptypb.Empty, error) {
	if err := checkInitiatorOnlyInstanceType(req.Type); err != nil {
		return nil, err
	}
	return ops.V2DataEngineInstanceOps.InstanceDeleteTarget(req)
}

func (ops V2InitiatorOnlyInstanceOps) InstanceList(instances map[string]*rpc.InstanceResponse) error {
	c, err := ops.newSPDKClient()
	if err != nil {
		return grpcstatus.Error(grpccodes.Internal, errors.Wrapf(err, "failed to create SPDK client").Error())
	}
	defer func() {
		if closeErr := c.Close(); closeErr != nil {
			logrus.WithError(closeErr).Warn("Failed to close SPDK client")
		}
	}()

	engineFrontends, err := c.EngineFrontendList()
	if err != nil {
		return err
	}
	for _, engineFrontend := range engineFrontends {
		instances[engineFrontend.Name] = engineFrontendResponseToInstanceResponse(engineFrontend)
	}
	return nil
}

// LogSetLevel changes nothing: the level applies to spdk_tgt, which is not running.
func (ops V2InitiatorOnlyInstanceOps) LogSetLevel(ctx context.Context, req *rpc.LogSetLevelRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

// LogSetFlags changes nothing, like LogSetLevel.
func (ops V2InitiatorOnlyInstanceOps) LogSetFlags(ctx context.Context, req *rpc.LogSetFlagsRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (ops V2InitiatorOnlyInstanceOps) LogGetFlags(ctx context.Context, req *rpc.LogGetFlagsRequest) (*rpc.LogGetFlagsResponse, error) {
	return &rpc.LogGetFlagsResponse{}, nil
}
