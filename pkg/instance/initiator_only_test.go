package instance

import (
	"context"
	"testing"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	rpc "github.com/longhorn/types/pkg/generated/imrpc"

	"github.com/longhorn/longhorn-instance-manager/pkg/types"
)

func TestNewServerInitiatorOnlyRunsEngineFrontendsOnly(t *testing.T) {
	spdkServiceAddress := "localhost:8504"
	server, err := NewServer(context.Background(), t.TempDir(), "localhost:8500", spdkServiceAddress, nil, true, true, false)
	if err != nil {
		t.Fatalf("NewServer should succeed, but got error: %v", err)
	}

	ops, ok := server.ops[rpc.DataEngine_DATA_ENGINE_V2].(V2InitiatorOnlyInstanceOps)
	if !ok {
		t.Fatalf("ops[DATA_ENGINE_V2] should be V2InitiatorOnlyInstanceOps, got %T", server.ops[rpc.DataEngine_DATA_ENGINE_V2])
	}
	if ops.spdkServiceAddress != spdkServiceAddress {
		t.Errorf("V2 ops spdkServiceAddress = %q, want %q", ops.spdkServiceAddress, spdkServiceAddress)
	}
	if _, ok := server.ops[rpc.DataEngine_DATA_ENGINE_V1].(V1DataEngineInstanceOps); !ok {
		t.Errorf("ops[DATA_ENGINE_V1] should stay V1DataEngineInstanceOps, got %T", server.ops[rpc.DataEngine_DATA_ENGINE_V1])
	}
}

func TestV2DataEngineInstanceOpsOfServer(t *testing.T) {
	spdkServiceAddress := "localhost:8504"
	for _, initiatorOnly := range []bool{false, true} {
		server, err := NewServer(context.Background(), t.TempDir(), "localhost:8500", spdkServiceAddress, nil, true, initiatorOnly, false)
		if err != nil {
			t.Fatalf("NewServer(initiatorOnly=%v) should succeed, but got error: %v", initiatorOnly, err)
		}
		// InstanceWatch creates its SPDK client from these operations, so they must be found in both modes.
		if ops := server.v2DataEngineInstanceOps(); ops.spdkServiceAddress != spdkServiceAddress {
			t.Errorf("initiatorOnly=%v: v2 ops spdkServiceAddress = %q, want %q", initiatorOnly, ops.spdkServiceAddress, spdkServiceAddress)
		}
	}
}

func TestV2InitiatorOnlyInstanceOpsRejectsTargets(t *testing.T) {
	ops := V2InitiatorOnlyInstanceOps{}

	for _, instanceType := range []string{types.InstanceTypeEngine, types.InstanceTypeReplica, types.InstanceTypeShard, types.InstanceTypeShardGroup} {
		calls := map[string]func() error{
			"create": func() error {
				_, err := ops.InstanceCreate(&rpc.InstanceCreateRequest{Spec: &rpc.InstanceSpec{Name: "i", Type: instanceType}})
				return err
			},
			"delete": func() error {
				_, err := ops.InstanceDelete(&rpc.InstanceDeleteRequest{Name: "i", Type: instanceType})
				return err
			},
			"get": func() error {
				_, err := ops.InstanceGet(&rpc.InstanceGetRequest{Name: "i", Type: instanceType})
				return err
			},
			"suspend": func() error {
				_, err := ops.InstanceSuspend(&rpc.InstanceSuspendRequest{Name: "i", Type: instanceType})
				return err
			},
			"resume": func() error {
				_, err := ops.InstanceResume(&rpc.InstanceResumeRequest{Name: "i", Type: instanceType})
				return err
			},
			"switchover": func() error {
				_, err := ops.InstanceSwitchOverTarget(&rpc.InstanceSwitchOverTargetRequest{Name: "i", Type: instanceType})
				return err
			},
			"delete target": func() error {
				_, err := ops.InstanceDeleteTarget(&rpc.InstanceDeleteTargetRequest{Name: "i", Type: instanceType})
				return err
			},
		}
		for name, call := range calls {
			if code := grpcstatus.Code(call()); code != grpccodes.FailedPrecondition {
				t.Errorf("%v of instance type %v: got code %v, want %v", name, instanceType, code, grpccodes.FailedPrecondition)
			}
		}
	}
}

func TestV2InitiatorOnlyInstanceOpsAcceptsDataEngineLogSettings(t *testing.T) {
	ops := V2InitiatorOnlyInstanceOps{}

	if _, err := ops.LogSetLevel(context.Background(), &rpc.LogSetLevelRequest{Level: "debug"}); err != nil {
		t.Errorf("LogSetLevel should succeed without spdk_tgt, got %v", err)
	}
	if _, err := ops.LogSetFlags(context.Background(), &rpc.LogSetFlagsRequest{Flags: "all"}); err != nil {
		t.Errorf("LogSetFlags should succeed without spdk_tgt, got %v", err)
	}
	resp, err := ops.LogGetFlags(context.Background(), &rpc.LogGetFlagsRequest{})
	if err != nil || resp.Flags != "" {
		t.Errorf("LogGetFlags should return no flags, got %v, %v", resp, err)
	}
}
