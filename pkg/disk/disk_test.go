package disk

import (
	"context"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	spdkclient "github.com/longhorn/longhorn-spdk-engine/pkg/client"
	rpc "github.com/longhorn/types/pkg/generated/imrpc"
	spdkrpc "github.com/longhorn/types/pkg/generated/spdkrpc"
)

const (
	testLvsUUIDA = "lvs-uuid-a"
	testLvsUUIDB = "lvs-uuid-b"
	testLvsUUIDC = "lvs-uuid-c"
)

var (
	replicaOnA = &spdkrpc.Replica{Name: "r-1", LvsName: "disk-an1", LvsUuid: testLvsUUIDA}
	replicaOnB = &spdkrpc.Replica{Name: "r-2", LvsName: "disk-bn1", LvsUuid: testLvsUUIDB}
)

type fakeSPDKServer struct {
	spdkrpc.UnimplementedSPDKServiceServer

	replicas       map[string]*spdkrpc.Replica
	replicaListErr error
	replicaGetErr  error

	mu          sync.Mutex
	listCalls   int
	deleteCalls []string
}

func (s *fakeSPDKServer) ReplicaList(context.Context, *emptypb.Empty) (*spdkrpc.ReplicaListResponse, error) {
	s.mu.Lock()
	s.listCalls++
	s.mu.Unlock()
	if s.replicaListErr != nil {
		return nil, s.replicaListErr
	}
	return &spdkrpc.ReplicaListResponse{Replicas: s.replicas}, nil
}

func (s *fakeSPDKServer) ReplicaGet(_ context.Context, req *spdkrpc.ReplicaGetRequest) (*spdkrpc.Replica, error) {
	if s.replicaGetErr != nil {
		return nil, s.replicaGetErr
	}
	r, ok := s.replicas[req.Name]
	if !ok {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find replica %v", req.Name)
	}
	return r, nil
}

func (s *fakeSPDKServer) ReplicaDelete(_ context.Context, req *spdkrpc.ReplicaDeleteRequest) (*emptypb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleteCalls = append(s.deleteCalls, req.Name)
	if !req.CleanupRequired {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "unexpected delete of replica %v without cleanup", req.Name)
	}
	return &emptypb.Empty{}, nil
}

// startFakeSPDKServer serves srv on a loopback port and returns a real SPDK client of it.
func startFakeSPDKServer(t *testing.T, srv spdkrpc.SPDKServiceServer) *spdkclient.SPDKClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := grpc.NewServer()
	spdkrpc.RegisterSPDKServiceServer(s, srv)
	serveErr := make(chan error, 1)
	go func() { serveErr <- s.Serve(lis) }()
	t.Cleanup(func() {
		s.Stop()
		// Serve returns ErrServerStopped when Stop runs before it starts, which happens in a test case that makes no SPDK call.
		if err := <-serveErr; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve: %v", err)
		}
	})

	client, err := spdkclient.NewSPDKClient(lis.Addr().String())
	if err != nil {
		t.Fatalf("create SPDK client: %v", err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close SPDK client: %v", err)
		}
	})
	return client
}

func TestBlockDiskOpsDiskReplicaInstanceDelete(t *testing.T) {
	tests := []struct {
		name          string
		replicaName   string
		diskUUID      string
		replicaGetErr error
		wantCode      grpccodes.Code
		wantDeletes   []string
	}{
		{
			name:        "replica on the requested disk is deleted",
			replicaName: "r-1",
			diskUUID:    testLvsUUIDA,
			wantCode:    grpccodes.OK,
			wantDeletes: []string{"r-1"},
		},
		{
			name:        "replica on another disk is kept",
			replicaName: "r-1",
			diskUUID:    testLvsUUIDB,
			wantCode:    grpccodes.NotFound,
		},
		{
			// The SPDK client wraps the NotFound error of the server. The replica is gone, so the delete succeeds.
			name:        "unknown replica",
			replicaName: "r-unknown",
			diskUUID:    testLvsUUIDA,
			wantCode:    grpccodes.OK,
		},
		{
			name:          "failed replica lookup",
			replicaName:   "r-1",
			diskUUID:      testLvsUUIDA,
			replicaGetErr: grpcstatus.Error(grpccodes.Unavailable, "connection refused"),
			wantCode:      grpccodes.Internal,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := &fakeSPDKServer{
				replicas:      map[string]*spdkrpc.Replica{replicaOnA.Name: replicaOnA},
				replicaGetErr: tt.replicaGetErr,
			}
			ops := BlockDiskOps{spdkClient: startFakeSPDKServer(t, srv)}

			_, err := ops.DiskReplicaInstanceDelete(&rpc.DiskReplicaInstanceDeleteRequest{
				DiskName:            "disk",
				DiskUuid:            tt.diskUUID,
				ReplciaInstanceName: tt.replicaName,
			})

			if code := grpcstatus.Code(err); code != tt.wantCode {
				t.Fatalf("got code %v (%v), want %v", code, err, tt.wantCode)
			}
			// longhorn-manager treats a delete error as complete only when its text has "cannot find".
			if tt.wantCode == grpccodes.NotFound && !strings.Contains(err.Error(), "cannot find") {
				t.Errorf("NotFound error %q does not contain \"cannot find\"", err)
			}
			srv.mu.Lock()
			defer srv.mu.Unlock()
			if !slices.Equal(srv.deleteCalls, tt.wantDeletes) {
				t.Errorf("got SPDK replica deletes %v, want %v", srv.deleteCalls, tt.wantDeletes)
			}
		})
	}
}

func TestServerDiskReplicaInstanceList(t *testing.T) {
	tests := []struct {
		name           string
		diskUUID       string
		replicaListErr error
		wantCode       grpccodes.Code
		wantReplicas   []string
		wantListCalls  int
	}{
		{
			name:     "empty disk UUID is rejected",
			diskUUID: "",
			wantCode: grpccodes.InvalidArgument,
		},
		{
			name:          "only the replica on disk A is listed",
			diskUUID:      testLvsUUIDA,
			wantCode:      grpccodes.OK,
			wantReplicas:  []string{"r-1"},
			wantListCalls: 1,
		},
		{
			name:          "only the replica on disk B is listed",
			diskUUID:      testLvsUUIDB,
			wantCode:      grpccodes.OK,
			wantReplicas:  []string{"r-2"},
			wantListCalls: 1,
		},
		{
			name:          "disk with no replica",
			diskUUID:      testLvsUUIDC,
			wantCode:      grpccodes.OK,
			wantListCalls: 1,
		},
		{
			name:           "failed replica list",
			diskUUID:       testLvsUUIDA,
			replicaListErr: grpcstatus.Error(grpccodes.Unavailable, "connection refused"),
			wantCode:       grpccodes.Internal,
			wantListCalls:  1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := &fakeSPDKServer{
				replicas:       map[string]*spdkrpc.Replica{replicaOnA.Name: replicaOnA, replicaOnB.Name: replicaOnB},
				replicaListErr: tt.replicaListErr,
			}
			s := &Server{ops: map[rpc.DiskType]DiskOps{rpc.DiskType_block: BlockDiskOps{spdkClient: startFakeSPDKServer(t, srv)}}}

			resp, err := s.DiskReplicaInstanceList(context.Background(), &rpc.DiskReplicaInstanceListRequest{
				DiskType: rpc.DiskType_block,
				DiskName: "disk",
				DiskUuid: tt.diskUUID,
			})

			if code := grpcstatus.Code(err); code != tt.wantCode {
				t.Fatalf("got code %v (%v), want %v", code, err, tt.wantCode)
			}
			srv.mu.Lock()
			listCalls := srv.listCalls
			srv.mu.Unlock()
			if listCalls != tt.wantListCalls {
				t.Errorf("got %d SPDK replica list calls, want %d", listCalls, tt.wantListCalls)
			}
			if err != nil {
				return
			}
			got := slices.Collect(maps.Keys(resp.ReplicaInstances))
			if !slices.Equal(got, tt.wantReplicas) {
				t.Errorf("got replicas %v, want %v", got, tt.wantReplicas)
			}
		})
	}
}

func TestNewServerWithoutSPDKTargetHasNoBlockDisk(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv, err := NewServer(ctx, false, "localhost:8504", nil, false)
	if err != nil {
		t.Fatalf("NewServer should succeed without spdk_tgt, got %v", err)
	}

	_, err = srv.DiskGet(ctx, &rpc.DiskGetRequest{DiskType: rpc.DiskType_block, DiskName: "block-disk", DiskPath: "/dev/vdb"})
	if code := grpcstatus.Code(err); code != grpccodes.FailedPrecondition {
		t.Errorf("DiskGet of a block disk: got code %v (%v), want %v", code, err, grpccodes.FailedPrecondition)
	}
	_, err = srv.DiskCreate(ctx, &rpc.DiskCreateRequest{DiskType: rpc.DiskType_block, DiskName: "block-disk", DiskPath: "/dev/vdb"})
	if code := grpcstatus.Code(err); code != grpccodes.FailedPrecondition {
		t.Errorf("DiskCreate of a block disk: got code %v (%v), want %v", code, err, grpccodes.FailedPrecondition)
	}

	_, err = srv.DiskReplicaInstanceList(ctx, &rpc.DiskReplicaInstanceListRequest{DiskType: rpc.DiskType_block, DiskName: "block-disk"})
	if code := grpcstatus.Code(err); code != grpccodes.FailedPrecondition {
		t.Errorf("DiskReplicaInstanceList of a block disk: got code %v (%v), want %v", code, err, grpccodes.FailedPrecondition)
	}
}
