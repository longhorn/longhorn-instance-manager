package spdk

import (
	"context"

	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/longhorn/types/pkg/generated/spdkrpc"
)

// Service returns the gRPC service to register for the server. On an initiator-only server, the RPCs
// that need spdk_tgt return Unimplemented.
func (s *Server) Service() spdkrpc.SPDKServiceServer {
	if s.initiatorOnly {
		return &frontendService{server: s}
	}
	return s
}

type frontendService struct {
	spdkrpc.UnimplementedSPDKServiceServer

	server *Server
}

func (f *frontendService) VersionDetailGet(ctx context.Context, req *emptypb.Empty) (*spdkrpc.VersionDetailGetReply, error) {
	return f.server.VersionDetailGet(ctx, req)
}

func (f *frontendService) EngineFrontendCreate(ctx context.Context, req *spdkrpc.EngineFrontendCreateRequest) (*spdkrpc.EngineFrontend, error) {
	return f.server.EngineFrontendCreate(ctx, req)
}

func (f *frontendService) EngineFrontendDelete(ctx context.Context, req *spdkrpc.EngineFrontendDeleteRequest) (*emptypb.Empty, error) {
	return f.server.EngineFrontendDelete(ctx, req)
}

func (f *frontendService) EngineFrontendGet(ctx context.Context, req *spdkrpc.EngineFrontendGetRequest) (*spdkrpc.EngineFrontend, error) {
	return f.server.EngineFrontendGet(ctx, req)
}

func (f *frontendService) EngineFrontendList(ctx context.Context, req *emptypb.Empty) (*spdkrpc.EngineFrontendListResponse, error) {
	return f.server.EngineFrontendList(ctx, req)
}

func (f *frontendService) EngineFrontendWatch(req *emptypb.Empty, srv spdkrpc.SPDKService_EngineFrontendWatchServer) error {
	return f.server.EngineFrontendWatch(req, srv)
}

func (f *frontendService) EngineFrontendSuspend(ctx context.Context, req *spdkrpc.EngineFrontendSuspendRequest) (*emptypb.Empty, error) {
	return f.server.EngineFrontendSuspend(ctx, req)
}

func (f *frontendService) EngineFrontendResume(ctx context.Context, req *spdkrpc.EngineFrontendResumeRequest) (*emptypb.Empty, error) {
	return f.server.EngineFrontendResume(ctx, req)
}

func (f *frontendService) EngineFrontendExpand(ctx context.Context, req *spdkrpc.EngineFrontendExpandRequest) (*emptypb.Empty, error) {
	return f.server.EngineFrontendExpand(ctx, req)
}

func (f *frontendService) EngineFrontendSnapshotCreate(ctx context.Context, req *spdkrpc.SnapshotRequest) (*spdkrpc.SnapshotResponse, error) {
	return f.server.EngineFrontendSnapshotCreate(ctx, req)
}

func (f *frontendService) EngineFrontendSnapshotDelete(ctx context.Context, req *spdkrpc.SnapshotRequest) (*emptypb.Empty, error) {
	return f.server.EngineFrontendSnapshotDelete(ctx, req)
}

func (f *frontendService) EngineFrontendSnapshotRevert(ctx context.Context, req *spdkrpc.SnapshotRequest) (*emptypb.Empty, error) {
	return f.server.EngineFrontendSnapshotRevert(ctx, req)
}

func (f *frontendService) EngineFrontendSnapshotPurge(ctx context.Context, req *spdkrpc.SnapshotRequest) (*emptypb.Empty, error) {
	return f.server.EngineFrontendSnapshotPurge(ctx, req)
}

func (f *frontendService) EngineFrontendReplicaAdd(ctx context.Context, req *spdkrpc.EngineFrontendReplicaAddRequest) (*emptypb.Empty, error) {
	return f.server.EngineFrontendReplicaAdd(ctx, req)
}

func (f *frontendService) EngineFrontendSwitchOver(ctx context.Context, req *spdkrpc.EngineFrontendSwitchOverRequest) (*emptypb.Empty, error) {
	return f.server.EngineFrontendSwitchOver(ctx, req)
}
