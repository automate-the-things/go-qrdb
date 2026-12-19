// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package unix

import (
	"context"
	"errors"
	"net"
	"testing"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// tenantRegStub records the registration requests the transport sends and
// answers them, or fails them with err.
type tenantRegStub struct {
	pb.UnimplementedQRDBServiceServer
	err      error
	setReq   *pb.TenantSetRegistrationRequest
	getReq   *pb.TenantGetRegistrationRequest
	catalog  []*pb.OwnPermission
	skipped  []*pb.RebalanceSkippedMove
	planSeen bool
}

func (s *tenantRegStub) TenantSetRegistration(_ context.Context, req *pb.TenantSetRegistrationRequest) (*pb.TenantRegistrationResponse, error) {
	s.setReq = req
	if s.err != nil {
		return nil, s.err
	}
	return &pb.TenantRegistrationResponse{TenantId: req.GetId(), Mode: req.GetMode(), Effective: req.GetMode()}, nil
}

func (s *tenantRegStub) TenantGetRegistration(_ context.Context, req *pb.TenantGetRegistrationRequest) (*pb.TenantRegistrationResponse, error) {
	s.getReq = req
	if s.err != nil {
		return nil, s.err
	}
	return &pb.TenantRegistrationResponse{TenantId: req.GetId(), Mode: "inherit", Effective: "invite_only"}, nil
}

func (s *tenantRegStub) ListPermissionCatalog(context.Context, *emptypb.Empty) (*pb.ListPermissionCatalogResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &pb.ListPermissionCatalogResponse{Permissions: s.catalog}, nil
}

func startTenantRegStub(t *testing.T, s *tenantRegStub) *Transport {
	t.Helper()
	gs := googlegrpc.NewServer()
	pb.RegisterQRDBServiceServer(gs, s)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = gs.Serve(lis) }()
	conn, err := googlegrpc.NewClient(lis.Addr().String(), googlegrpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		gs.Stop()
	})
	return &Transport{config: &transport.Config{Address: lis.Addr().String()}, conn: conn, client: pb.NewQRDBServiceClient(conn)}
}

func TestUnixTenantRegistration_SetSendsModeAndDecodes(t *testing.T) {
	stub := &tenantRegStub{}
	tr := startTenantRegStub(t, stub)
	got, err := tr.SetTenantRegistration(context.Background(), &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "open"})
	if err != nil {
		t.Fatalf("SetTenantRegistration: %v", err)
	}
	if stub.setReq.GetId() != "acme" || stub.setReq.GetMode() != "open" {
		t.Fatalf("request = %+v, want id=acme mode=open", stub.setReq)
	}
	want := transport.TenantRegistration{TenantID: "acme", Mode: "open", Effective: "open"}
	if *got != want {
		t.Fatalf("SetTenantRegistration = %+v, want %+v", *got, want)
	}
}

func TestUnixTenantRegistration_SetNilRequestNeverSent(t *testing.T) {
	stub := &tenantRegStub{}
	tr := startTenantRegStub(t, stub)
	_, err := tr.SetTenantRegistration(context.Background(), nil)
	var nre *transport.NilRequestError
	if !errors.As(err, &nre) {
		t.Fatalf("SetTenantRegistration(nil) = %T %v, want *transport.NilRequestError", err, err)
	}
	if stub.setReq != nil {
		t.Fatal("a nil request reached the server")
	}
}

func TestUnixTenantRegistration_GetSendsIDAndDecodes(t *testing.T) {
	stub := &tenantRegStub{}
	tr := startTenantRegStub(t, stub)
	got, err := tr.GetTenantRegistration(context.Background(), "acme")
	if err != nil {
		t.Fatalf("GetTenantRegistration: %v", err)
	}
	if stub.getReq.GetId() != "acme" {
		t.Fatalf("request id = %q, want acme", stub.getReq.GetId())
	}
	want := transport.TenantRegistration{TenantID: "acme", Mode: "inherit", Effective: "invite_only"}
	if *got != want {
		t.Fatalf("GetTenantRegistration = %+v, want %+v", *got, want)
	}
}

func TestUnixTenantRegistration_ServerErrors(t *testing.T) {
	tr := startTenantRegStub(t, &tenantRegStub{err: status.Error(codes.PermissionDenied, "denied")})
	ctx := context.Background()
	if _, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "open"}); err == nil {
		t.Fatal("SetTenantRegistration: want the server's error")
	}
	if _, err := tr.GetTenantRegistration(ctx, "acme"); err == nil {
		t.Fatal("GetTenantRegistration: want the server's error")
	}
	if _, err := tr.PermissionClient().List(ctx); err == nil {
		t.Fatal("PermissionClient().List: want the server's error")
	}
}

func TestUnixTenantRow_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	ctx := context.Background()
	var ce *transport.ClosedError
	if _, err := tr.GetClusterIsolationPolicy(ctx); !errors.As(err, &ce) {
		t.Errorf("GetClusterIsolationPolicy: %v", err)
	}
	if _, err := tr.SetClusterIsolationPolicy(ctx, "strict"); !errors.As(err, &ce) {
		t.Errorf("SetClusterIsolationPolicy: %v", err)
	}
	if _, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{}); !errors.As(err, &ce) {
		t.Errorf("SetTenantRegistration: %v", err)
	}
	if _, err := tr.GetTenantRegistration(ctx, "acme"); !errors.As(err, &ce) {
		t.Errorf("GetTenantRegistration: %v", err)
	}
	if _, err := tr.PermissionClient().List(ctx); !errors.As(err, &ce) {
		t.Errorf("PermissionClient().List: %v", err)
	}
}

func TestUnixPermissionCatalog_Decodes(t *testing.T) {
	tr := startTenantRegStub(t, &tenantRegStub{catalog: []*pb.OwnPermission{{Name: "kv:get", Resource: "kv", Action: "get", Scope: "self"}}})
	got, err := tr.PermissionClient().List(context.Background())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	want := transport.PermissionInfo{Name: "kv:get", Resource: "kv", Action: "get", Scope: transport.PermissionScopeSelf}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("List = %+v, want [%+v]", got, want)
	}
}

func TestUnixProtoToRebalanceSkipped_CarriesReasons(t *testing.T) {
	if got := protoToRebalanceSkipped(nil); got != nil {
		t.Fatalf("protoToRebalanceSkipped(nil) = %+v, want nil", got)
	}
	got := protoToRebalanceSkipped([]*pb.RebalanceSkippedMove{{ShardId: 7, FromNode: "n1", ToNode: "n2", Reason: "tenant-pinned", Error: "strict isolation"}})
	want := transport.RebalanceSkippedMove{ShardID: 7, FromNode: "n1", ToNode: "n2", Reason: "tenant-pinned", Error: "strict isolation"}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("protoToRebalanceSkipped = %+v, want [%+v]", got, want)
	}
	plan := protoToRebalancePlan(&pb.RebalancePlan{Skipped: []*pb.RebalanceSkippedMove{{ShardId: 7}}})
	if len(plan.Skipped) != 1 || plan.Skipped[0].ShardID != 7 {
		t.Fatalf("protoToRebalancePlan Skipped = %+v, want shard 7", plan.Skipped)
	}
}
