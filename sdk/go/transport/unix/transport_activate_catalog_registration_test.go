// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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

// activateStubServer answers activation, the permission catalog and tenant
// registration, recording what it was asked.
type activateStubServer struct {
	pb.UnimplementedQRDBServiceServer
	err        error
	userID     uint64
	thumbprint string
	notAfter   int64
	tenantID   string
	mode       string
}

func (s *activateStubServer) ActivatePending(_ context.Context, in *pb.ActivatePendingRequest) (*pb.UserResponse, error) {
	s.userID = in.GetUserId()
	if s.err != nil {
		return nil, s.err
	}
	return &pb.UserResponse{Id: in.GetUserId(), Username: "dave"}, nil
}

func (s *activateStubServer) ActivateWithCertBinding(_ context.Context, in *pb.ActivateWithCertBindingRequest) (*pb.UserResponse, error) {
	s.userID, s.thumbprint, s.notAfter = in.GetUserId(), in.GetThumbprint(), in.GetNotAfterUnix()
	if s.err != nil {
		return nil, s.err
	}
	return &pb.UserResponse{Id: in.GetUserId(), Username: "dave"}, nil
}

func (s *activateStubServer) ListPermissionCatalog(context.Context, *emptypb.Empty) (*pb.ListPermissionCatalogResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &pb.ListPermissionCatalogResponse{Permissions: []*pb.OwnPermission{{Name: "kv:get", Resource: "kv", Action: "get", Scope: "self"}}}, nil
}

func (s *activateStubServer) TenantSetRegistration(_ context.Context, in *pb.TenantSetRegistrationRequest) (*pb.TenantRegistrationResponse, error) {
	s.tenantID, s.mode = in.GetId(), in.GetMode()
	if s.err != nil {
		return nil, s.err
	}
	return &pb.TenantRegistrationResponse{TenantId: in.GetId(), Mode: in.GetMode(), Effective: in.GetMode()}, nil
}

func (s *activateStubServer) TenantGetRegistration(_ context.Context, in *pb.TenantGetRegistrationRequest) (*pb.TenantRegistrationResponse, error) {
	s.tenantID = in.GetId()
	if s.err != nil {
		return nil, s.err
	}
	return &pb.TenantRegistrationResponse{TenantId: in.GetId(), Mode: "open", Effective: "open"}, nil
}

func startActivateStub(t *testing.T, s *activateStubServer) *Transport {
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

// TestUnix_ActivateCatalogRegistration pins that activation, the permission
// catalog and tenant registration send their arguments, decode the reply,
// surface a server error and refuse on a closed transport.
func TestUnix_ActivateCatalogRegistration(t *testing.T) {
	s := &activateStubServer{}
	tr := startActivateStub(t, s)
	ctx := context.Background()

	if u, err := tr.ActivatePending(ctx, 7); err != nil || u.Username != "dave" || s.userID != 7 {
		t.Fatalf("ActivatePending = %+v, %v (server saw %d)", u, err, s.userID)
	}
	if u, err := tr.ActivateWithCertBinding(ctx, 8, "ab", 99); err != nil || u.Username != "dave" || s.userID != 8 || s.thumbprint != "ab" || s.notAfter != 99 {
		t.Fatalf("ActivateWithCertBinding = %+v, %v (server saw %d %q %d)", u, err, s.userID, s.thumbprint, s.notAfter)
	}
	if tr.PermissionClient() == nil {
		t.Fatal("PermissionClient() = nil")
	}
	perms, err := rbacEndpoints{t: tr}.ListPermissionCatalog(ctx)
	if err != nil || len(perms) != 1 || perms[0].Name != "kv:get" || perms[0].Scope != transport.PermissionScopeSelf {
		t.Fatalf("ListPermissionCatalog = %+v, %v", perms, err)
	}
	reg, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "closed"})
	if err != nil || reg.TenantID != "acme" || reg.Mode != "closed" || s.mode != "closed" {
		t.Fatalf("SetTenantRegistration = %+v, %v (server saw %q)", reg, err, s.mode)
	}
	reg, err = tr.GetTenantRegistration(ctx, "globex")
	if err != nil || reg.TenantID != "globex" || reg.Effective != "open" {
		t.Fatalf("GetTenantRegistration = %+v, %v", reg, err)
	}
	var nre *transport.NilRequestError
	if _, err := tr.SetTenantRegistration(ctx, nil); !errors.As(err, &nre) {
		t.Fatalf("SetTenantRegistration(nil) = %v, want NilRequestError", err)
	}

	calls := map[string]func() error{
		"ActivatePending":         func() error { _, err := tr.ActivatePending(ctx, 7); return err },
		"ActivateWithCertBinding": func() error { _, err := tr.ActivateWithCertBinding(ctx, 7, "ab", 0); return err },
		"ListPermissionCatalog":   func() error { _, err := rbacEndpoints{t: tr}.ListPermissionCatalog(ctx); return err },
		"SetTenantRegistration": func() error {
			_, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme"})
			return err
		},
		"GetTenantRegistration": func() error { _, err := tr.GetTenantRegistration(ctx, "acme"); return err },
	}
	s.err = status.Error(codes.Internal, "boom")
	for name, call := range calls {
		if err := call(); err == nil {
			t.Errorf("%s: want the server's error", name)
		}
	}

	tr.closed.Store(true)
	for name, call := range calls {
		var ce *transport.ClosedError
		if err := call(); !errors.As(err, &ce) {
			t.Errorf("%s(closed) = %v, want ClosedError", name, err)
		}
	}
}

// TestUnix_AnyToString pins that a string passes through unchanged and any
// other value is JSON-encoded.
func TestUnix_AnyToString(t *testing.T) {
	if got := unixAnyToString("x"); got != "x" {
		t.Errorf("unixAnyToString(string) = %q", got)
	}
	if got := unixAnyToString(map[string]int{"a": 1}); got != `{"a":1}` {
		t.Errorf("unixAnyToString(map) = %q", got)
	}
}
