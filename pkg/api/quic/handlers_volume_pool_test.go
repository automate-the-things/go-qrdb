// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package quic

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	"github.com/jeremyhahn/go-qrdb/pkg/volume/volumetest"
)

func TestHandleVolumePool_NotConfigured(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{})
	handlers := map[string]func(context.Context, []byte) ([]byte, error){
		"list":         srv.handleVolumePoolList,
		"get":          srv.handleVolumePoolGet,
		"create":       srv.handleVolumePoolCreate,
		"update":       srv.handleVolumePoolUpdate,
		"delete":       srv.handleVolumePoolDelete,
		"list-tenants": srv.handleVolumePoolListTenants,
	}
	for name, h := range handlers {
		t.Run(name, func(t *testing.T) {
			_, err := h(context.Background(), nil)
			var nc *ServiceNotConfiguredError
			if !errors.As(err, &nc) || nc.Service != "volume" {
				t.Fatalf("err = %v, want *ServiceNotConfiguredError{volume}", err)
			}
		})
	}
}

func TestHandleVolumePool_UnmarshalError(t *testing.T) {
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithVolumeService(&volumetest.Service{T: t}))
	handlers := map[string]func(context.Context, []byte) ([]byte, error){
		"get":          srv.handleVolumePoolGet,
		"create":       srv.handleVolumePoolCreate,
		"update":       srv.handleVolumePoolUpdate,
		"delete":       srv.handleVolumePoolDelete,
		"list-tenants": srv.handleVolumePoolListTenants,
	}
	for name, h := range handlers {
		t.Run(name, func(t *testing.T) {
			_, err := h(context.Background(), badProto)
			var ue *UnmarshalError
			if !errors.As(err, &ue) {
				t.Fatalf("err = %v, want *UnmarshalError", err)
			}
		})
	}
}

func TestHandleVolumePool_ServiceError(t *testing.T) {
	svcErr := &testError{msg: "volume refused"}
	svc := &volumetest.Service{
		T:                 t,
		ListPoolsFn:       func(context.Context) ([]volume.PoolView, error) { return nil, svcErr },
		GetPoolFn:         func(context.Context, string) (*volume.PoolDetail, error) { return nil, svcErr },
		CreatePoolFn:      func(context.Context, volume.CreatePoolRequest) (*volume.Pool, error) { return nil, svcErr },
		UpdatePoolFn:      func(context.Context, string, volume.UpdatePoolRequest) (*volume.Pool, error) { return nil, svcErr },
		DeletePoolFn:      func(context.Context, string) error { return svcErr },
		ListAssignmentsFn: func(context.Context, string, string, int) (*volume.AssignmentPage, error) { return nil, svcErr },
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithVolumeService(svc))
	handlers := map[string]func(context.Context, []byte) ([]byte, error){
		"list":         srv.handleVolumePoolList,
		"get":          srv.handleVolumePoolGet,
		"create":       srv.handleVolumePoolCreate,
		"update":       srv.handleVolumePoolUpdate,
		"delete":       srv.handleVolumePoolDelete,
		"list-tenants": srv.handleVolumePoolListTenants,
	}
	for name, h := range handlers {
		t.Run(name, func(t *testing.T) {
			if _, err := h(context.Background(), nil); !errors.Is(err, svcErr) {
				t.Fatalf("err = %v, want the service error", err)
			}
		})
	}
}

func TestHandleVolumePoolCreate_Success(t *testing.T) {
	var got volume.CreatePoolRequest
	svc := &volumetest.Service{T: t, CreatePoolFn: func(_ context.Context, req volume.CreatePoolRequest) (*volume.Pool, error) {
		got = req
		return &volume.Pool{Name: req.Name, Provider: req.Provider}, nil
	}}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithVolumeService(svc))
	out, err := srv.handleVolumePoolCreate(context.Background(), mustMarshal(t, &pb.VolumePoolCreateRequest{
		Name: "fast", Provider: "dir", Description: "d", CapacityBytes: 1 << 20, Overcommit: 1.5,
	}))
	if err != nil {
		t.Fatalf("handleVolumePoolCreate: %v", err)
	}
	if got.Name != "fast" || got.Provider != "dir" || got.Description != "d" || got.CapacityBytes != 1<<20 || got.Overcommit != 1.5 {
		t.Fatalf("service got %+v", got)
	}
	var pool pb.VolumePool
	if err := proto.Unmarshal(out, &pool); err != nil || pool.GetName() != "fast" {
		t.Fatalf("pool = %+v, err = %v", &pool, err)
	}
}

func TestHandleVolumePoolUpdate_FieldPresence(t *testing.T) {
	tests := map[string]struct {
		req      *pb.VolumePoolUpdateRequest
		wantDesc bool
		wantCap  bool
		wantOver bool
	}{
		"none set": {req: &pb.VolumePoolUpdateRequest{Name: "fast"}},
		"all set": {
			req: &pb.VolumePoolUpdateRequest{
				Name:          "fast",
				Description:   wrapperspb.String("new"),
				CapacityBytes: wrapperspb.Int64(42),
				Overcommit:    wrapperspb.Double(2),
			},
			wantDesc: true, wantCap: true, wantOver: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var got volume.UpdatePoolRequest
			svc := &volumetest.Service{T: t, UpdatePoolFn: func(_ context.Context, n string, req volume.UpdatePoolRequest) (*volume.Pool, error) {
				got = req
				return &volume.Pool{Name: n}, nil
			}}
			srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithVolumeService(svc))
			if _, err := srv.handleVolumePoolUpdate(context.Background(), mustMarshal(t, tc.req)); err != nil {
				t.Fatalf("handleVolumePoolUpdate: %v", err)
			}
			if (got.Description != nil) != tc.wantDesc || (got.CapacityBytes != nil) != tc.wantCap || (got.Overcommit != nil) != tc.wantOver {
				t.Fatalf("update = %+v", got)
			}
			if tc.wantDesc && (*got.Description != "new" || *got.CapacityBytes != 42 || *got.Overcommit != 2) {
				t.Fatalf("update values = %q %d %v", *got.Description, *got.CapacityBytes, *got.Overcommit)
			}
		})
	}
}

func TestHandleVolumePoolList_Success(t *testing.T) {
	svc := &volumetest.Service{T: t, ListPoolsFn: func(context.Context) ([]volume.PoolView, error) {
		return []volume.PoolView{{Pool: volume.Pool{Name: "fast", Provider: "dir"}}, {Pool: volume.Pool{Name: "slow"}}}, nil
	}}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithVolumeService(svc))
	out, err := srv.handleVolumePoolList(context.Background(), nil)
	if err != nil {
		t.Fatalf("handleVolumePoolList: %v", err)
	}
	var resp pb.VolumePoolListResponse
	if err := proto.Unmarshal(out, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(resp.GetPools()) != 2 || resp.GetPools()[0].GetName() != "fast" || resp.GetPools()[1].GetName() != "slow" {
		t.Fatalf("pools = %+v", resp.GetPools())
	}
}

func TestHandleVolumePoolGet_Success(t *testing.T) {
	var gotName string
	svc := &volumetest.Service{T: t, GetPoolFn: func(_ context.Context, name string) (*volume.PoolDetail, error) {
		gotName = name
		return &volume.PoolDetail{PoolView: volume.PoolView{Pool: volume.Pool{Name: name}}}, nil
	}}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithVolumeService(svc))
	out, err := srv.handleVolumePoolGet(context.Background(), mustMarshal(t, &pb.VolumePoolGetRequest{Name: "fast"}))
	if err != nil {
		t.Fatalf("handleVolumePoolGet: %v", err)
	}
	if gotName != "fast" {
		t.Fatalf("service got name %q, want fast", gotName)
	}
	if len(out) == 0 {
		t.Fatal("empty response")
	}
}

func TestHandleVolumePoolDelete_Success(t *testing.T) {
	var gotName string
	svc := &volumetest.Service{T: t, DeletePoolFn: func(_ context.Context, name string) error {
		gotName = name
		return nil
	}}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithVolumeService(svc))
	out, err := srv.handleVolumePoolDelete(context.Background(), mustMarshal(t, &pb.VolumePoolDeleteRequest{Name: "fast"}))
	if err != nil || out != nil {
		t.Fatalf("handleVolumePoolDelete = %v, %v", out, err)
	}
	if gotName != "fast" {
		t.Fatalf("service got %q", gotName)
	}
}

func TestHandleVolumePoolListTenants_Success(t *testing.T) {
	svc := &volumetest.Service{T: t, ListAssignmentsFn: func(_ context.Context, pool, token string, size int) (*volume.AssignmentPage, error) {
		if pool != "fast" || token != "t1" || size != 5 {
			t.Errorf("service got pool=%q token=%q size=%d", pool, token, size)
		}
		return &volume.AssignmentPage{
			Assignments:   []volume.Assignment{{TenantID: "acme", Pool: pool, ReservedBytes: 7}},
			NextPageToken: "t2",
		}, nil
	}}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithVolumeService(svc))
	out, err := srv.handleVolumePoolListTenants(context.Background(), mustMarshal(t, &pb.VolumePoolListTenantsRequest{
		Pool: "fast", PageToken: "t1", PageSize: 5,
	}))
	if err != nil {
		t.Fatalf("handleVolumePoolListTenants: %v", err)
	}
	var resp pb.VolumePoolListTenantsResponse
	if err := proto.Unmarshal(out, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.GetNextPageToken() != "t2" || len(resp.GetTenants()) != 1 ||
		resp.GetTenants()[0].GetTenantId() != "acme" || resp.GetTenants()[0].GetReservedBytes() != 7 {
		t.Fatalf("resp = %+v", &resp)
	}
}

// TestHandleVolumePoolMoves drives the three move verbs: the journal
// reaches the wire, the refusal to move an encrypted tenant to an
// unencrypted pool answers FailedPrecondition and a tenant with no move
// answers NotFound, through the shared status mapper.
func TestHandleVolumePoolMoves(t *testing.T) {
	move := &volume.Move{TenantID: "t1", FromPool: "a", ToPool: "b", State: "copying", StepNode: "n1"}
	svc := &volumetest.Service{
		T: t,
		MoveTenantFn: func(_ context.Context, req volume.MoveTenantRequest) (*volume.Move, error) {
			if req.ToPool == "plain" {
				if !req.AllowUnencryptedDestination {
					return nil, &volume.MoveToUnencryptedPoolError{TenantID: req.TenantID, FromPool: "a", ToPool: req.ToPool}
				}
				dropped := *move
				dropped.ToPool = req.ToPool
				dropped.EncryptionDropped = true
				return &dropped, nil
			}
			if req.AllowUnencryptedDestination {
				t.Fatalf("MoveTenant(%+v): flag set without being sent", req)
			}
			return move, nil
		},
		GetMoveFn: func(context.Context, string) (*volume.Move, error) { return move, nil },
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithVolumeService(svc))
	ctx := context.Background()
	out, err := srv.handleVolumePoolMoveTenant(ctx, mustMarshal(t, &pb.VolumePoolMoveTenantRequest{Tenant: "t1", ToPool: "b"}))
	if err != nil {
		t.Fatalf("MoveTenant: %v", err)
	}
	var resp pb.VolumePoolMove
	if err := proto.Unmarshal(out, &resp); err != nil || resp.GetToPool() != "b" || resp.GetStepNode() != "n1" {
		t.Fatalf("move = %+v, %v", &resp, err)
	}
	if _, err := srv.handleVolumePoolGetMove(ctx, mustMarshal(t, &pb.VolumePoolGetMoveRequest{Tenant: "t1"})); err != nil {
		t.Fatalf("GetMove: %v", err)
	}
	_, err = srv.handleVolumePoolMoveTenant(ctx, mustMarshal(t, &pb.VolumePoolMoveTenantRequest{Tenant: "t1", ToPool: "plain"}))
	if got := ServiceErrorStatus(err); got != 9 {
		t.Fatalf("unencrypted destination status = %d, want FailedPrecondition (9)", got)
	}
	// The operator's flag reaches the service, and the answer says that
	// encryption was dropped.
	out, err = srv.handleVolumePoolMoveTenant(ctx, mustMarshal(t, &pb.VolumePoolMoveTenantRequest{Tenant: "t1", ToPool: "plain", AllowUnencryptedDestination: true}))
	if err != nil {
		t.Fatalf("flagged MoveTenant: %v", err)
	}
	var dropped pb.VolumePoolMove
	if err := proto.Unmarshal(out, &dropped); err != nil || !dropped.GetEncryptionDropped() {
		t.Fatalf("flagged move = %+v, %v, want EncryptionDropped", &dropped, err)
	}
	_, err = srv.handleVolumePoolCancelMove(ctx, mustMarshal(t, &pb.VolumePoolCancelMoveRequest{Tenant: "none"}))
	if got := ServiceErrorStatus(err); got != 6 {
		t.Fatalf("cancel of no move status = %d, want NotFound (6)", got)
	}
	for name, h := range map[string]func(context.Context, []byte) ([]byte, error){
		"move": srv.handleVolumePoolMoveTenant, "get-move": srv.handleVolumePoolGetMove, "cancel-move": srv.handleVolumePoolCancelMove,
	} {
		var ue *UnmarshalError
		if _, err := h(ctx, badProto); !errors.As(err, &ue) {
			t.Fatalf("%s: err = %v, want *UnmarshalError", name, err)
		}
	}
}
