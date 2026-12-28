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

package grpc

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const grpcOtherTenant = "globex"

// newPrincipalStore returns a store over two tenants, each on its own
// key-value store.
func newPrincipalStore(t *testing.T) serviceprincipal.Store {
	t.Helper()
	store, err := serviceprincipal.NewRoutingStore(grpcPolicyStores{
		grpcPolicyTenant: kvstoretest.NewGuardedMemoryStore(),
		grpcOtherTenant:  kvstoretest.NewGuardedMemoryStore(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func newPrincipalServer(t *testing.T) (*qrdbServiceServer, context.Context) {
	t.Helper()
	return &qrdbServiceServer{servicePrincipals: newPrincipalStore(t)},
		tenant.WithTenantID(context.Background(), grpcPolicyTenant)
}

// TestServicePrincipalRPCsRoundTrip drives the five verbs through the gRPC
// handlers.
func TestServicePrincipalRPCsRoundTrip(t *testing.T) {
	s, ctx := newPrincipalServer(t)
	created, err := s.CreateServicePrincipal(ctx, &pb.CreateServicePrincipalRequest{Name: "billing"})
	if err != nil {
		t.Fatalf("CreateServicePrincipal: %v", err)
	}
	if created.GetId() == "" || created.GetTenantId() != grpcPolicyTenant || created.GetKind() != "svc" ||
		created.GetName() != "billing" || created.GetState() != string(serviceprincipal.StateActive) || created.GetCreatedAt() == "" {
		t.Fatalf("created = %v", created)
	}
	req := &pb.ServicePrincipalRequest{Id: created.GetId()}
	got, err := s.GetServicePrincipal(ctx, req)
	if err != nil || got.GetName() != "billing" {
		t.Fatalf("GetServicePrincipal = %v, %v", got, err)
	}
	page, err := s.ListServicePrincipals(ctx, &pb.ListServicePrincipalsRequest{})
	if err != nil || len(page.GetServicePrincipals()) != 1 || page.GetTotal() != 1 ||
		page.GetServicePrincipals()[0].GetId() != created.GetId() {
		t.Fatalf("ListServicePrincipals = %v, %v", page, err)
	}
	disabled, err := s.DisableServicePrincipal(ctx, req)
	if err != nil || disabled.GetState() != string(serviceprincipal.StateDisabled) {
		t.Fatalf("DisableServicePrincipal = %v, %v", disabled, err)
	}
	if _, err := s.DeleteServicePrincipal(ctx, req); err != nil {
		t.Fatalf("DeleteServicePrincipal: %v", err)
	}
	gone, err := s.GetServicePrincipal(ctx, req)
	if err != nil || gone.GetState() != string(serviceprincipal.StateDeleted) || gone.GetName() != "billing" {
		t.Fatalf("GetServicePrincipal after delete = %v, %v, want the deleted one's name", gone, err)
	}
	other := tenant.WithTenantID(context.Background(), grpcOtherTenant)
	if _, err := s.GetServicePrincipal(other, req); status.Code(err) != codes.NotFound {
		t.Fatalf("GetServicePrincipal of another tenant's deleted one: %v, want NotFound", err)
	}
	if _, err := s.DeleteServicePrincipal(ctx, req); status.Code(err) != codes.NotFound {
		t.Fatalf("second DeleteServicePrincipal: %v, want NotFound", err)
	}
}

// TestServicePrincipalRPCsMapRefusals pins the status code of every refusal,
// another tenant's caller included, and that a refused verb changes nothing.
func TestServicePrincipalRPCsMapRefusals(t *testing.T) {
	s, ctx := newPrincipalServer(t)
	created, err := s.CreateServicePrincipal(ctx, &pb.CreateServicePrincipalRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	other := tenant.WithTenantID(context.Background(), grpcOtherTenant)
	mine := &pb.ServicePrincipalRequest{Id: created.GetId()}
	missing := &pb.ServicePrincipalRequest{Id: "00000000-0000-4000-8000-000000000000"}
	cases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"create taken", second(s.CreateServicePrincipal(ctx, &pb.CreateServicePrincipalRequest{Name: "billing"})), codes.AlreadyExists},
		{"create nil", second(s.CreateServicePrincipal(ctx, nil)), codes.InvalidArgument},
		{"get missing", second(s.GetServicePrincipal(ctx, missing)), codes.NotFound},
		{"disable missing", second(s.DisableServicePrincipal(ctx, missing)), codes.NotFound},
		{"delete missing", second(s.DeleteServicePrincipal(ctx, missing)), codes.NotFound},
		{"create in another tenant", second(s.CreateServicePrincipal(other, &pb.CreateServicePrincipalRequest{TenantId: grpcPolicyTenant, Name: "x"})), codes.PermissionDenied},
		{"list another tenant", second(s.ListServicePrincipals(other, &pb.ListServicePrincipalsRequest{TenantId: grpcPolicyTenant})), codes.PermissionDenied},
		{"get from another tenant", second(s.GetServicePrincipal(other, mine)), codes.NotFound},
		{"disable from another tenant", second(s.DisableServicePrincipal(other, mine)), codes.NotFound},
		{"delete from another tenant", second(s.DeleteServicePrincipal(other, mine)), codes.NotFound},
	}
	for _, tc := range cases {
		if got := status.Code(tc.err); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, tc.err, tc.want)
		}
	}
	page, err := s.ListServicePrincipals(ctx, &pb.ListServicePrincipalsRequest{})
	if err != nil || page.GetTotal() != 1 || page.GetServicePrincipals()[0].GetState() != string(serviceprincipal.StateActive) {
		t.Fatalf("after the refusals = %v, %v, want one active record", page, err)
	}
}

// TestServicePrincipalRPCsUnconfigured pins that a server built without the
// store answers every verb Unimplemented.
func TestServicePrincipalRPCsUnconfigured(t *testing.T) {
	s := &qrdbServiceServer{}
	ctx := context.Background()
	for name, err := range map[string]error{
		"create":  second(s.CreateServicePrincipal(ctx, nil)),
		"get":     second(s.GetServicePrincipal(ctx, nil)),
		"list":    second(s.ListServicePrincipals(ctx, nil)),
		"disable": second(s.DisableServicePrincipal(ctx, nil)),
		"delete":  second(s.DeleteServicePrincipal(ctx, nil)),
	} {
		if status.Code(err) != codes.Unimplemented {
			t.Errorf("%s: %v, want Unimplemented", name, err)
		}
	}
}

// TestServicePrincipalOptionsAttach pins that the server option and the
// register option attach the store.
func TestServicePrincipalOptionsAttach(t *testing.T) {
	store := newPrincipalStore(t)
	srv := &Server{}
	WithServicePrincipals(store)(srv)
	reg := &qrdbServiceServer{}
	WithRegisterServicePrincipals(store)(reg)
	if srv.servicePrincipals != store || reg.servicePrincipals != store {
		t.Fatal("an option did not attach the store")
	}
}
