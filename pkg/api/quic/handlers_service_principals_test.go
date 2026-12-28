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
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var principalMethods = []string{
	"serviceprincipal.Create", "serviceprincipal.Get", "serviceprincipal.List",
	"serviceprincipal.Disable", "serviceprincipal.Delete",
}

// newPrincipalQUICServer serves two tenants, and returns the store so a test
// can seed the one dekFrame does not call as.
func newPrincipalQUICServer(t *testing.T) (*Server, serviceprincipal.Store) {
	t.Helper()
	store, err := serviceprincipal.NewRoutingStore(quicPolicyStores{
		"acme":   kvstoretest.NewGuardedMemoryStore(),
		"globex": kvstoretest.NewGuardedMemoryStore(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithServicePrincipals(store)), store
}

// TestHandleServicePrincipal_FramesRoundTrip drives every serviceprincipal.*
// frame.
func TestHandleServicePrincipal_FramesRoundTrip(t *testing.T) {
	s, store := newPrincipalQUICServer(t)
	var created pb.ServicePrincipal
	if err := dekFrame(t, s, "serviceprincipal.Create", &pb.CreateServicePrincipalRequest{Name: "billing"}, &created); err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.GetId() == "" || created.GetTenantId() != "acme" || created.GetKind() != "svc" || created.GetState() != "active" {
		t.Fatalf("created = %v", &created)
	}
	req := &pb.ServicePrincipalRequest{Id: created.GetId()}
	var got pb.ServicePrincipal
	if err := dekFrame(t, s, "serviceprincipal.Get", req, &got); err != nil || !proto.Equal(&got, &created) {
		t.Fatalf("get = %v, %v; want %v", &got, err, &created)
	}
	var list pb.ListServicePrincipalsResponse
	if err := dekFrame(t, s, "serviceprincipal.List", &pb.ListServicePrincipalsRequest{}, &list); err != nil || len(list.GetServicePrincipals()) != 1 || list.GetTotal() != 1 {
		t.Fatalf("list = %v, %v; want one record", &list, err)
	}
	if err := dekFrame(t, s, "serviceprincipal.Disable", req, &got); err != nil || got.GetState() != "disabled" {
		t.Fatalf("disable = %v, %v", &got, err)
	}
	if err := dekFrame(t, s, "serviceprincipal.Delete", req, &pb.ServicePrincipal{}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := dekFrame(t, s, "serviceprincipal.Get", req, &got); err != nil || got.GetState() != "deleted" || got.GetName() != "billing" {
		t.Fatalf("get after delete = %v, %v, want the deleted one's name", &got, err)
	}
	err := dekFrame(t, s, "serviceprincipal.Delete", req, &pb.ServicePrincipal{})
	if code, _ := mapServiceError(err); code != wire.StatusNotFound {
		t.Fatalf("second delete: status %d, want NotFound", code)
	}
	globex := tenant.WithTenantID(context.Background(), "globex")
	theirs, err := store.Create(globex, &serviceprincipal.CreateRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Delete(globex, theirs.ID); err != nil {
		t.Fatal(err)
	}
	err = dekFrame(t, s, "serviceprincipal.Get", &pb.ServicePrincipalRequest{Id: theirs.ID}, &got)
	if code, _ := mapServiceError(err); code != wire.StatusNotFound {
		t.Fatalf("get of another tenant's deleted one: status %d, want NotFound", code)
	}
}

// TestHandleServicePrincipal_ErrorsMapToTheSharedStatuses pins the wire
// status of every refusal, another tenant's record included. The caller is
// tenant acme; theirs is a record of globex.
func TestHandleServicePrincipal_ErrorsMapToTheSharedStatuses(t *testing.T) {
	s, store := newPrincipalQUICServer(t)
	globex := tenant.WithTenantID(context.Background(), "globex")
	seeded, err := store.Create(globex, &serviceprincipal.CreateRequest{Name: "theirs"})
	if err != nil {
		t.Fatal(err)
	}
	var out pb.ServicePrincipal
	if err := dekFrame(t, s, "serviceprincipal.Create", &pb.CreateServicePrincipalRequest{Name: "p"}, &out); err != nil {
		t.Fatal(err)
	}
	theirs := &pb.ServicePrincipalRequest{Id: seeded.ID}
	missing := &pb.ServicePrincipalRequest{Id: "00000000-0000-4000-8000-000000000000"}
	for _, tc := range []struct {
		name   string
		method string
		in     proto.Message
		want   uint16
	}{
		{"create taken", "serviceprincipal.Create", &pb.CreateServicePrincipalRequest{Name: "p"}, wire.StatusAlreadyExists},
		{"create unnamed", "serviceprincipal.Create", &pb.CreateServicePrincipalRequest{}, wire.StatusInvalidArgument},
		{"get missing", "serviceprincipal.Get", missing, wire.StatusNotFound},
		{"disable missing", "serviceprincipal.Disable", missing, wire.StatusNotFound},
		{"delete missing", "serviceprincipal.Delete", missing, wire.StatusNotFound},
		{"create in another tenant", "serviceprincipal.Create", &pb.CreateServicePrincipalRequest{TenantId: "globex", Name: "x"}, wire.StatusPermissionDenied},
		{"list another tenant", "serviceprincipal.List", &pb.ListServicePrincipalsRequest{TenantId: "globex"}, wire.StatusPermissionDenied},
		{"get another tenant's", "serviceprincipal.Get", theirs, wire.StatusNotFound},
		{"disable another tenant's", "serviceprincipal.Disable", theirs, wire.StatusNotFound},
		{"delete another tenant's", "serviceprincipal.Delete", theirs, wire.StatusNotFound},
	} {
		err := dekFrame(t, s, tc.method, tc.in, &pb.ServicePrincipal{})
		if code, _ := mapServiceError(err); err == nil || code != tc.want {
			t.Errorf("%s: status %d (%v), want %d", tc.name, code, err, tc.want)
		}
	}
	if got, err := store.Get(globex, seeded.ID); err != nil || !got.Active() {
		t.Fatalf("the other tenant's record after the refusals = %+v, %v, want it active", got, err)
	}
}

// TestHandleServicePrincipal_UndecodableFramesAreInvalidArgument pins that a
// frame that is not the method's message is refused before the store is called.
func TestHandleServicePrincipal_UndecodableFramesAreInvalidArgument(t *testing.T) {
	s, _ := newPrincipalQUICServer(t)
	for _, method := range principalMethods {
		_, err := s.handlers[method](context.Background(), []byte{0xff, 0xff, 0xff})
		if code, _ := mapServiceError(err); err == nil || code != wire.StatusInvalidArgument {
			t.Errorf("%s: status %d (%v), want InvalidArgument", method, code, err)
		}
	}
}

// TestHandleServicePrincipal_AbsentWithoutTheStore pins that a server built
// without the store registers no serviceprincipal.* handler.
func TestHandleServicePrincipal_AbsentWithoutTheStore(t *testing.T) {
	s := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0")
	for _, method := range principalMethods {
		if _, ok := s.handlers[method]; ok {
			t.Errorf("%s registered without a store", method)
		}
	}
}
