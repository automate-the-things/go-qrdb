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
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
)

// enrollment sends one frame that must be served and decodes its answer.
func (f *isolationFixture) enrollment(t *testing.T, method string, req proto.Message) *pb.TenantEnrollmentResponse {
	t.Helper()
	status, body := f.call(t, method, req)
	wantStatus(t, method, status, wire.StatusOK)
	var got pb.TenantEnrollmentResponse
	if err := proto.Unmarshal(body, &got); err != nil {
		t.Fatalf("%s: unmarshal: %v", method, err)
	}
	return &got
}

func TestTenantEnrollment_RoundTrip(t *testing.T) {
	f := newIsolationFixture(t)
	if got := f.enrollment(t, "tenant.GetEnrollment", &pb.TenantGetEnrollmentRequest{Id: "acme"}); got.GetTenantId() != "acme" || !got.GetEkRequired() || got.GetEkRequiredSet() || got.GetEndorsementEnabled() || got.GetEndorsementEnabledSet() || got.GetUpdatedAt() != "" {
		t.Fatalf("before any change = %v, want the default, not stored", got)
	}
	stored := f.enrollment(t, "tenant.SetEnrollment", &pb.TenantSetEnrollmentRequest{Id: "acme", EkRequired: proto.Bool(false)})
	if stored.GetTenantId() != "acme" || stored.GetEkRequired() || !stored.GetEkRequiredSet() || stored.GetUpdatedBy() == "" || stored.GetUpdatedAt() == "" {
		t.Fatalf("set answered %v, want acme's stored opt-out and who set it", stored)
	}
	if got := f.enrollment(t, "tenant.GetEnrollment", &pb.TenantGetEnrollmentRequest{Id: "acme"}); !proto.Equal(got, stored) {
		t.Fatalf("read back %v, want %v", got, stored)
	}
	both := f.enrollment(t, "tenant.SetEnrollment", &pb.TenantSetEnrollmentRequest{Id: "acme", EndorsementEnabled: proto.Bool(true)})
	if !both.GetEndorsementEnabled() || !both.GetEndorsementEnabledSet() || both.GetEkRequired() || !both.GetEkRequiredSet() {
		t.Fatalf("set of endorsement_enabled answered %v, want it stored beside the opt-out", both)
	}
	if got := f.enrollment(t, "tenant.GetEnrollment", &pb.TenantGetEnrollmentRequest{Id: "acme"}); !proto.Equal(got, both) {
		t.Fatalf("read back %v, want %v", got, both)
	}
}

func TestTenantEnrollment_Refusals(t *testing.T) {
	f := newIsolationFixture(t)
	set := func(id string) *pb.TenantSetEnrollmentRequest {
		return &pb.TenantSetEnrollmentRequest{Id: id, EkRequired: proto.Bool(false)}
	}
	status, _ := f.call(t, "tenant.SetEnrollment", &pb.TenantSetEnrollmentRequest{Id: "acme"})
	wantStatus(t, "set with no setting", status, wire.StatusInvalidArgument)
	status, _ = f.call(t, "tenant.SetEnrollment", set("globex"))
	wantStatus(t, "acme admin sets globex", status, wire.StatusPermissionDenied)
	status, _ = f.call(t, "tenant.GetEnrollment", &pb.TenantGetEnrollmentRequest{Id: "globex"})
	wantStatus(t, "acme admin reads globex", status, wire.StatusPermissionDenied)

	f.as(&auth.Identity{Subject: "nobody", TenantID: "acme"})
	status, _ = f.call(t, "tenant.SetEnrollment", set("acme"))
	wantStatus(t, "set without tenants:set_enrollment", status, wire.StatusPermissionDenied)
	status, _ = f.call(t, "tenant.SetEnrollment", &pb.TenantSetEnrollmentRequest{Id: "acme", EndorsementEnabled: proto.Bool(true)})
	wantStatus(t, "opt-in without tenants:set_enrollment", status, wire.StatusPermissionDenied)
	status, _ = f.call(t, "tenant.GetEnrollment", &pb.TenantGetEnrollmentRequest{Id: "acme"})
	wantStatus(t, "get without tenants:read", status, wire.StatusPermissionDenied)

	f.operator()
	if got := f.enrollment(t, "tenant.GetEnrollment", &pb.TenantGetEnrollmentRequest{Id: "acme"}); got.GetEkRequiredSet() || got.GetEndorsementEnabledSet() {
		t.Fatalf("a refused set stored %v", got)
	}
	status, _ = f.call(t, "tenant.SetEnrollment", set("globex"))
	wantStatus(t, "a set that keeps losing", status, wire.StatusAborted)
	status, _ = f.call(t, "tenant.GetEnrollment", &pb.TenantGetEnrollmentRequest{Id: "nosuchtenant"})
	wantStatus(t, "operator reads an unknown tenant", status, wire.StatusPermissionDenied)
	f.tenants.MakeStrict(t, "acme")
	status, _ = f.call(t, "tenant.SetEnrollment", set("acme"))
	wantStatus(t, "operator sets a strict tenant", status, wire.StatusPermissionDenied)
	status, _ = f.call(t, "tenant.GetEnrollment", &pb.TenantGetEnrollmentRequest{Id: "acme"})
	wantStatus(t, "operator reads a strict tenant", status, wire.StatusPermissionDenied)
}

func TestTenantEnrollment_NotConfiguredOrMalformed(t *testing.T) {
	bare := newTestServer(&mockKVService{}, &mockAdminService{})
	served := newTestServer(&mockKVService{}, &mockAdminService{})
	served.enrollment = servicetest.NewTenantEnrollment(t, authtest.NewTenants(t, "acme"), nil)
	for _, method := range []string{"tenant.SetEnrollment", "tenant.GetEnrollment"} {
		var none *ServiceNotConfiguredError
		if _, err := bare.handlers[method](t.Context(), nil); !errors.As(err, &none) {
			t.Errorf("%s without the service = %v, want a *ServiceNotConfiguredError", method, err)
		}
		var malformed *UnmarshalError
		if _, err := served.handlers[method](t.Context(), []byte{0xff}); !errors.As(err, &malformed) {
			t.Errorf("%s of a malformed payload = %v, want an *UnmarshalError", method, err)
		}
	}
}
