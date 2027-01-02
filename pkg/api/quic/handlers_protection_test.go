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

	"github.com/jeremyhahn/go-qrdb/internal/protectiontest"
	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// callProtection sends req to srv's handler for method.
func callProtection(t *testing.T, srv *Server, ctx context.Context, method string, req proto.Message) (*pb.ProtectionReport, error) {
	t.Helper()
	payload, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	out, err := srv.handlers[method](ctx, payload)
	if err != nil {
		return nil, err
	}
	report := &pb.ProtectionReport{}
	if err := proto.Unmarshal(out, report); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return report, nil
}

// TestProtectionReports_Served: both methods answer with the whole report, and
// name a subject there is none of.
func TestProtectionReports_Served(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithProtectionReporter(reporter))

	got, err := callProtection(t, srv, t.Context(), "tenant.ProtectionReport", &pb.TenantProtectionReportRequest{TenantId: protectiontest.Tenant})
	if want := grpcapi.ProtectionReportToProto(protectiontest.TenantReport()); err != nil || !proto.Equal(got, want) {
		t.Fatalf("tenant report = %v, %v; want %v", got, err, want)
	}
	got, err = callProtection(t, srv, t.Context(), "volumepool.ProtectionReport", &pb.VolumePoolProtectionReportRequest{Pool: protectiontest.Pool})
	if want := grpcapi.ProtectionReportToProto(protectiontest.PoolReport()); err != nil || !proto.Equal(got, want) {
		t.Fatalf("pool report = %v, %v; want %v", got, err, want)
	}

	if _, err = callProtection(t, srv, t.Context(), "tenant.ProtectionReport", &pb.TenantProtectionReportRequest{TenantId: "absent"}); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("absent tenant: %v, want ErrTenantNotFound", err)
	}
	var noPool *volume.PoolNotFoundError
	if _, err = callProtection(t, srv, t.Context(), "volumepool.ProtectionReport", &pb.VolumePoolProtectionReportRequest{Pool: "absent"}); !errors.As(err, &noPool) {
		t.Fatalf("absent pool: %v, want PoolNotFoundError", err)
	}
}

// TestTenantProtectionReport_Authorization: a tenant's own identity with
// tenant_barrier:status reads the report; one of another tenant, one without
// the permission and a caller without an identity are refused before anything
// is read.
func TestTenantProtectionReport_Authorization(t *testing.T) {
	reporter, sources := protectiontest.NewReporter(t)
	call := func(ctx context.Context, perms ...permission.Permission) error {
		srv := newTestServer(&mockKVService{}, &mockAdminService{},
			WithProtectionReporter(reporter), WithAuthMiddleware(protectiontest.Middleware(perms...)))
		_, err := callProtection(t, srv, ctx, "tenant.ProtectionReport", &pb.TenantProtectionReportRequest{TenantId: protectiontest.Tenant})
		return err
	}
	member := protectiontest.Member(t.Context(), protectiontest.Tenant)
	for name, err := range map[string]error{
		"other tenant":       call(protectiontest.Member(t.Context(), "globex"), permission.TenantBarrierStatus),
		"system tenant":      call(protectiontest.Member(t.Context(), tenantid.System), permission.TenantBarrierStatus),
		"without permission": call(member, permission.TenantsRead, permission.VolumePoolRead),
	} {
		if !errors.Is(err, auth.ErrUnauthorized) {
			t.Errorf("%s: %v; want ErrUnauthorized", name, err)
		}
	}
	if err := call(t.Context(), permission.TenantBarrierStatus); err == nil {
		t.Error("a caller without an identity was answered")
	}
	if n := sources.Reads(); n != 0 {
		t.Fatalf("refused callers reached the reporter's sources %d times", n)
	}
	if err := call(member, permission.TenantBarrierStatus); err != nil {
		t.Fatalf("granted member refused: %v", err)
	}
}

// TestProtectionReports_RefusedRequests: a server without a reporter, or whose
// reporter reads no volume pools, says so; a request that is no message or
// names no subject is refused.
func TestProtectionReports_RefusedRequests(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	served := &Server{protection: reporter}
	garbage := []byte{0xff}
	for name, call := range map[string]func() ([]byte, error){
		"tenant, no reporter": func() ([]byte, error) { return (&Server{}).handleTenantProtectionReport(t.Context(), nil) },
		"pool, no reporter":   func() ([]byte, error) { return (&Server{}).handleVolumePoolProtectionReport(t.Context(), nil) },
		"pool, no pools": func() ([]byte, error) {
			return (&Server{protection: &protection.Reporter{}}).handleVolumePoolProtectionReport(t.Context(), nil)
		},
	} {
		var unset *ServiceNotConfiguredError
		if _, err := call(); !errors.As(err, &unset) {
			t.Errorf("%s: %v; want ServiceNotConfiguredError", name, err)
		}
	}
	for name, handle := range map[string]func(context.Context, []byte) ([]byte, error){
		"tenant": served.handleTenantProtectionReport, "pool": served.handleVolumePoolProtectionReport,
	} {
		var invalid *InvalidArgumentError
		if _, err := handle(t.Context(), nil); !errors.As(err, &invalid) {
			t.Errorf("%s without a name: %v; want InvalidArgumentError", name, err)
		}
		var malformed *UnmarshalError
		if _, err := handle(t.Context(), garbage); !errors.As(err, &malformed) {
			t.Errorf("%s with a malformed payload: %v; want UnmarshalError", name, err)
		}
	}
}
