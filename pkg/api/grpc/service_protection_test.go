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
	"google.golang.org/protobuf/proto"

	"github.com/jeremyhahn/go-qrdb/internal/protectiontest"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestProtectionReports_Served: both calls answer over a real connection with
// the whole report.
func TestProtectionReports_Served(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	client, cleanup := startTestServerFull(t, WithProtectionReporter(reporter))
	defer cleanup()

	got, err := client.TenantProtectionReport(t.Context(), &pb.TenantProtectionReportRequest{TenantId: protectiontest.Tenant})
	if want := ProtectionReportToProto(protectiontest.TenantReport()); err != nil || !proto.Equal(got, want) {
		t.Fatalf("tenant report = %v, %v; want %v", got, err, want)
	}
	got, err = client.VolumePoolProtectionReport(t.Context(), &pb.VolumePoolProtectionReportRequest{Pool: protectiontest.Pool})
	if want := ProtectionReportToProto(protectiontest.PoolReport()); err != nil || !proto.Equal(got, want) {
		t.Fatalf("pool report = %v, %v; want %v", got, err, want)
	}

	_, err = client.TenantProtectionReport(t.Context(), &pb.TenantProtectionReportRequest{TenantId: "absent"})
	requireCode(t, err, codes.NotFound)
	_, err = client.VolumePoolProtectionReport(t.Context(), &pb.VolumePoolProtectionReportRequest{Pool: "absent"})
	requireCode(t, err, codes.NotFound)
	_, err = client.TenantProtectionReport(t.Context(), &pb.TenantProtectionReportRequest{})
	requireCode(t, err, codes.InvalidArgument)
	_, err = client.VolumePoolProtectionReport(t.Context(), &pb.VolumePoolProtectionReportRequest{})
	requireCode(t, err, codes.InvalidArgument)
}

// TestTenantProtectionReport_Authorization: a tenant's own identity with
// tenant_barrier:status reads the report; one of another tenant, one without
// the permission and a caller without an identity are refused before anything
// is read.
func TestTenantProtectionReport_Authorization(t *testing.T) {
	reporter, sources := protectiontest.NewReporter(t)
	granted := &qrdbServiceServer{protection: reporter, authMW: protectiontest.Middleware(permission.TenantBarrierStatus)}
	ungranted := &qrdbServiceServer{protection: reporter, authMW: protectiontest.Middleware(permission.TenantsRead, permission.VolumePoolRead)}
	member := protectiontest.Member(t.Context(), protectiontest.Tenant)
	req := &pb.TenantProtectionReportRequest{TenantId: protectiontest.Tenant}

	for name, call := range map[string]struct {
		srv  *qrdbServiceServer
		ctx  context.Context
		code codes.Code
	}{
		"other tenant":       {granted, protectiontest.Member(t.Context(), "globex"), codes.PermissionDenied},
		"system tenant":      {granted, protectiontest.Member(t.Context(), tenantid.System), codes.PermissionDenied},
		"without permission": {ungranted, member, codes.PermissionDenied},
		"without identity":   {granted, t.Context(), codes.Unauthenticated},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := call.srv.TenantProtectionReport(call.ctx, req)
			requireCode(t, err, call.code)
		})
	}
	if n := sources.Reads(); n != 0 {
		t.Fatalf("refused callers reached the reporter's sources %d times", n)
	}
	if _, err := granted.TenantProtectionReport(member, req); err != nil {
		t.Fatalf("granted member refused: %v", err)
	}
}

// TestProtectionReports_NotConfigured: a server without a reporter, or whose
// reporter reads no volume pools, says so.
func TestProtectionReports_NotConfigured(t *testing.T) {
	_, err := (&qrdbServiceServer{}).TenantProtectionReport(t.Context(), &pb.TenantProtectionReportRequest{TenantId: "acme"})
	requireCode(t, err, codes.Unimplemented)
	for _, reporter := range []*protection.Reporter{nil, {}} {
		srv := &qrdbServiceServer{protection: reporter}
		_, err := srv.VolumePoolProtectionReport(t.Context(), &pb.VolumePoolProtectionReportRequest{Pool: "fast"})
		requireCode(t, err, codes.Unimplemented)
	}
}

// TestProtectionReportToProto_LeavesOutWhatIsNotStated: a value the report
// does not state is absent, not false.
func TestProtectionReportToProto_LeavesOutWhatIsNotStated(t *testing.T) {
	got := ProtectionReportToProto(&protection.Report{})
	if got.Encrypted != nil || got.RaftLog != nil || got.Credentials != nil {
		t.Fatalf("report = %v; want no encrypted, raft_log or credentials", got)
	}
	got = ProtectionReportToProto(&protection.Report{Encrypted: new(false), RaftLog: &protection.RaftLogProtection{}})
	if got.Encrypted == nil || got.GetEncrypted() || got.RaftLog == nil || got.RaftLog.GetEncrypted() {
		t.Fatalf("report = %v; want encrypted and raft_log stated as false", got)
	}
}
