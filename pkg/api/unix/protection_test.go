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

package unix

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/jeremyhahn/go-qrdb/internal/protectiontest"
	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
)

// TestProtectionReports_Served: both reads answer over the socket with the
// whole report.
func TestProtectionReports_Served(t *testing.T) {
	reporter, _ := protectiontest.NewReporter(t)
	socketPath, tlsCfg := tempSocketPath(t), selfSignedTLSConfig(t)
	srv := NewServer(newMockKVService(), &mockAdminService{}, socketPath, WithProtectionReporter(reporter), WithTLS(tlsCfg))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()
	conn := dialUnixTLS(t, socketPath, tlsCfg)
	defer func() { _ = conn.Close() }()
	client := pb.NewQRDBServiceClient(conn)

	got, err := client.TenantProtectionReport(t.Context(), &pb.TenantProtectionReportRequest{TenantId: protectiontest.Tenant})
	if want := grpcpkg.ProtectionReportToProto(protectiontest.TenantReport()); err != nil || !proto.Equal(got, want) {
		t.Fatalf("tenant report = %v, %v; want %v", got, err, want)
	}
	got, err = client.VolumePoolProtectionReport(t.Context(), &pb.VolumePoolProtectionReportRequest{Pool: protectiontest.Pool})
	if want := grpcpkg.ProtectionReportToProto(protectiontest.PoolReport()); err != nil || !proto.Equal(got, want) {
		t.Fatalf("pool report = %v, %v; want %v", got, err, want)
	}
}
