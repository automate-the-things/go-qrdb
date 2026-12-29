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

//go:build qrdb_vlog

package grpc

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog/vlogtest"
)

// TestVlogWatches_BelongToOneTenant drives the watch methods and VlogCosign
// through the authorization interceptor against the real LogService: an Admin
// creates the watch and an Operator cosigns under it, a role without the
// permission is refused, and an Admin of a second tenant neither sees, deletes
// nor cosigns under the first tenant's watch.
func TestVlogWatches_BelongToOneTenant(t *testing.T) {
	const other = "globex"
	roles := authtest.BuiltInRoles(t, vlogTestTenant, other)
	svc := servicetest.NewLogService(t)
	log := vlogtest.NewLog(t, "log.example.com", "a")
	call := func(tenantID, roleName, method string, req any) (any, error) {
		t.Helper()
		return invokeVlogIn(t, roles, tenantID, roleName, vlogMethodNamed(t, method, req), svc)
	}
	create := &pb.VlogWatchCreateRequest{
		Origin: log.Origin, LogKeyName: vlogtest.LogKeyName, LogKeys: [][]byte{log.PublicKey()},
		Cosigners: []*pb.VlogWatchCosigner{{Name: "node.example.com"}},
	}
	remove := &pb.VlogWatchDeleteRequest{Origin: log.Origin}
	cosign := &pb.VlogCosignRequest{Checkpoint: log.Checkpoint(t, 1)}

	if _, err := call(vlogTestTenant, role.RoleNameOperator, "VlogWatchCreate", create); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("VlogWatchCreate by an Operator = %v, want PermissionDenied", err)
	}
	created, err := call(vlogTestTenant, role.RoleNameAdmin, "VlogWatchCreate", create)
	if err != nil {
		t.Fatalf("VlogWatchCreate: %v", err)
	}
	if _, err := call(vlogTestTenant, role.RoleNameUser, "VlogCosign", cosign); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("VlogCosign by a User = %v, want PermissionDenied", err)
	}

	if _, err := call(other, role.RoleNameAdmin, "VlogCosign", cosign); status.Code(err) != codes.NotFound {
		t.Fatalf("VlogCosign by another tenant = %v, want NotFound", err)
	}
	if _, err := call(other, role.RoleNameAdmin, "VlogWatchDelete", remove); status.Code(err) != codes.NotFound {
		t.Fatalf("VlogWatchDelete by another tenant = %v, want NotFound", err)
	}
	if list, err := call(other, role.RoleNameAdmin, "VlogWatchList", &pb.VlogWatchListRequest{}); err != nil || len(list.(*pb.VlogWatchListResponse).GetWatches()) != 0 {
		t.Fatalf("VlogWatchList by another tenant = %v, %v; want none", list, err)
	}

	signed, err := call(vlogTestTenant, role.RoleNameOperator, "VlogCosign", cosign)
	if err != nil {
		t.Fatalf("VlogCosign: %v", err)
	}
	cosigner := created.(*pb.VlogWatchCreateResponse).GetWatch().GetCosigners()[0]
	vlogtest.VerifyCosigned(t, log.Watch(vlog.WatchCosigner{Name: cosigner.GetName(), Type: vlog.SignatureType(cosigner.GetType()), PublicKey: cosigner.GetPublicKey()}),
		cosign.GetCheckpoint(), signed.(*pb.VlogCosignResponse).GetSignatures())
	if _, err := call(vlogTestTenant, role.RoleNameAdmin, "VlogWatchDelete", remove); err != nil {
		t.Fatalf("VlogWatchDelete: %v", err)
	}
}
