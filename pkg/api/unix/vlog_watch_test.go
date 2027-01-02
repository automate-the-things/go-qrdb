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

package unix

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog/vlogtest"
)

// TestVlogWatches_OverTheSocketBelongToOneTenant drives the watch methods and
// VlogCosign over the socket against the real LogService: an Admin creates the
// watch and an Operator cosigns under it, a role without the permission is
// refused, and an Admin of a second tenant neither sees, deletes nor cosigns
// under the first tenant's watch.
func TestVlogWatches_OverTheSocketBelongToOneTenant(t *testing.T) {
	svc := servicetest.NewLogService(t)
	log := vlogtest.NewLog(t, "log.example.com", "a")
	admin, adminCtx := vlogClientAs(t, svc, role.RoleNameAdmin)
	operator, operatorCtx := vlogClientAs(t, svc, role.RoleNameOperator)
	user, userCtx := vlogClientAs(t, svc, role.RoleNameUser)
	other, otherCtx := vlogClientIn(t, svc, "globex", role.RoleNameAdmin)
	create := &pb.VlogWatchCreateRequest{
		Origin: log.Origin, LogKeyName: vlogtest.LogKeyName, LogKeys: [][]byte{log.PublicKey()},
		Cosigners: []*pb.VlogWatchCosigner{{Name: "node.example.com"}},
	}
	remove := &pb.VlogWatchDeleteRequest{Origin: log.Origin}
	cosign := &pb.VlogCosignRequest{Checkpoint: log.Checkpoint(t, 1)}

	if _, err := operator.VlogWatchCreate(operatorCtx, create); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("VlogWatchCreate by an Operator = %v, want PermissionDenied", err)
	}
	created, err := admin.VlogWatchCreate(adminCtx, create)
	if err != nil {
		t.Fatalf("VlogWatchCreate: %v", err)
	}
	if _, err := user.VlogCosign(userCtx, cosign); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("VlogCosign by a User = %v, want PermissionDenied", err)
	}

	if _, err := other.VlogCosign(otherCtx, cosign); status.Code(err) != codes.NotFound {
		t.Fatalf("VlogCosign by another tenant = %v, want NotFound", err)
	}
	if _, err := other.VlogWatchDelete(otherCtx, remove); status.Code(err) != codes.NotFound {
		t.Fatalf("VlogWatchDelete by another tenant = %v, want NotFound", err)
	}
	if list, err := other.VlogWatchList(otherCtx, &pb.VlogWatchListRequest{}); err != nil || len(list.GetWatches()) != 0 {
		t.Fatalf("VlogWatchList by another tenant = %v, %v; want none", list, err)
	}

	signed, err := operator.VlogCosign(operatorCtx, cosign)
	if err != nil {
		t.Fatalf("VlogCosign: %v", err)
	}
	cosigner := created.GetWatch().GetCosigners()[0]
	vlogtest.VerifyCosigned(t, log.Watch(vlog.WatchCosigner{Name: cosigner.GetName(), Type: vlog.SignatureType(cosigner.GetType()), PublicKey: cosigner.GetPublicKey()}),
		cosign.GetCheckpoint(), signed.GetSignatures())
	if _, err := admin.VlogWatchDelete(adminCtx, remove); err != nil {
		t.Fatalf("VlogWatchDelete: %v", err)
	}
}
