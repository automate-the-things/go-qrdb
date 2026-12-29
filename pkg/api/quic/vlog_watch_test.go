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

package quic

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog/vlogtest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// TestVlogWatches_BelongToOneTenant drives the watch methods and vlog.Cosign
// through the method gate against the real LogService: an Admin creates the
// watch and an Operator cosigns under it, a role without the permission is
// refused, and an Admin of a second tenant neither sees, deletes nor cosigns
// under the first tenant's watch.
func TestVlogWatches_BelongToOneTenant(t *testing.T) {
	roles := authtest.BuiltInRoles(t, "acme", "globex")
	log := vlogtest.NewLog(t, "log.example.com", "a")
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithLogService(servicetest.NewLogService(t)),
		WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles))))
	// call returns the refusal of the gate or of the handler, and decodes an
	// answer into out.
	call := func(tenantID, roleName, method string, in, out any) error {
		t.Helper()
		id := &auth.Identity{Subject: roleName + "-caller", TenantID: tenantID, Roles: []string{role.SystemRoleID(tenantID, roleName)}}
		ctx := tenant.WithDatabase(tenant.WithTenantID(auth.WithIdentity(context.Background(), id), tenantID), "ledger")
		if err := srv.authorize(ctx, method); err != nil {
			return err
		}
		b, err := vlogCall(t, srv, ctx, method, vlogJSON(t, in))
		if err != nil {
			return err
		}
		if err := json.Unmarshal(b, out); err != nil {
			t.Fatalf("%s: decode: %v", method, err)
		}
		return nil
	}
	requireUnauthorized := func(what string, err error) {
		t.Helper()
		if authmw.ClassifyAuthError(err) != authmw.AuthFailureUnauthorized {
			t.Fatalf("%s = %v, want an authorization refusal", what, err)
		}
	}
	requireNotFound := func(what string, err error) {
		t.Helper()
		if code, _ := mapServiceError(err); err == nil || code != wire.StatusNotFound {
			t.Fatalf("%s = %v, status %d; want %d", what, err, code, wire.StatusNotFound)
		}
	}
	create := vlogwire.WatchCreateRequest{
		Origin: log.Origin, LogKeyName: vlogtest.LogKeyName, LogKeys: [][]byte{log.PublicKey()},
		Cosigners: []vlog.WatchCosigner{{Name: "node.example.com"}},
	}
	remove := vlogwire.WatchDeleteRequest{Origin: log.Origin}
	cosign := vlogwire.CosignRequest{Checkpoint: log.Checkpoint(t, 1)}
	var (
		created vlog.Watch
		list    vlogwire.WatchListResult
		signed  vlogwire.CosignResult
		deleted vlogwire.WatchDeleteResult
	)

	requireUnauthorized("vlog.WatchCreate by an Operator", call("acme", role.RoleNameOperator, "vlog.WatchCreate", create, &created))
	if err := call("acme", role.RoleNameAdmin, "vlog.WatchCreate", create, &created); err != nil {
		t.Fatalf("vlog.WatchCreate: %v", err)
	}
	requireUnauthorized("vlog.Cosign by a User", call("acme", role.RoleNameUser, "vlog.Cosign", cosign, &signed))

	requireNotFound("vlog.Cosign by another tenant", call("globex", role.RoleNameAdmin, "vlog.Cosign", cosign, &signed))
	requireNotFound("vlog.WatchDelete by another tenant", call("globex", role.RoleNameAdmin, "vlog.WatchDelete", remove, &deleted))
	if err := call("globex", role.RoleNameAdmin, "vlog.WatchList", vlogwire.WatchListRequest{}, &list); err != nil || len(list.Watches) != 0 {
		t.Fatalf("vlog.WatchList by another tenant = %+v, %v; want none", list, err)
	}

	if err := call("acme", role.RoleNameOperator, "vlog.Cosign", cosign, &signed); err != nil {
		t.Fatalf("vlog.Cosign: %v", err)
	}
	vlogtest.VerifyCosigned(t, created, cosign.Checkpoint, signed.Signatures)
	if err := call("acme", role.RoleNameAdmin, "vlog.WatchDelete", remove, &deleted); err != nil {
		t.Fatalf("vlog.WatchDelete: %v", err)
	}
}
