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

package rest

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog/vlogtest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// TestVlogWatches_BelongToOneTenant drives the watch routes and the cosign
// route through the authorization middleware against the real LogService: an
// Admin creates the watch and an Operator cosigns under it, a role without the
// permission is refused, and an Admin of a second tenant neither sees, deletes
// nor cosigns under the first tenant's watch.
func TestVlogWatches_BelongToOneTenant(t *testing.T) {
	const other = "globex"
	roles := authtest.BuiltInRoles(t, vlogRESTTenant, other)
	svc := servicetest.NewLogService(t)
	log := vlogtest.NewLog(t, "log.example.com", "a")
	// call sends in to the named route, requires status, and decodes the
	// answer into out when out is not nil.
	call := func(tenantID, roleName, route string, in any, wantStatus int, out any) {
		t.Helper()
		body, err := json.Marshal(in)
		if err != nil {
			t.Fatalf("%s: encode: %v", route, err)
		}
		rt := vlogRouteNamed(t, route)
		rt.body = string(body)
		rec := serveVlogIn(t, roles, tenantID, roleName, rt, svc)
		if rec.Code != wantStatus {
			t.Fatalf("%s by %s of %s: status = %d body=%q, want %d", route, roleName, tenantID, rec.Code, rec.Body.String(), wantStatus)
		}
		if out != nil {
			if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
				t.Fatalf("%s: decode: %v", route, err)
			}
		}
	}
	create := vlogwire.WatchCreateRequest{
		Origin: log.Origin, LogKeyName: vlogtest.LogKeyName, LogKeys: [][]byte{log.PublicKey()},
		Cosigners: []vlog.WatchCosigner{{Name: "node.example.com"}},
	}
	remove := vlogwire.WatchDeleteRequest{Origin: log.Origin}
	cosign := vlogwire.CosignRequest{Checkpoint: log.Checkpoint(t, 1)}

	call(vlogRESTTenant, role.RoleNameOperator, "watch-create", create, http.StatusForbidden, nil)
	var created vlog.Watch
	call(vlogRESTTenant, role.RoleNameAdmin, "watch-create", create, http.StatusOK, &created)
	call(vlogRESTTenant, role.RoleNameUser, "cosign", cosign, http.StatusForbidden, nil)

	call(other, role.RoleNameAdmin, "cosign", cosign, http.StatusNotFound, nil)
	call(other, role.RoleNameAdmin, "watch-delete", remove, http.StatusNotFound, nil)
	var list vlogwire.WatchListResult
	call(other, role.RoleNameAdmin, "watch-list", nil, http.StatusOK, &list)
	if len(list.Watches) != 0 {
		t.Fatalf("watches of another tenant = %+v, want none", list.Watches)
	}

	var signed vlogwire.CosignResult
	call(vlogRESTTenant, role.RoleNameOperator, "cosign", cosign, http.StatusOK, &signed)
	vlogtest.VerifyCosigned(t, created, cosign.Checkpoint, signed.Signatures)
	call(vlogRESTTenant, role.RoleNameAdmin, "watch-delete", remove, http.StatusOK, nil)
}
