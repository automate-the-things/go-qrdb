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

package mcp

import (
	"encoding/base64"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog/vlogtest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// TestVlogWatches_BelongToOneTenant calls the watch tools and qrdb_vlog_cosign
// over a started MCP server against the real LogService: an Admin creates the
// watch and an Operator cosigns under it, a role without the permission is
// refused, and an Admin of a second tenant neither sees, deletes nor cosigns
// under the first tenant's watch.
func TestVlogWatches_BelongToOneTenant(t *testing.T) {
	f := newVlogFixtureOver(t, servicetest.NewLogService(t))
	log := vlogtest.NewLog(t, "log.example.com", "a")
	checkpoint := log.Checkpoint(t, 1)
	create := map[string]any{
		"origin": log.Origin, "log_key_name": vlogtest.LogKeyName,
		"log_keys":  []any{base64.StdEncoding.EncodeToString(log.PublicKey())},
		"cosigners": []any{map[string]any{"name": "node.example.com"}},
	}
	remove := map[string]any{"origin": log.Origin}
	cosign := map[string]any{"checkpoint": base64.StdEncoding.EncodeToString(checkpoint)}

	f.as(roleIdentity("acme", role.RoleNameOperator))
	wantToolCode(t, "watch create by an Operator", f.call(t, "qrdb_vlog_watch_create", create), wire.CodePermissionDenied)
	f.as(roleIdentity("acme", role.RoleNameAdmin))
	var created vlog.Watch
	vlogDecode(t, f.call(t, "qrdb_vlog_watch_create", create), nil, &created)
	f.as(roleIdentity("acme", role.RoleNameUser))
	wantToolCode(t, "cosign by a User", f.call(t, "qrdb_vlog_cosign", cosign), wire.CodePermissionDenied)

	f.as(roleIdentity("globex", role.RoleNameAdmin))
	wantToolCode(t, "cosign by another tenant", f.call(t, "qrdb_vlog_cosign", cosign), wire.CodeNotFound)
	wantToolCode(t, "watch delete by another tenant", f.call(t, "qrdb_vlog_watch_delete", remove), wire.CodeNotFound)
	var list vlogwire.WatchListResult
	vlogDecode(t, f.call(t, "qrdb_vlog_watch_list", map[string]any{}), nil, &list)
	if len(list.Watches) != 0 {
		t.Fatalf("watches of another tenant = %+v, want none", list.Watches)
	}

	f.as(roleIdentity("acme", role.RoleNameOperator))
	var signed vlogwire.CosignResult
	vlogDecode(t, f.call(t, "qrdb_vlog_cosign", cosign), nil, &signed)
	vlogtest.VerifyCosigned(t, created, checkpoint, signed.Signatures)
	f.as(roleIdentity("acme", role.RoleNameAdmin))
	wantOK(t, "watch delete", f.call(t, "qrdb_vlog_watch_delete", remove))
}
