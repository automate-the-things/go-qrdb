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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// TestVlogRotateKey_RotatesTheRealLog calls qrdb_vlog_rotate_key over a
// started MCP server against the real LogService: an Admin is refused, an
// Operator rotates, the checkpoint signed after names the new key, and the one
// signed before still verifies under the key it named.
func TestVlogRotateKey_RotatesTheRealLog(t *testing.T) {
	svc := servicetest.NewLogService(t)
	key1 := servicetest.SeedSignedLog(t, svc, "acme", tenant.DefaultDatabase, "ledger")
	f := newVlogFixtureOver(t, svc)
	f.as(roleIdentity("acme", role.RoleNameOperator))
	sign := func() []byte {
		t.Helper()
		var signed vlogwire.SignHeadResult
		vlogDecode(t, f.call(t, "qrdb_vlog_sign_head", map[string]any{"log": "ledger"}), nil, &signed)
		return signed.Checkpoint
	}
	rotate := map[string]any{"log": "ledger", "signing_key_type": "ed25519"}

	before := sign()
	f.as(roleIdentity("acme", role.RoleNameAdmin))
	wantToolCode(t, "Admin rotation", f.call(t, "qrdb_vlog_rotate_key", rotate), wire.CodePermissionDenied)
	f.as(roleIdentity("acme", role.RoleNameOperator))
	var rotated vlogwire.RotateKeyResult
	vlogDecode(t, f.call(t, "qrdb_vlog_rotate_key", rotate), nil, &rotated)
	if rotated.Key.Version != key1.Version+1 {
		t.Fatalf("rotated key version = %d, want %d", rotated.Key.Version, key1.Version+1)
	}
	wantOK(t, "append", f.call(t, "qrdb_vlog_append", map[string]any{"log": "ledger", "entries": []any{"c2Vjb25k"}}))
	after := sign()

	servicetest.RequireHeadSignedBy(t, servicetest.LogOrigin, after, vlog.HeadKey{Version: rotated.Key.Version, PublicKey: rotated.Key.PublicKey})
	servicetest.RequireHeadSignedBy(t, servicetest.LogOrigin, before, key1)
}
