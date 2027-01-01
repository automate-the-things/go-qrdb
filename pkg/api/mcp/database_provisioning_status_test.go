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

package mcp

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A create refused a provisioning permission (databases:create_raft,
// databases:create_volume) answers as the refusal's own class, as the entry
// check's refusal would: a missing grant is permission denied, and an audit
// sink that could not record the refusal is unavailable -- never an internal
// error.
func TestProvisioningDenied_AnswersAsTheRefusal(t *testing.T) {
	denied := &service.ProvisioningDeniedError{TenantID: "acme", Database: "db", Permission: permission.DatabasesCreateRaft, Err: auth.ErrUnauthorized}
	unrecorded := &service.ProvisioningDeniedError{TenantID: "acme", Database: "db", Permission: permission.DatabasesCreateVolume,
		Err: &audit.GateError{Component: "authorize", Err: errors.New("sink down")}}
	if got := ServiceErrorCode(denied); got != wire.CodePermissionDenied {
		t.Errorf("missing grant: status = %v, want wire.CodePermissionDenied", got)
	}
	if got := ServiceErrorCode(unrecorded); got != wire.CodeUnavailable {
		t.Errorf("unrecorded refusal: status = %v, want wire.CodeUnavailable", got)
	}
}
