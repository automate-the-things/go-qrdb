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

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// TestSORefusals_RoundTripTyped: the refusal the server encodes (errclass)
// decodes on the MCP client as the typed errors sdk/go re-exports, the
// conflict's tenant included (go-qrdb#1129).
func TestSORefusals_RoundTripTyped(t *testing.T) {
	for _, sent := range []error{&auth.SORoleRequiredError{}, &auth.SORoleConflictError{TenantID: "t1"}} {
		reason, md, ok := errclass.Refusal(sent)
		if !ok {
			t.Fatalf("errclass.Refusal(%T) did not classify", sent)
		}
		got := mapToolError("qrdb_role_assign", &wire.ErrorPayload{
			Code: wire.CodePermissionDenied, Message: sent.Error(), Reason: reason, Metadata: md,
		})
		switch want := sent.(type) {
		case *auth.SORoleRequiredError:
			var e *auth.SORoleRequiredError
			if !errors.As(got, &e) {
				t.Fatalf("mapToolError() = %T %v, want *SORoleRequiredError", got, got)
			}
		case *auth.SORoleConflictError:
			var e *auth.SORoleConflictError
			if !errors.As(got, &e) || e.TenantID != want.TenantID {
				t.Fatalf("mapToolError() = %T %v, want *SORoleConflictError for %s", got, got, want.TenantID)
			}
		}
	}
}
