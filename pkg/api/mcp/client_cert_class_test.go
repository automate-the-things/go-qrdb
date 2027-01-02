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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestClientCertRequired_IsUnauthenticated: a share-claim tool refused for want
// of a verified client certificate answers the authentication class, as the
// same refusal does on every other transport — including when it arrives in
// the ToolError wrapper the tool actually returns.
func TestClientCertRequired_IsUnauthenticated(t *testing.T) {
	for _, err := range []error{
		&service.ClientCertRequiredError{},
		&ToolError{Tool: "qrdb_barrier_share_claim_begin", Err: &service.ClientCertRequiredError{}},
	} {
		if got := ServiceErrorCode(err); got != wire.CodeUnauthenticated {
			t.Errorf("ServiceErrorCode(%T) = %v, want UNAUTHENTICATED", err, got)
		}
	}
}
