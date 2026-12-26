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

package tenant

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestIsSystemTenantAgreesWithFromContextFallback proves the predicate's
// empty-string case matches FromContext's documented fallback: a context
// with no bound tenant resolves to tenantid.System, so IsSystemTenant must
// treat "" as system-scoped or the two would disagree on the same input.
func TestIsSystemTenantAgreesWithFromContextFallback(t *testing.T) {
	if !tenantid.IsSystem("") {
		t.Fatal("tenantid.IsSystem(\"\") = false, want true to agree with FromContext's empty-context fallback")
	}
}
