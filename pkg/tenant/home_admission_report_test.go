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

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// TestAdmittedHomeStore_ReportsTheBarrierStore: the admitted home store, and
// the namespaced home store over it, report what the tenant barrier's KV
// store under them reports; an entry that cannot be resolved reports none.
func TestAdmittedHomeStore_ReportsTheBarrierStore(t *testing.T) {
	f, store := admittedHomeFixture(t, &countingAdmission{})
	if !kvstore.HasGuardedBatch(store) {
		t.Fatal("home store over a batching barrier reports no guarded batch")
	}
	homes := newTestLocalHomes(t, f.reg, WithHomeAdmission(&countingAdmission{}))
	ghost := &admittedHomeStore{homes: homes, tenantID: "ghost"}
	if ghost.HasGuardedBatch() {
		t.Fatal("an unresolvable tenant reports a guarded batch")
	}
}
