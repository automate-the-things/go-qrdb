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

// Every namespace ComposeNamespace builds -- whatever the tenant id and
// database -- is recognised, so no tenant database can fall outside it.
func TestNamespaceOf_RecognisesEveryComposedNamespace(t *testing.T) {
	for _, pair := range [][2]string{{"acme", "app"}, {"", ""}, {"t:x", "d"}, {"__sys:odd", "db"}, {"a.b", "c-d_e"}} {
		ns := ComposeNamespace(pair[0], pair[1])
		got, ok := tenantid.NamespaceOf([]byte(ns + "any/key"))
		if !ok || string(got) != ns {
			t.Errorf("tenantid.NamespaceOf(%q+key) = %q, %v; want %q", ns, got, ok, ns)
		}
	}
}
