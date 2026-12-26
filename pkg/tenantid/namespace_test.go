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

package tenantid

import "testing"

func TestNamespaceOf(t *testing.T) {
	tests := []struct {
		key, want string
		ok        bool
	}{
		{"acme/app/k", "acme/app/", true},
		{"acme/app/", "acme/app/", true},
		{"system/system/x/y", "system/system/", true},
		{"__sys:cluster/features/nodes/1", "__sys:cluster/features/", true}, // looks namespaced: kept
		{"__sys:users/42", "", false},
		{"plain", "", false},
		{"acme/app", "", false},
		{"/app/k", "", false},
		{"acme//k", "", false},
		{"", "", false},
	}
	for _, tt := range tests {
		got, ok := NamespaceOf([]byte(tt.key))
		if ok != tt.ok || string(got) != tt.want {
			t.Errorf("NamespaceOf(%q) = %q, %v; want %q, %v", tt.key, got, ok, tt.want, tt.ok)
		}
	}
}
