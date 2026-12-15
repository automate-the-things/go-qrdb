// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package permission

import (
	"slices"
	"testing"
)

// admin:capabilities is also granted by users:create, and that is the whole
// table: no other permission gains an alternate grant without a test naming it.
func TestAlsoGrantedBy(t *testing.T) {
	if got := AlsoGrantedBy(AdminCapabilities); !slices.Equal(got, []Permission{UsersCreate}) {
		t.Fatalf("AlsoGrantedBy(%s) = %v; want [%s]", AdminCapabilities, got, UsersCreate)
	}
	if len(alsoGrantedBy) != 1 {
		t.Fatalf("alsoGrantedBy has %d entries; want 1 (admin:capabilities)", len(alsoGrantedBy))
	}
	for _, p := range []Permission{UsersCreate, AdminStatus, AdminHealth, Permission("")} {
		if got := AlsoGrantedBy(p); got != nil {
			t.Fatalf("AlsoGrantedBy(%q) = %v; want nil", p, got)
		}
	}
	// Every alternate is a declared permission, never the one it grants.
	for p, alts := range alsoGrantedBy {
		for _, alt := range alts {
			if _, err := LookupScope(alt); alt == p || err != nil {
				t.Fatalf("alsoGrantedBy[%s] names %q; want a declared, different permission", p, alt)
			}
		}
	}
}
