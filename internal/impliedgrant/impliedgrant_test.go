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

package impliedgrant

import (
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

func heldBy(perms ...permission.Permission) func(permission.Permission) bool {
	set := make(map[permission.Permission]struct{}, len(perms))
	for _, p := range perms {
		set[p] = struct{}{}
	}
	return func(p permission.Permission) bool { return permission.Granted(set, p) }
}

// users:create implies admin:capabilities, and nothing else implies
// anything: the grant is one-way and confined to that one permission.
func TestImplied(t *testing.T) {
	if got := Implied(heldBy(permission.UsersCreate)); !slices.Equal(got, []permission.Permission{permission.AdminCapabilities}) {
		t.Fatalf("users:create implies %v; want [admin:capabilities]", got)
	}
	if got := Implied(heldBy(permission.Permission("users:*"))); !slices.Equal(got, []permission.Permission{permission.AdminCapabilities}) {
		t.Fatalf("users:* implies %v; want [admin:capabilities]", got)
	}
	for _, held := range [][]permission.Permission{
		nil,
		{permission.AdminCapabilities},
		{permission.UsersCreate, permission.AdminCapabilities},
		{permission.UsersRead, permission.UsersDelete, permission.AdminStatus},
	} {
		if got := Implied(heldBy(held...)); got != nil {
			t.Fatalf("%v implies %v; want nothing", held, got)
		}
	}
}

// The returned slice is the caller's: changing it does not change what the
// next call grants.
func TestImplied_ReturnsAFreshSlice(t *testing.T) {
	got := Implied(heldBy(permission.UsersCreate))
	got[0] = permission.Permission("*:*")
	if again := Implied(heldBy(permission.UsersCreate)); !slices.Equal(again, []permission.Permission{permission.AdminCapabilities}) {
		t.Fatalf("after the caller changed its slice, users:create implies %v", again)
	}
	by := Implying(permission.AdminCapabilities)
	by[0] = permission.Permission("*:*")
	if again := Implying(permission.AdminCapabilities); !slices.Equal(again, []permission.Permission{permission.UsersCreate}) {
		t.Fatalf("after the caller changed its slice, admin:capabilities is implied by %v", again)
	}
}

// Implying is the inverse of the table: only admin:capabilities is implied,
// and only by users:create.
func TestImplying(t *testing.T) {
	if got := Implying(permission.AdminCapabilities); !slices.Equal(got, []permission.Permission{permission.UsersCreate}) {
		t.Fatalf("admin:capabilities is implied by %v; want [users:create]", got)
	}
	for _, p := range []permission.Permission{permission.UsersCreate, permission.UsersRead, permission.AdminStatus} {
		if got := Implying(p); got != nil {
			t.Fatalf("%s is implied by %v; want nothing", p, got)
		}
	}
}

// With appends the implied grants and leaves its input alone.
func TestWith(t *testing.T) {
	in := []permission.Permission{permission.UsersCreate}
	got := With(in)
	if want := []permission.Permission{permission.UsersCreate, permission.AdminCapabilities}; !slices.Equal(got, want) {
		t.Fatalf("With(%v) = %v; want %v", in, got, want)
	}
	if len(in) != 1 || in[0] != permission.UsersCreate {
		t.Fatalf("With changed its input: %v", in)
	}
	if got := With([]permission.Permission{permission.UsersRead}); !slices.Equal(got, []permission.Permission{permission.UsersRead}) {
		t.Fatalf("With(users:read) = %v; want [users:read]", got)
	}
}
