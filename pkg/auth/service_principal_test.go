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

package auth

import (
	"slices"
	"testing"
)

func TestNewServicePrincipal_CarriesExactlyItsGrants(t *testing.T) {
	perms := []string{"kv:read", "kv:write"}
	id := NewServicePrincipal("xkms", "system", perms)

	if id.Subject != "qrdb-service:xkms" || id.TenantID != "system" {
		t.Fatalf("identity = %+v, want subject qrdb-service:xkms in tenant system", id)
	}
	if !slices.Equal(id.ScopePermissions, perms) {
		t.Fatalf("ScopePermissions = %v, want %v", id.ScopePermissions, perms)
	}
	if len(id.Roles) != 0 || len(id.RoleBindings) != 0 {
		t.Fatalf("service principal carries roles %v / bindings %v, want none", id.Roles, id.RoleBindings)
	}
	if id.Metadata[ServicePrincipalMetadataKey] != "xkms" {
		t.Fatalf("Metadata = %v, want the principal's name under %q", id.Metadata, ServicePrincipalMetadataKey)
	}

	// The caller's slice is copied: a later write to it grants nothing.
	perms[0] = "admin:status"
	if id.ScopePermissions[0] != "kv:read" {
		t.Fatalf("ScopePermissions aliases the caller's slice: %v", id.ScopePermissions)
	}
}

func TestIsServicePrincipal(t *testing.T) {
	cases := map[string]struct {
		id   *Identity
		want bool
	}{
		"nil":                 {nil, false},
		"constructed":         {NewServicePrincipal("xkms", "system", nil), true},
		"reserved subject":    {&Identity{Subject: ServicePrincipalSubjectPrefix + "x"}, true},
		"marker, any value":   {&Identity{Subject: "alice", Metadata: map[string]string{ServicePrincipalMetadataKey: ""}}, true},
		"ordinary":            {&Identity{Subject: "alice", TenantID: "acme"}, false},
		"prefix without ':'":  {&Identity{Subject: "qrdb-service"}, false},
		"namespace mid-name":  {&Identity{Subject: "x-qrdb-service:y"}, false},
		"other metadata only": {&Identity{Subject: "alice", Metadata: map[string]string{"auth_source": "on_behalf"}}, false},
	}
	for name, tc := range cases {
		if got := IsServicePrincipal(tc.id); got != tc.want {
			t.Errorf("%s: IsServicePrincipal = %v, want %v", name, got, tc.want)
		}
	}
}
