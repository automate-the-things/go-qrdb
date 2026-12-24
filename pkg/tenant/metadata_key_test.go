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

import "testing"

// TestMetadataKey proves the exported key is the one the service stores a
// tenant's metadata record under, so a reader outside the package (the host
// role seeder's record guard) reads the same key GetTenant does.
func TestMetadataKey(t *testing.T) {
	if got, want := MetadataKey("acme"), metadataPrefix+"acme"; got != want {
		t.Fatalf("MetadataKey(acme) = %q, want %q", got, want)
	}
	if got := MetadataKey("acme"); got != "__sys:tenants/acme" {
		t.Fatalf("MetadataKey(acme) = %q, want __sys:tenants/acme", got)
	}
}
