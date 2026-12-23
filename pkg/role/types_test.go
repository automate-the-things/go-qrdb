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

package role

import (
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

func TestRole_JSONEmptyPermissions(t *testing.T) {
	original := &Role{
		ID:          "test-uuid",
		Name:        "empty",
		TenantID:    "system",
		Permissions: []permission.Permission{},
		System:      false,
	}

	data, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var decoded Role
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	if decoded.Permissions == nil {
		t.Fatal("expected non-nil empty Permissions")
	}
	if len(decoded.Permissions) != 0 {
		t.Errorf("Permissions length: got %d, want 0", len(decoded.Permissions))
	}
}
