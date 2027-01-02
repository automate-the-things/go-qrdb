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

package errclass

import (
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

// The refusal of a role that names a reserved permission is a permission
// denial, bare or wrapped by a transport.
func TestClassify_ReservedPermission(t *testing.T) {
	bare := &role.ReservedPermissionError{Permission: "tenants:example", Holder: "example"}
	for _, err := range []error{bare, fmt.Errorf("roles: %w", bare)} {
		if got := Classify(err); got != PermissionDenied {
			t.Errorf("Classify(%T %v) = %v, want %v", err, err, got, PermissionDenied)
		}
	}
}
