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

package planner_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/planner"
)

// TestFieldNotFoundError verifies the message includes field and entity type.
func TestFieldNotFoundError(t *testing.T) {
	err := &planner.FieldNotFoundError{
		Field:      "Email",
		EntityType: "planner_test.testEntity",
	}

	want := "planner: field Email not found on entity type planner_test.testEntity"
	if err.Error() != want {
		t.Errorf("FieldNotFoundError.Error() = %q, want %q", err.Error(), want)
	}
}
