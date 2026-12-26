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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
)

// TestClassify_EnrollmentClosed: an anonymous registration after enrollment
// closed is a permission refusal on every transport, matching the
// sealed-window gate's own answer, not the internal error an unclassified
// error gets.
func TestClassify_EnrollmentClosed(t *testing.T) {
	if got := Classify(ceremony.ErrEnrollmentClosed); got != PermissionDenied {
		t.Fatalf("Classify(ErrEnrollmentClosed) = %v, want PermissionDenied", got)
	}
}
