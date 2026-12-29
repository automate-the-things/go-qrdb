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

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// TestClassify_DatabaseObjstoreRefusals: the refusals of a backend "objstore"
// database classify as the caller's or the node's condition, never as an
// internal fault, also when the store opener wraps them in a
// *database.StorageCreateError.
func TestClassify_DatabaseObjstoreRefusals(t *testing.T) {
	cases := []struct {
		err  error
		want Class
	}{
		{&database.ObjstoreOpenerRequiredError{Name: "orders"}, FailedPrecondition},
		{&database.StorageCreateError{Name: "orders", Backend: "objstore", Err: &database.ObjstoreOpenerRequiredError{Name: "orders"}}, FailedPrecondition},
		{&database.BackendIsolationConflictError{Name: "orders", Backend: database.BackendObjstore, Isolation: "volume"}, Unprocessable},
	}
	for _, tc := range cases {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("Classify(%v) = %v, want %v", tc.err, got, tc.want)
		}
		wrapped := fmt.Errorf("create database: %w", tc.err)
		if got := Classify(wrapped); got != tc.want {
			t.Errorf("Classify(wrapped %v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
