//go:build qrdb_sql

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

package driver

import (
	"database/sql/driver"
	"testing"
)

// Compile-time interface assertion for result.
var _ driver.Result = (*result)(nil)

// TestResult_LastInsertId verifies LastInsertId returns the correct value.
func TestResult_LastInsertId(t *testing.T) {
	tests := []struct {
		name string
		id   int64
	}{
		{
			name: "zero",
			id:   0,
		},
		{
			name: "non-zero",
			id:   42,
		},
		{
			name: "negative",
			id:   -1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &result{lastInsertID: tt.id}
			got, err := r.LastInsertId()
			if err != nil {
				t.Fatalf("LastInsertId() unexpected error: %v", err)
			}
			if got != tt.id {
				t.Errorf("LastInsertId() = %d, want %d", got, tt.id)
			}
		})
	}
}
