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

package gorm

import (
	"strings"
	"testing"
)

func TestUnsupportedTransportError_Error(t *testing.T) {
	tests := []string{"rest", "grpc"}
	for _, scheme := range tests {
		t.Run(scheme, func(t *testing.T) {
			got := (&UnsupportedTransportError{Scheme: scheme}).Error()
			if !strings.Contains(got, `"`+scheme+`"`) {
				t.Errorf("Error() = %q, want it to name the scheme %q", got, scheme)
			}
			if !strings.Contains(got, "node://") {
				t.Errorf("Error() = %q, want it to name node:// as the alternative", got)
			}
		})
	}
}
