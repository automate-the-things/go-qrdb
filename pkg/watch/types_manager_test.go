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

package watch

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestManagerEventType_String verifies the string representation of all event types.
func TestManagerEventType_String(t *testing.T) {
	tests := []struct {
		name     string
		et       ManagerEventType
		expected string
	}{
		{"PUT", PUT, "PUT"},
		{"DELETE", DELETE, "DELETE"},
		{"unknown positive", ManagerEventType(99), "UNKNOWN"},
		{"unknown negative", ManagerEventType(-1), "UNKNOWN"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, tt.et.String())
		})
	}
}

// TestManagerEventType_String_InvalidValue ensures unknown event types produce UNKNOWN.
