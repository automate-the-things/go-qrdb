//go:build !integration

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

package messaging

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sliceIgnoreZeroEntity has a slice field for testing ignoreZero on
// non-DeepEqual but both-zero slices (nil vs empty).
type sliceIgnoreZeroEntity struct {
	ID   string   `json:"id"`
	Tags []string `json:"tags"`
}

// TestCompareSlices_NilToEmpty_ReportsChange verifies that compareSlices
// reports a change when old is nil and new is a non-nil empty slice, since
// isZeroValue treats only nil slices as zero (not empty slices).
func TestCompareSlices_NilToEmpty_ReportsChange(t *testing.T) {
	t.Parallel()
	dc := NewDeltaComputer(newTestLogger(t), WithDeltaIgnoreZeroChanges(true))

	// nil → []string{}: old is zero (nil), new is NOT zero (non-nil empty slice).
	old := &sliceIgnoreZeroEntity{ID: "1", Tags: nil}
	newVal := &sliceIgnoreZeroEntity{ID: "1", Tags: []string{}}

	payload, err := dc.Compute(old, newVal)
	require.NoError(t, err)

	// A change should be reported because []string{} is not nil.
	found := false
	for _, c := range payload.Changes {
		if c.Path == "tags" {
			found = true
		}
	}
	assert.True(t, found, "expected a change for tags when old is nil and new is non-nil empty slice")
}
