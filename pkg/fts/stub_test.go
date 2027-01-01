//go:build !qrdb_fts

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

package fts

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestStubAvailable confirms the no-op stub reports FTS as unavailable when
// the qrdb_fts build tag is not set. This is the build the default test and
// coverage runs compile, so without this test the stub is reported at 0%.
func TestStubAvailable(t *testing.T) {
	assert.False(t, Available(), "Available must be false when qrdb_fts is not compiled in")
}
