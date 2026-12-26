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

package engine

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestUnsupportedSyntaxError_Error(t *testing.T) {
	err := &UnsupportedSyntaxError{Feature: "LATERAL JOIN"}
	expected := "sql/engine: unsupported PostgreSQL syntax: LATERAL JOIN"
	assert.Equal(t, expected, err.Error())
}
