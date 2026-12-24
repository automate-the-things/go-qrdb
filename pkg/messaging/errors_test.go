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
)

// ---------------------------------------------------------------------------
// DeltaNilInputError
// ---------------------------------------------------------------------------

func TestDeltaNilInputError_Error_DifferentParameters(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		param string
		want  string
	}{
		{
			name:  "new entity parameter",
			param: "new entity",
			want:  "delta computation requires non-nil new entity",
		},
		{
			name:  "new data parameter",
			param: "new data",
			want:  "delta computation requires non-nil new data",
		},
		{
			name:  "entity type parameter",
			param: "entity type",
			want:  "delta computation requires non-nil entity type",
		},
		{
			name:  "nil pointer parameter",
			param: "new entity (nil pointer)",
			want:  "delta computation requires non-nil new entity (nil pointer)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := &DeltaNilInputError{Parameter: tt.param}
			assert.Equal(t, tt.want, err.Error())
		})
	}
}

// ---------------------------------------------------------------------------
// DeltaTypeMismatchError
// ---------------------------------------------------------------------------

func TestDeltaTypeMismatchError_Error_WithoutPath(t *testing.T) {
	t.Parallel()
	err := &DeltaTypeMismatchError{
		OldType: "string",
		NewType: "int",
	}
	got := err.Error()
	assert.Equal(t, "type mismatch: string vs int", got)
}

func TestDeltaTypeMismatchError_Error_WithPath(t *testing.T) {
	t.Parallel()
	err := &DeltaTypeMismatchError{
		OldType: "non-pointer",
		NewType: "pointer",
		Path:    "entityType",
	}
	got := err.Error()
	assert.Equal(t, "type mismatch at entityType: non-pointer vs pointer", got)
}

// ---------------------------------------------------------------------------
// DeltaMaxDepthExceededError
// ---------------------------------------------------------------------------

func TestDeltaMaxDepthExceededError_Error_IncludesPath(t *testing.T) {
	t.Parallel()
	err := &DeltaMaxDepthExceededError{MaxDepth: 10, Path: "a.b.c"}
	assert.Equal(t, "max recursion depth exceeded at a.b.c", err.Error())
}

// ---------------------------------------------------------------------------
// DeltaDeserializationError
// ---------------------------------------------------------------------------

func TestDeltaDeserializationError_Error_DifferentCauses(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		cause string
		want  string
	}{
		{
			name:  "old data cause",
			cause: "old data: unexpected end of JSON input",
			want:  "failed to deserialize delta input: old data: unexpected end of JSON input",
		},
		{
			name:  "new data cause",
			cause: "new data: invalid character 'x'",
			want:  "failed to deserialize delta input: new data: invalid character 'x'",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := &DeltaDeserializationError{Cause: tt.cause}
			assert.Equal(t, tt.want, err.Error())
		})
	}
}

// ---------------------------------------------------------------------------
// DeltaDiffError
// ---------------------------------------------------------------------------

func TestDeltaDiffError_Error_FormatsCorrectly(t *testing.T) {
	t.Parallel()
	err := &DeltaDiffError{Cause: "version conflict"}
	assert.Equal(t, "diffable interface failed: version conflict", err.Error())
}
