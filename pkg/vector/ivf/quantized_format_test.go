//go:build qrdb_vector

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

package ivf

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api"
)

// The fixture is an index whose configuration asks for quantization and whose
// lists hold whole vectors. It is refused by name, and the index stays as it was.
func TestQuantizedIndex_WholeVectorFileRefused(t *testing.T) {
	index, err := NewIndex(DefaultConfig(quantizedTestDims))
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	err = index.Load(filepath.Join("testdata", "whole_vectors_quantization_set.json"))
	refused, ok := errors.AsType[*api.IVFConfigValidationError](err)
	if !ok {
		t.Fatalf("Load = %v, want an *api.IVFConfigValidationError", err)
	}
	if !strings.Contains(refused.Message, "whole vectors") {
		t.Errorf("the refusal reads %q, want it to name the whole vectors", refused.Message)
	}
	if index.IsTrained() || index.Size() != 0 {
		t.Error("a refused Load changed the index")
	}
}
