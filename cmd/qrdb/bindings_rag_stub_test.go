//go:build !qrdb_vector && !integration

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

package main

import (
	"errors"
	"testing"
)

// TestRAGStub_EveryMethodReportsFeatureDisabled proves that a build without
// qrdb_vector answers every RAG call with FeatureDisabledError, which the
// RAG page shows as "not built".
func TestRAGStub_EveryMethodReportsFeatureDisabled(t *testing.T) {
	b := NewRAGBinding(testLogger(t), nil)
	calls := map[string]func() (map[string]any, error){
		"IngestDocument": func() (map[string]any, error) { return b.IngestDocument("db", nil) },
		"Query":          func() (map[string]any, error) { return b.Query("db", nil) },
		"ListDocuments":  func() (map[string]any, error) { return b.ListDocuments("db", nil) },
		"DeleteDocument": func() (map[string]any, error) { return b.DeleteDocument("db", nil) },
	}
	for name, call := range calls {
		resp, err := call()
		if resp != nil {
			t.Errorf("%s: resp = %v, want nil", name, resp)
		}
		var fde *FeatureDisabledError
		if !errors.As(err, &fde) {
			t.Fatalf("%s: err = %T %v, want *FeatureDisabledError", name, err, err)
		}
		if fde.Feature != "rag" {
			t.Errorf("%s: Feature = %q, want rag", name, fde.Feature)
		}
	}
}
