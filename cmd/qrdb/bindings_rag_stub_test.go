//go:build !qrdb_vector && !integration

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
