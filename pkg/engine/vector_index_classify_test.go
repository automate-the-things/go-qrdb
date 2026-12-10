// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// This test lives in the external engine_test package because it checks
// the error class through pkg/api/errclass, which imports pkg/localengine,
// which imports pkg/engine: an in-package test importing errclass is an
// import cycle.
package engine_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/vector"
)

// TestVectorIndexManager_Search_UntrainedIVFIsAFailedPrecondition proves
// VectorIndexManager.Search's own ErrIndexNotReady branch: an IVF namespace
// is marked ready as soon as its NamespaceCreate effect applies (the live
// IVF index never errors on creation), but the index has not reached its
// training floor yet. Search answers the typed
// service.VectorIndexUntrainedError, which only more writes clear, not the
// retryable warming error, which time clears.
func TestVectorIndexManager_Search_UntrainedIVFIsAFailedPrecondition(t *testing.T) {
	m := engine.NewVectorIndexManager("", nil)
	m.ApplyEffects([]vector.IndexEffect{
		{Op: vector.IndexEffectNamespaceCreate, Namespace: "ns", Record: vector.NamespaceRecord{
			Dimension: 1, DistanceMetric: vector.DistanceCosine, IndexType: vector.IndexIVFFlat,
			IndexParams: map[string]string{"num_centroids": "8"},
		}},
	})
	_, err := m.Search("ns", []float32{1}, 1)
	untrained, ok := err.(*service.VectorIndexUntrainedError)
	if !ok {
		t.Fatalf("Search error = %T (%v), want *service.VectorIndexUntrainedError", err, err)
	}
	if untrained.Namespace != "ns" {
		t.Errorf("VectorIndexUntrainedError.Namespace = %q, want %q", untrained.Namespace, "ns")
	}
	if got := errclass.Classify(err); got != errclass.FailedPrecondition {
		t.Errorf("Classify(untrained) = %v, want FailedPrecondition", got)
	}
}
