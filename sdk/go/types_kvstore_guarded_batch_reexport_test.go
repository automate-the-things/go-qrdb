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

package sdk_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// The SDK's GuardedBatchUnsupportedError is pkg/kvstore's own type, not a
// copy: a value of either converts to the other with no conversion.
var _ *kvstore.GuardedBatchUnsupportedError = (*sdk.GuardedBatchUnsupportedError)(nil)

// TestSDK_GuardedBatchUnsupportedError_FromARefusedBatch drives a guarded
// batch through the SDK's standalone backend over the file engine, a store
// shared with other writers that cannot commit a guarded batch atomically,
// and requires the refusal to reach the caller as the SDK's type, matching
// ErrAtomicWriteUnsupported and ErrNotApplied, with nothing written.
func TestSDK_GuardedBatchUnsupportedError_FromARefusedBatch(t *testing.T) {
	ctx := context.Background()
	store, err := file.New(t.TempDir())
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	backend := sdk.NewStandaloneBackend(store)
	if backend.HasGuardedBatch() {
		t.Fatal("a standalone backend over the file engine reports a guarded batch, want none")
	}
	applied, err := backend.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "entry"}},
		[]kvstore.KV{{Key: "entry", Value: []byte("v")}, {Key: "index/entry", Value: []byte("ref")}})
	if applied {
		t.Fatal("a refused guarded batch reported applied=true")
	}

	var unsupported *sdk.GuardedBatchUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("err = %v (%T), want *sdk.GuardedBatchUnsupportedError", err, err)
	}
	if !errors.Is(err, kvstore.ErrAtomicWriteUnsupported) {
		t.Error("errors.Is(err, kvstore.ErrAtomicWriteUnsupported) = false, want true")
	}
	if !errors.Is(err, kvstore.ErrNotApplied) {
		t.Error("errors.Is(err, kvstore.ErrNotApplied) = false, want true")
	}
	if !errors.Is(unsupported.Unwrap(), seal.ErrGuardedBatchUnsupported) {
		t.Errorf("Unwrap() = %v, want the backend's ErrGuardedBatchUnsupported", unsupported.Unwrap())
	}

	for _, key := range []string{"entry", "index/entry"} {
		if v, err := backend.Get(ctx, []byte(key)); err == nil && v != nil {
			t.Errorf("Get(%q) = %q after a refused batch, want nothing written", key, v)
		}
	}
}
