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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// TestKVStoreAdapter_HasGuardedBatch_OverAnEmbeddedTransportWithoutTransactionService
// pins that the adapter does not report a guarded batch over an embedded
// transport built without WithTransactionService: the transport has
// ExecuteTransaction, but every call refuses with a NilServiceError, so a
// credential store over it is refused at construction (#1796).
func TestKVStoreAdapter_HasGuardedBatch_OverAnEmbeddedTransportWithoutTransactionService(t *testing.T) {
	tr, err := embedded.New(newMockKVService(), &mockAdminService{})
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	adapter, err := sdk.NewKVStoreAdapter(tr, tr)
	if err != nil {
		t.Fatalf("NewKVStoreAdapter: %v", err)
	}
	reporter, ok := adapter.(kvstore.GuardedBatchReporter)
	if !ok {
		t.Fatal("the KV store adapter does not implement kvstore.GuardedBatchReporter")
	}
	if reporter.HasGuardedBatch() {
		t.Error("HasGuardedBatch = true over an embedded transport without a transaction service, want false")
	}
	if _, err := credentials.NewKVStore(adapter); !errors.Is(err, credentials.ErrStoreNotAtomic) {
		t.Errorf("credentials.NewKVStore error = %v, want ErrStoreNotAtomic", err)
	}
}
