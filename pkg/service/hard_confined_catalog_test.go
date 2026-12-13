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

package service

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// A database catalog record drives every node's catalog watch: a write opens
// or reconfigures the database it names and a delete releases it and removes
// its directory. The embedded decorators refuse every write to one.
func TestHardConfined_RefusesClientWritesToTheDatabaseCatalog(t *testing.T) {
	ctx := context.Background()
	record := database.CatalogKey("acme", "orders")
	if !isHardConfinedKey(record) {
		t.Fatalf("isHardConfinedKey(%q) = false, want true", record)
	}

	fake := newFakeKV()
	fake.store[record] = []byte("{}")
	kvSvc := NewHardConfinedKV(fake)
	if err := kvSvc.Put(ctx, record, []byte(`{"name":"../x"}`)); err == nil {
		t.Fatal("Put of a catalog record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if err := kvSvc.Delete(ctx, record); err == nil {
		t.Fatal("Delete of a catalog record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if string(fake.store[record]) != "{}" {
		t.Fatalf("catalog record changed to %q despite every write being refused", fake.store[record])
	}

	mvcc := NewHardConfinedMVCC(newFakeMVCC())
	if _, err := mvcc.PutWithLease(ctx, record, []byte("{}"), 0); err == nil {
		t.Fatal("an MVCC put of a catalog record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}

	txnFake := &fakeTxn{}
	txn := NewHardConfinedTransaction(txnFake)
	for _, ops := range [][]Op{
		{{Type: OpPut, Key: []byte(record), Value: []byte("{}")}},
		{{Type: OpDelete, Key: []byte(record)}},
		{{Type: OpDelete, Key: []byte(database.CatalogKeyPrefix), RangeEnd: []byte(database.CatalogKeyPrefix + "\xff")}},
		{{Type: OpDelete, Key: []byte("__sys:"), RangeEnd: []byte("__sys;")}},
	} {
		if _, err := txn.Execute(ctx, nil, ops, nil); err == nil {
			t.Fatalf("a transaction %v on the catalog succeeded, want a refusal", ops)
		} else {
			assertHardConfinedError(t, err)
		}
	}
	if txnFake.called {
		t.Fatal("the transaction reached the underlying servicer despite the refusal")
	}

	batchFake := &fakeBatch{}
	batch := NewHardConfinedBatch(batchFake)
	if _, err := batch.Execute(ctx, []Op{{Type: OpPut, Key: []byte(record), Value: []byte("{}")}}); err == nil {
		t.Fatal("a batch put of a catalog record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if batchFake.called {
		t.Fatal("the batch reached the underlying servicer despite the refusal")
	}
}
