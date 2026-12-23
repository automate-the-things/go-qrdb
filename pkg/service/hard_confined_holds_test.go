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

	"github.com/jeremyhahn/go-qrdb/internal/holds"
)

// A hold record keeps its target out of service until its source lifts it: a
// delete through the embedded KV would lift another source's hold, and a put
// would place one no source asked for. The embedded decorators refuse every
// read and write of one.
func TestHardConfined_RefusesClientAccessToHolds(t *testing.T) {
	ctx := context.Background()
	record, err := holds.ID{Kind: "tenant", Target: "acme", Source: "billing"}.Key()
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	requireConfinedWhole(t, holds.KeyPrefix, record)

	fake := newFakeKV()
	fake.store[record] = []byte("{}")
	if err := NewHardConfinedKV(fake).Delete(ctx, record); err == nil {
		t.Fatal("Delete of a hold succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if string(fake.store[record]) != "{}" {
		t.Fatalf("the hold changed to %q despite the delete being refused", fake.store[record])
	}

	mvcc := NewHardConfinedMVCC(newFakeMVCC())
	if _, err := mvcc.PutWithLease(ctx, record, []byte("{}"), 0); err == nil {
		t.Fatal("an MVCC put of a hold succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}

	ops := [][]Op{
		{{Type: OpPut, Key: []byte(record), Value: []byte("{}")}},
		{{Type: OpDelete, Key: []byte(record)}},
		{{Type: OpDelete, Key: []byte(holds.KeyPrefix), RangeEnd: []byte(holds.KeyPrefix + "\xff")}},
		{{Type: OpDelete, Key: []byte("__sys:"), RangeEnd: []byte("__sys;")}},
	}
	txnFake, batchFake := &fakeTxn{}, &fakeBatch{}
	txn, batch := NewHardConfinedTransaction(txnFake), NewHardConfinedBatch(batchFake)
	for _, op := range ops {
		if _, err := txn.Execute(ctx, nil, op, nil); err == nil {
			t.Fatalf("a transaction %v on the holds succeeded, want a refusal", op)
		} else {
			assertHardConfinedError(t, err)
		}
		if _, err := batch.Execute(ctx, op); err == nil {
			t.Fatalf("a batch %v on the holds succeeded, want a refusal", op)
		} else {
			assertHardConfinedError(t, err)
		}
	}
	if txnFake.called || batchFake.called {
		t.Fatal("an operation on the holds reached the underlying servicer despite the refusal")
	}
}
